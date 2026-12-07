package consumer_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/consumer"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

// ---- real Kafka: temporary topics per test (ADR-032) -----------------------

func brokers() []string {
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		return strings.Split(b, ",")
	}
	return []string{"127.0.0.1:9092"}
}

type kafka struct {
	t      *testing.T
	cl     *kgo.Client
	adm    *kadm.Client
	topic  string
	dlq    string
	group  string
	ctx    context.Context
	cancel context.CancelFunc
}

func newKafka(t *testing.T) *kafka {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers()...), kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerLinger(0))
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = cl.Ping(ctx)
		cancel()
	}
	if err != nil {
		if os.Getenv("ORDERFLOW_INTEGRATION") == "require" {
			t.Fatalf("kafka not reachable at %v: %v", brokers(), err)
		}
		t.Skipf("kafka not reachable: %v", err)
	}
	id := uuid.NewString()[:8]
	k := &kafka{t: t, cl: cl, adm: kadm.NewClient(cl), topic: "test.inventory." + id, dlq: "test.inventory." + id + ".dlq", group: "test-orch-" + id}
	k.ctx, k.cancel = context.WithTimeout(context.Background(), 3*time.Minute)
	if _, err := k.adm.CreateTopics(k.ctx, 3, 1, nil, k.topic, k.dlq); err != nil {
		t.Fatalf("create topics: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = k.adm.DeleteGroups(ctx, k.group)
		_, _ = k.adm.DeleteTopics(ctx, k.topic, k.dlq)
		cl.Close()
		k.cancel()
	})
	return k
}

// send produces to partition 0 (so "the next record" is well defined) and waits for the ack.
func (k *kafka) send(key string, value []byte) int64 {
	k.t.Helper()
	r := &kgo.Record{Topic: k.topic, Partition: 0, Key: []byte(key), Value: value}
	if err := k.cl.ProduceSync(k.ctx, r).FirstErr(); err != nil {
		k.t.Fatalf("produce: %v", err)
	}
	return r.Offset
}

func (k *kafka) committed() int64 {
	k.t.Helper()
	offs, err := k.adm.FetchOffsets(k.ctx, k.group)
	if err != nil {
		return -1
	}
	o, ok := offs.Lookup(k.topic, 0)
	if !ok || o.Err != nil {
		return -1
	}
	return o.At
}

func (k *kafka) readDLQ(want int, timeout time.Duration) []*kgo.Record {
	k.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers()...), kgo.ConsumeTopics(k.dlq),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		k.t.Fatal(err)
	}
	defer cl.Close()
	var out []*kgo.Record
	ctx, cancel := context.WithTimeout(k.ctx, timeout)
	defer cancel()
	for len(out) < want && ctx.Err() == nil {
		cl.PollFetches(ctx).EachRecord(func(r *kgo.Record) { out = append(out, r) })
	}
	return out
}

// ---- consumer under test -------------------------------------------------------

type run struct {
	done chan error
	stop context.CancelFunc
	c    *consumer.Consumer
}

func startConsumer(t *testing.T, k *kafka, st consumer.EventStore, hook func(string) error) *run {
	t.Helper()
	c, err := consumer.New(consumer.Config{
		Brokers: brokers(), Group: k.group, Topic: k.topic, DLQTopic: k.dlq,
		RetryInitial: 200 * time.Millisecond, RetryMax: 2 * time.Second, AfterDBCommit: hook,
	}, st, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &run{done: make(chan error, 1), stop: cancel, c: c}
	go func() { r.done <- c.Run(ctx) }()
	t.Cleanup(func() { r.shutdown() })
	return r
}

func (r *run) shutdown() error {
	r.stop()
	var err error
	select {
	case err = <-r.done:
	case <-time.After(20 * time.Second):
	}
	r.c.Close()
	return err
}

// recording wraps the real store and records each result (to see duplicates).
type recording struct {
	inner consumer.EventStore
	mu    sync.Mutex
	got   map[string][]store.EventResult
	down  func() bool
	calls []time.Time
}

func newRecording(inner consumer.EventStore) *recording {
	return &recording{inner: inner, got: map[string][]store.EventResult{}, down: func() bool { return false }}
}

func (r *recording) ProcessEvent(ctx context.Context, eventID, orderID string, d store.Decide, c store.Cause) (store.EventResult, order.Outcome, error) {
	r.mu.Lock()
	r.calls = append(r.calls, time.Now())
	r.mu.Unlock()
	if r.down() {
		// What pgx reports when Postgres is unreachable.
		return "", order.Outcome{}, &pgconn.ConnectError{}
	}
	res, out, err := r.inner.ProcessEvent(ctx, eventID, orderID, d, c)
	if err == nil {
		r.mu.Lock()
		r.got[eventID] = append(r.got[eventID], res)
		r.mu.Unlock()
	}
	return res, out, err
}

func (r *recording) results(eventID string) []store.EventResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]store.EventResult(nil), r.got[eventID]...)
}

// ---- domain helpers ------------------------------------------------------------------

func newPendingOrder(t *testing.T, p *pgxpool.Pool, st *store.Store) string {
	t.Helper()
	customer := storetest.NewCustomer(t, p)
	var h [32]byte
	copy(h[:], uuid.NewString())
	res, err := st.CreateOrder(context.Background(), store.NewOrder{
		ID: uuid.NewString(), CustomerID: customer, IdempotencyKey: "k-" + uuid.NewString()[:8], RequestHash: h,
		CorrelationID: uuid.NewString(),
		Items:         []store.Item{{SKU: "SKU-A1", Quantity: 1, UnitPriceMinor: 100}},
		TotalMinor:    100, Currency: "EGP",
	})
	if err != nil {
		t.Fatal(err)
	}
	return res.Order.ID
}

func envelope(eventID, typ, orderID string, data any) []byte {
	b, _ := json.Marshal(map[string]any{
		"eventId": eventID, "type": typ, "version": 1, "occurredAt": "2026-12-02T10:00:00.000Z",
		"orderId": orderID, "correlationId": uuid.NewString(), "causationId": uuid.NewString(),
		"producer": "inventory", "data": data,
	})
	return b
}

func reserved(eventID, orderID string) []byte {
	return envelope(eventID, "InventoryReserved", orderID, map[string]any{"items": []map[string]any{{"sku": "SKU-A1", "quantity": 1}}})
}

func rejected(eventID, orderID, reason string) []byte {
	return envelope(eventID, "InventoryRejected", orderID, map[string]any{"reason": reason, "sku": "SKU-A1"})
}

func status(t *testing.T, p *pgxpool.Pool, orderID string) (string, string) {
	t.Helper()
	var s string
	var r *string
	if err := p.QueryRow(context.Background(), `SELECT status, status_reason FROM orders WHERE id = $1`, orderID).Scan(&s, &r); err != nil {
		t.Fatal(err)
	}
	if r == nil {
		return s, ""
	}
	return s, *r
}

func historyRows(t *testing.T, p *pgxpool.Pool, orderID, trigger string) int {
	t.Helper()
	var n int
	if err := p.QueryRow(context.Background(), `SELECT count(*) FROM order_history WHERE order_id = $1 AND "trigger" = $2`, orderID, trigger).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func inInbox(t *testing.T, p *pgxpool.Pool, eventID string) bool {
	t.Helper()
	var ok bool
	if err := p.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)`, eventID).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

func cleanupEvents(t *testing.T, p *pgxpool.Pool, ids ...string) {
	t.Cleanup(func() {
		for _, id := range ids {
			_, _ = p.Exec(context.Background(), `DELETE FROM processed_events WHERE event_id = $1`, id)
		}
	})
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// ---- tests ------------------------------------------------------------------------------

func TestInventoryResultsMovePendingOrders(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	a, b := newPendingOrder(t, p, st), newPendingOrder(t, p, st)
	e1, e2 := uuid.NewString(), uuid.NewString()
	cleanupEvents(t, p, e1, e2)

	k.send(a, reserved(e1, a))
	last := k.send(b, rejected(e2, b, "UNKNOWN_SKU"))
	startConsumer(t, k, st, nil)

	waitFor(t, "both committed", 30*time.Second, func() bool { return k.committed() == last+1 })
	if s, _ := status(t, p, a); s != "STOCK_RESERVED" {
		t.Errorf("reserved order status = %s", s)
	}
	if s, r := status(t, p, b); s != "REJECTED_OUT_OF_STOCK" || r != "UNKNOWN_SKU" {
		t.Errorf("rejected order = %s / %s", s, r)
	}
	if n := historyRows(t, p, a, "InventoryReserved"); n != 1 {
		t.Errorf("InventoryReserved history rows = %d, want 1", n)
	}
	var reason string
	_ = p.QueryRow(context.Background(), `SELECT reason FROM order_history WHERE order_id = $1 AND "trigger" = 'InventoryRejected'`, b).Scan(&reason)
	if reason != "UNKNOWN_SKU" {
		t.Errorf("history reason = %q, want UNKNOWN_SKU", reason)
	}
}

func TestDuplicateStaleAndOutOfOrderResultsChangeNothing(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	o := newPendingOrder(t, p, st)
	e1, e2, e3 := uuid.NewString(), uuid.NewString(), uuid.NewString()
	cleanupEvents(t, p, e1, e2, e3)
	rec := newRecording(st)

	k.send(o, reserved(e1, o))
	k.send(o, reserved(e1, o))                 // the same event again (redelivery)
	k.send(o, rejected(e2, o, "OUT_OF_STOCK")) // a result out of order / conflicting
	last := k.send(o, reserved(e3, o))         // a second, stale InventoryReserved
	startConsumer(t, k, rec, nil)

	waitFor(t, "all committed", 30*time.Second, func() bool { return k.committed() == last+1 })
	if s, _ := status(t, p, o); s != "STOCK_RESERVED" {
		t.Fatalf("status = %s, want STOCK_RESERVED", s)
	}
	if got := rec.results(e1); len(got) != 2 || got[0] != store.EventApplied || got[1] != store.EventDuplicate {
		t.Errorf("e1 results = %v, want [APPLIED DUPLICATE]", got)
	}
	if got := rec.results(e2); len(got) != 1 || got[0] != store.EventIgnored {
		t.Errorf("e2 results = %v, want [IGNORED]", got)
	}
	if got := rec.results(e3); len(got) != 1 || got[0] != store.EventIgnored {
		t.Errorf("e3 results = %v, want [IGNORED]", got)
	}
	var n int
	_ = p.QueryRow(context.Background(), `SELECT count(*) FROM order_history WHERE order_id = $1`, o).Scan(&n)
	if n != 2 {
		t.Errorf("history rows = %d, want 2 (OrderCreated + one InventoryReserved)", n)
	}
}

func TestCrashAfterDBCommitRedeliversAndTheInboxMakesItANoOp(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	o := newPendingOrder(t, p, st)
	e := uuid.NewString()
	cleanupEvents(t, p, e)
	off := k.send(o, reserved(e, o))

	// 1. The first consumer commits the DB transaction, then "crashes".
	first := startConsumer(t, k, st, func(string) error { return consumer.ErrSimulatedCrash })
	var err error
	select {
	case err = <-first.done:
	case <-time.After(30 * time.Second):
		t.Fatal("consumer did not stop on the simulated crash")
	}
	first.c.Close()
	if !errors.Is(err, consumer.ErrSimulatedCrash) {
		t.Fatalf("Run returned %v", err)
	}
	if s, _ := status(t, p, o); s != "STOCK_RESERVED" {
		t.Fatalf("DB commit did not happen: status %s", s)
	}
	if c := k.committed(); c > off {
		t.Fatalf("offset was committed (%d) although the consumer crashed before committing it", c)
	}

	// 2. A new consumer in the same group: the record is redelivered and is a no-op.
	rec := newRecording(st)
	startConsumer(t, k, rec, nil)
	waitFor(t, "offset committed after redelivery", 30*time.Second, func() bool { return k.committed() == off+1 })
	if got := rec.results(e); len(got) != 1 || got[0] != store.EventDuplicate {
		t.Errorf("redelivery result = %v, want [DUPLICATE]", got)
	}
	if n := historyRows(t, p, o, "InventoryReserved"); n != 1 {
		t.Errorf("InventoryReserved history rows = %d, want 1", n)
	}
}

func TestPoisonGoesToTheDLQUnchangedAndTheConsumerContinues(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	o := newPendingOrder(t, p, st)
	good := uuid.NewString()
	cleanupEvents(t, p, good)

	type sent struct {
		key, reason string
		value       []byte
		offset      int64
	}
	var poison []sent
	add := func(key, reason string, v []byte) {
		poison = append(poison, sent{key, reason, v, k.send(key, v)})
	}
	add(uuid.NewString(), "NOT_JSON", []byte(`{"eventId": nope`))
	noEvent := envelope(uuid.NewString(), "InventoryReserved", o, map[string]any{"items": []any{}})
	var m map[string]any
	_ = json.Unmarshal(noEvent, &m)
	delete(m, "eventId")
	b, _ := json.Marshal(m)
	add(o, "ENVELOPE_INVALID", b)
	add(uuid.NewString(), "KEY_MISMATCH", reserved(uuid.NewString(), o))
	add(o, "DATA_INVALID", rejected(uuid.NewString(), o, "EXPIRED"))
	last := k.send(o, reserved(good, o))
	startConsumer(t, k, st, nil)

	waitFor(t, "consumer moved past the poison", 30*time.Second, func() bool { return k.committed() == last+1 })
	if s, _ := status(t, p, o); s != "STOCK_RESERVED" {
		t.Errorf("the valid record after the poison was not applied: %s", s)
	}
	dlq := k.readDLQ(len(poison), 30*time.Second)
	if len(dlq) != len(poison) {
		t.Fatalf("DLQ has %d records, want %d", len(dlq), len(poison))
	}
	// DLQ records are partitioned by key, so match them by x-original-offset, not by position.
	byOffset := map[string]sent{}
	for _, ps := range poison {
		byOffset[fmt.Sprint(ps.offset)] = ps
	}
	for i, r := range dlq {
		hdr := map[string]string{}
		for _, h := range r.Headers {
			hdr[h.Key] = string(h.Value)
		}
		want, ok := byOffset[hdr["x-original-offset"]]
		if !ok {
			t.Fatalf("dlq[%d]: unexpected x-original-offset %q", i, hdr["x-original-offset"])
		}
		delete(byOffset, hdr["x-original-offset"])
		if string(r.Key) != want.key || string(r.Value) != string(want.value) {
			t.Errorf("dlq[%d]: key/value changed", i)
		}
		if hdr["x-dlq-reason"] != want.reason || hdr["x-original-topic"] != k.topic || hdr["x-original-partition"] != "0" ||
			hdr["x-original-offset"] != fmt.Sprint(want.offset) || hdr["x-dlq-consumer"] != k.group || hdr["x-dlq-error"] == "" || hdr["x-dlq-at"] == "" {
			t.Errorf("dlq[%d] headers = %v (want reason %s)", i, hdr, want.reason)
		}
	}
}

func TestUnknownTypesAreSkippedWithoutAnInboxRowAndUnknownOrdersAreCommitted(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	o := newPendingOrder(t, p, st)
	unknownType, unknownVersion, released, ghost, good := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	cleanupEvents(t, p, unknownType, unknownVersion, released, ghost, good)

	k.send(o, envelope(unknownType, "InventoryAudited", o, map[string]any{}))
	var m map[string]any
	_ = json.Unmarshal(reserved(unknownVersion, o), &m)
	m["version"] = 2
	v2, _ := json.Marshal(m)
	k.send(o, v2)
	k.send(o, envelope(released, "InventoryReleased", o, map[string]any{}))
	ghostOrder := uuid.NewString()
	k.send(ghostOrder, reserved(ghost, ghostOrder))
	last := k.send(o, reserved(good, o))
	startConsumer(t, k, st, nil)

	waitFor(t, "all committed", 30*time.Second, func() bool { return k.committed() == last+1 })
	for name, id := range map[string]string{"unknown type": unknownType, "unknown version": unknownVersion} {
		if inInbox(t, p, id) {
			t.Errorf("%s wrote a processed_events row", name)
		}
	}
	if !inInbox(t, p, released) {
		t.Error("InventoryReleased is routed since Task 17: it must write its inbox row")
	}
	if !inInbox(t, p, ghost) {
		t.Error("unknown order: the inbox row should be written so a redelivery is a no-op")
	}
	if s, _ := status(t, p, o); s != "STOCK_RESERVED" {
		t.Errorf("the record after the skipped ones was not applied: %s", s)
	}
}

func TestDatabaseOutageRetriesWithoutCommittingAndLosesNothing(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	a, b := newPendingOrder(t, p, st), newPendingOrder(t, p, st)
	ea, eb := uuid.NewString(), uuid.NewString()
	cleanupEvents(t, p, ea, eb)

	var mu sync.Mutex
	down := true
	rec := newRecording(st)
	rec.down = func() bool { mu.Lock(); defer mu.Unlock(); return down }

	k.send(a, reserved(ea, a))
	last := k.send(b, rejected(eb, b, "OUT_OF_STOCK"))
	startConsumer(t, k, rec, nil)

	waitFor(t, "four failed attempts", 30*time.Second, func() bool { rec.mu.Lock(); defer rec.mu.Unlock(); return len(rec.calls) >= 4 })
	rec.mu.Lock()
	c := append([]time.Time(nil), rec.calls[:4]...)
	rec.mu.Unlock()
	if got := k.committed(); got >= 0 && got > last-1 {
		t.Fatalf("offset committed (%d) while the database was down", got)
	}
	g1, g2, g3 := c[1].Sub(c[0]), c[2].Sub(c[1]), c[3].Sub(c[2])
	if !(g1 >= 150*time.Millisecond && g2 > g1 && g3 > g2) {
		t.Errorf("back-off does not grow: %v %v %v", g1, g2, g3)
	}
	if s, _ := status(t, p, a); s != "PENDING" {
		t.Fatalf("order moved while the database was down: %s", s)
	}

	mu.Lock()
	down = false
	mu.Unlock()
	waitFor(t, "both processed and committed", 30*time.Second, func() bool { return k.committed() == last+1 })
	if s, _ := status(t, p, a); s != "STOCK_RESERVED" {
		t.Errorf("a = %s", s)
	}
	if s, _ := status(t, p, b); s != "REJECTED_OUT_OF_STOCK" {
		t.Errorf("b = %s", s)
	}
	if ra, rb := rec.results(ea), rec.results(eb); len(ra) != 1 || len(rb) != 1 {
		t.Errorf("each event applied exactly once: a=%v b=%v", ra, rb)
	}
}

// Task 17: InventoryReleased for a CANCELLED order is one CANCELLED->CANCELLED
// history row with the cancel reason; a redelivery adds nothing; for an order
// in any other state it changes nothing.
func TestInventoryReleasedIsAHistoryEntryOnlyOnce(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	cancelled, pending := newPendingOrder(t, p, st), newPendingOrder(t, p, st)
	if _, err := p.Exec(context.Background(), `UPDATE orders SET status = 'CANCELLED', status_reason = 'CUSTOMER' WHERE id = $1`, cancelled); err != nil {
		t.Fatal(err)
	}
	e1, e2 := uuid.NewString(), uuid.NewString()
	cleanupEvents(t, p, e1, e2)
	rel := func(id, ev string) []byte { return envelope(ev, "InventoryReleased", id, map[string]any{}) }

	k.send(cancelled, rel(cancelled, e1))
	k.send(cancelled, rel(cancelled, e1)) // redelivered
	last := k.send(pending, rel(pending, e2))
	startConsumer(t, k, st, nil)
	waitFor(t, "all committed", 30*time.Second, func() bool { return k.committed() == last+1 })

	var from, to, reason string
	if err := p.QueryRow(context.Background(), `SELECT from_status, to_status, reason FROM order_history WHERE order_id = $1 AND "trigger" = 'InventoryReleased'`, cancelled).Scan(&from, &to, &reason); err != nil {
		t.Fatalf("history row: %v", err)
	}
	if from != "CANCELLED" || to != "CANCELLED" || reason != "CUSTOMER" {
		t.Errorf("history = %s -> %s (%s)", from, to, reason)
	}
	if n := historyRows(t, p, cancelled, "InventoryReleased"); n != 1 {
		t.Errorf("InventoryReleased rows = %d, want exactly 1", n)
	}
	if s, r := status(t, p, cancelled); s != "CANCELLED" || r != "CUSTOMER" {
		t.Errorf("state changed: %s %s", s, r)
	}
	if n := historyRows(t, p, pending, "InventoryReleased"); n != 0 {
		t.Errorf("a PENDING order got an InventoryReleased row")
	}
}

// Task 31 (week-5-retry-dlq risk, ADR-048 replay-safety rule): once the inbox row of an applied
// event has been PRUNED, a replay of that event is no longer a duplicate for the inbox; the
// guarded transition must still make it a no-op (the order has moved on).
func TestReplayAfterTheInboxRowWasPrunedChangesNothing(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	k := newKafka(t)
	o := newPendingOrder(t, p, st)
	e1 := uuid.NewString()
	cleanupEvents(t, p, e1)
	rec := newRecording(st)

	first := k.send(o, reserved(e1, o))
	startConsumer(t, k, rec, nil)
	waitFor(t, "first delivery committed", 30*time.Second, func() bool { return k.committed() == first+1 })
	if s, _ := status(t, p, o); s != "STOCK_RESERVED" {
		t.Fatalf("status = %s, want STOCK_RESERVED", s)
	}

	// Age only this row past any other row in the shared database, then run the real prune.
	if _, err := p.Exec(context.Background(), `UPDATE processed_events SET processed_at = '2000-01-01T00:00:00Z' WHERE event_id = $1`, e1); err != nil {
		t.Fatal(err)
	}
	n, err := st.PruneProcessedEvents(context.Background(), time.Since(time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)), 10)
	if err != nil || n != 1 || inInbox(t, p, e1) {
		t.Fatalf("prune: n=%d err=%v stillInInbox=%v, want exactly this row pruned", n, err, inInbox(t, p, e1))
	}

	replay := k.send(o, reserved(e1, o)) // the same event, replayed after its inbox row is gone
	waitFor(t, "replay committed", 30*time.Second, func() bool { return k.committed() == replay+1 })
	if got := rec.results(e1); len(got) != 2 || got[0] != store.EventApplied || got[1] != store.EventIgnored {
		t.Errorf("e1 results = %v, want [APPLIED IGNORED]: the guarded transition, not the inbox, stops the replay", got)
	}
	if s, _ := status(t, p, o); s != "STOCK_RESERVED" {
		t.Errorf("status after replay = %s, want STOCK_RESERVED", s)
	}
	if h := historyRows(t, p, o, "InventoryReserved"); h != 1 {
		t.Errorf("InventoryReserved history rows = %d, want 1", h)
	}
}
