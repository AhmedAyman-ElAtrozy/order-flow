package relay_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/events"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/events/contracttest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/relay"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

func brokers() []string {
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		return strings.Split(b, ",")
	}
	return []string{"127.0.0.1:9092"}
}

// publisher returns a real Kafka publisher, or skips/fails like the DB tests.
func publisher(t *testing.T) *relay.KafkaPublisher {
	t.Helper()
	pub, err := relay.NewKafkaPublisher(brokers(), "relay-test")
	if err == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = pub.Ping(ctx)
		cancel()
	}
	if err != nil {
		if os.Getenv("ORDERFLOW_INTEGRATION") == "require" {
			t.Fatalf("kafka not reachable at %v (.\\scripts\\dev.ps1 up): %v", brokers(), err)
		}
		t.Skipf("kafka not reachable at %v: %v", brokers(), err)
	}
	t.Cleanup(pub.Close)
	return pub
}

type running struct {
	r    *relay.Relay
	stop func()
}

// start runs a relay until stop() (also called at test end). stop waits for
// Run to return, so no relay from one test outlives it.
func start(t *testing.T, pool *pgxpool.Pool, pub relay.Publisher, cfg relay.Config) *running {
	t.Helper()
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 50 * time.Millisecond
	}
	cfg.RetryBackoff = 200 * time.Millisecond
	r := relay.New(pool.Config().ConnConfig, pub, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = r.Run(ctx) }()
	var once sync.Once
	stop := func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return &running{r: r, stop: stop}
}

func lockKey() int64 { return rand.Int64N(1<<40) + 1<<41 } // unique per test, away from the default

// newOrders creates n orders and cancels the first cancelled of them, so
// each cancelled order has two events: OrderCreated then OrderCancelled.
// It returns, per order, its event ids in outbox (seq) order.
func newOrders(t *testing.T, pool *pgxpool.Pool, n, cancelled int) map[string][]string {
	t.Helper()
	s := store.New(pool)
	ctx := context.Background()
	cust := storetest.NewCustomer(t, pool)
	byOrder := map[string][]string{}
	for i := range n {
		res, err := s.CreateOrder(ctx, store.NewOrder{
			ID: uuid.NewString(), CustomerID: cust, IdempotencyKey: "relay-" + uuid.NewString(),
			RequestHash: [32]byte{byte(i)}, CorrelationID: uuid.NewString(),
			Items:      []store.Item{{SKU: "SKU-RELAY-01", Quantity: 1, UnitPriceMinor: 100}},
			TotalMinor: 100, Currency: "EGP",
		})
		if err != nil {
			t.Fatal(err)
		}
		if i < cancelled {
			before := res.Order.Domain()
			out, _ := order.Transition(before, order.CancelRequested{Reason: order.ReasonCustomer})
			c := uuid.NewString()
			if err := s.ApplyTransition(ctx, before, out, store.Cause{CorrelationID: c, CausationID: c}); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := pool.Query(ctx, `SELECT event_id::text FROM outbox WHERE msg_key = $1 ORDER BY seq`, res.Order.ID)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id string
			rows.Scan(&id)
			byOrder[res.Order.ID] = append(byOrder[res.Order.ID], id)
		}
		rows.Close()
	}
	return byOrder
}

func allIDs(byOrder map[string][]string) []string {
	var ids []string
	for _, v := range byOrder {
		ids = append(ids, v...)
	}
	return ids
}

func waitPublished(t *testing.T, pool *pgxpool.Pool, ids []string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		var pending int
		if err := pool.QueryRow(context.Background(),
			`SELECT count(*) FROM outbox WHERE event_id::text = ANY($1) AND published_at IS NULL`, ids).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d events still unpublished after %s", pending, len(ids), timeout)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type record struct {
	key, value string
	partition  int32
	offset     int64
}

// consume reads orderflow.orders.v1 from sinceMs (record timestamps) until
// every id in want has been seen, and returns all copies of each.
func consume(t *testing.T, sinceMs int64, want []string, timeout time.Duration) map[string][]record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers()...), kgo.ConsumeTopics(events.TopicOrders),
		kgo.ConsumeResetOffset(kgo.NewOffset().AfterMilli(sinceMs)))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	seen := map[string][]record{}
	missing := func() int {
		n := 0
		for _, id := range want {
			if len(seen[id]) == 0 {
				n++
			}
		}
		return n
	}
	deadline := time.Now().Add(timeout)
	for missing() > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d events never reached Kafka", missing(), len(want))
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		fetches := cl.PollFetches(ctx)
		cancel()
		fetches.EachRecord(func(r *kgo.Record) {
			var env struct {
				EventID string `json:"eventId"`
			}
			if json.Unmarshal(r.Value, &env) == nil && slices.Contains(want, env.EventID) {
				seen[env.EventID] = append(seen[env.EventID], record{string(r.Key), string(r.Value), r.Partition, r.Offset})
			}
		})
	}
	// Give late duplicates a moment to arrive, so counts are complete.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	cl.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
		var env struct {
			EventID string `json:"eventId"`
		}
		if json.Unmarshal(r.Value, &env) == nil && slices.Contains(want, env.EventID) {
			seen[env.EventID] = append(seen[env.EventID], record{string(r.Key), string(r.Value), r.Partition, r.Offset})
		}
	})
	cancel()
	return seen
}

func TestRelayPublishesOrderCreatedKeyedByOrderID(t *testing.T) {
	pool := storetest.Pool(t)
	pub := publisher(t)
	since := time.Now().Add(-2 * time.Second).UnixMilli()

	byOrder := newOrders(t, pool, 1, 0)
	var orderID, eventID string
	for k, v := range byOrder {
		orderID, eventID = k, v[0]
	}
	var payload string
	pool.QueryRow(context.Background(), `SELECT payload::text FROM outbox WHERE event_id = $1`, eventID).Scan(&payload)

	start(t, pool, pub, relay.Config{LockKey: lockKey()})
	waitPublished(t, pool, []string{eventID}, 20*time.Second)
	got := consume(t, since, []string{eventID}, 20*time.Second)[eventID][0]

	if got.key != orderID {
		t.Fatalf("Kafka key = %q, want orderId %q (rule 8)", got.key, orderID)
	}
	if got.value != payload {
		t.Fatalf("published bytes differ from the outbox row:\n got %s\nwant %s", got.value, payload)
	}
	var env events.Envelope
	dec := json.NewDecoder(strings.NewReader(got.value))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&env); err != nil {
		t.Fatal(err)
	}
	if env.EventID != eventID || env.Type != "OrderCreated" || env.Version != 1 || env.OrderID != orderID ||
		env.Producer != "order-orchestrator" || env.CausationID != env.CorrelationID {
		t.Fatalf("envelope %+v", env)
	}
	contracttest.Validate(t, []byte(got.value))
	t.Logf("partition %d offset %d key %s\n%s", got.partition, got.offset, got.key, got.value)
}

// TestRelayCrashLosesNothingAndKeepsPerOrderOrder kills relay A at the worst
// moment (record acked by Kafka, outbox row not yet marked), then starts
// relay B. Expected: every event reaches Kafka (none lost), the crashed one
// is published twice (at-least-once), and for every order the first copy of
// OrderCreated comes before the first copy of OrderCancelled on the same
// partition.
func TestRelayCrashLosesNothingAndKeepsPerOrderOrder(t *testing.T) {
	pool := storetest.Pool(t)
	pub := publisher(t)
	since := time.Now().Add(-2 * time.Second).UnixMilli()

	byOrder := newOrders(t, pool, 15, 10) // 25 events
	ours := allIDs(byOrder)
	key := lockKey()

	var mu sync.Mutex
	var crashed string
	calls := 0
	errCrash := errors.New("simulated crash")
	var a *running
	a = start(t, pool, pub, relay.Config{LockKey: key, BatchSize: 5, AfterPublish: func(_ int64, id string) error {
		mu.Lock()
		defer mu.Unlock()
		if !slices.Contains(ours, id) {
			return nil
		}
		calls++
		if calls == 8 && crashed == "" {
			crashed = id
			go a.stop() // the process "dies": no further work, lock released with the session
			return errCrash
		}
		return nil
	}})
	deadline := time.Now().Add(20 * time.Second)
	for {
		mu.Lock()
		c := crashed
		mu.Unlock()
		if c != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("relay A never reached the crash point")
		}
		time.Sleep(20 * time.Millisecond)
	}
	a.stop()

	var stillPending bool
	pool.QueryRow(context.Background(), `SELECT published_at IS NULL FROM outbox WHERE event_id = $1`, crashed).Scan(&stillPending)
	if !stillPending {
		t.Fatal("the crashed event was acked but must NOT be marked published")
	}
	t.Logf("relay A crashed after Kafka acked %s, before marking it; %d of our events published by A", crashed, a.r.Published())

	b := start(t, pool, pub, relay.Config{LockKey: key})
	waitPublished(t, pool, ours, 30*time.Second)
	seen := consume(t, since, ours, 30*time.Second)

	for _, id := range ours {
		if len(seen[id]) == 0 {
			t.Errorf("event %s lost", id)
		}
	}
	if n := len(seen[crashed]); n < 2 {
		t.Errorf("crashed event seen %d times, want >= 2 (published by A, republished by B)", n)
	}
	dups := 0
	for orderID, ids := range byOrder {
		part := seen[ids[0]][0].partition
		prev := int64(-1)
		for _, id := range ids {
			first := seen[id][0]
			for _, c := range seen[id] {
				if c.key != orderID || c.partition != part {
					t.Fatalf("order %s: event %s on key %q partition %d, want key %s partition %d", orderID, id, c.key, c.partition, orderID, part)
				}
				if c.offset < first.offset {
					first = c
				}
			}
			if first.offset <= prev {
				t.Errorf("order %s: event %s (offset %d) is not after the previous event (offset %d)", orderID, id, first.offset, prev)
			}
			prev = first.offset
			dups += len(seen[id]) - 1
		}
	}
	t.Logf("25 events: none lost, per-order order kept, %d duplicate(s) (at-least-once); relay B published %d", dups, b.r.Published())
}

// TestOnlyOneRelayPublishes starts two relays with the same lock key. Only
// the leader may publish; when it stops, the other takes over.
func TestOnlyOneRelayPublishes(t *testing.T) {
	pool := storetest.Pool(t)
	pub := publisher(t)
	since := time.Now().Add(-2 * time.Second).UnixMilli()
	key := lockKey()

	var mu sync.Mutex
	publishedBy := map[string][]string{}
	hook := func(name string) func(int64, string) error {
		return func(_ int64, id string) error {
			mu.Lock()
			publishedBy[name] = append(publishedBy[name], id)
			mu.Unlock()
			return nil
		}
	}
	a := start(t, pool, pub, relay.Config{LockKey: key, AfterPublish: hook("A")})
	b := start(t, pool, pub, relay.Config{LockKey: key, AfterPublish: hook("B")})
	relays := map[string]*running{"A": a, "B": b}

	leaderName := func() []string {
		var l []string
		for n, r := range relays {
			if r.r.IsLeader() {
				l = append(l, n)
			}
		}
		slices.Sort(l)
		return l
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(leaderName()) != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("leaders = %v, want exactly one", leaderName())
		}
		time.Sleep(20 * time.Millisecond)
	}
	leader := leaderName()[0]
	follower := map[string]string{"A": "B", "B": "A"}[leader]

	// Sample leadership the whole time events are flowing.
	stopSampling := make(chan struct{})
	var both bool
	var sampler sync.WaitGroup
	sampler.Go(func() {
		for {
			select {
			case <-stopSampling:
				return
			default:
				if a.r.IsLeader() && b.r.IsLeader() {
					both = true
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
	})

	ours := allIDs(newOrders(t, pool, 10, 0))
	waitPublished(t, pool, ours, 20*time.Second)
	close(stopSampling)
	sampler.Wait()
	if both {
		t.Fatal("both relays were leader at the same time")
	}

	mu.Lock()
	byLeader, byFollower := publishedBy[leader], publishedBy[follower]
	mu.Unlock()
	for _, id := range ours {
		if !slices.Contains(byLeader, id) {
			t.Errorf("leader %s did not publish %s", leader, id)
		}
		if slices.Contains(byFollower, id) {
			t.Errorf("follower %s published %s", follower, id)
		}
	}
	if relays[follower].r.Published() != 0 {
		t.Errorf("follower %s published %d records, want 0", follower, relays[follower].r.Published())
	}
	for id, copies := range consume(t, since, ours, 20*time.Second) {
		if len(copies) != 1 {
			t.Errorf("event %s on Kafka %d times, want exactly 1 (no crash, one publisher)", id, len(copies))
		}
	}

	// Failover: stop the leader; the follower must take over.
	relays[leader].stop()
	deadline = time.Now().Add(10 * time.Second)
	for !relays[follower].r.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatalf("follower %s never became leader after %s stopped", follower, leader)
		}
		time.Sleep(20 * time.Millisecond)
	}
	late := allIDs(newOrders(t, pool, 1, 0))
	waitPublished(t, pool, late, 20*time.Second)
	mu.Lock()
	ok := slices.Contains(publishedBy[follower], late[0])
	mu.Unlock()
	if !ok {
		t.Fatalf("after failover, %s must publish new events", follower)
	}
	t.Logf("leader %s published all 10, follower %s published 0; after %s stopped, %s took over", leader, follower, leader, follower)
}
