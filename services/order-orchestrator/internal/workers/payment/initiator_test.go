package payment_test

// Integration tests: the real orders schema (orders_svc), the REAL payment adapter
// (node services/payment-adapter, Task 19) as a child process, real HTTP through a
// recording proxy. Each test uses a fresh customer and scopes the worker to it, so
// leftover orders in the dev database are never touched.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/events/contracttest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient/adaptertest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/payment"
)

const callbackURL = "http://127.0.0.1:9/internal/payment-callbacks"

type env struct {
	pool     *pgxpool.Pool
	st       *store.Store
	customer string
	adapter  *adaptertest.Adapter
	rec      *adaptertest.Recorder
	client   *paymentclient.Client
	logs     *syncBuffer
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func setup(t *testing.T) *env {
	t.Helper()
	p := storetest.Pool(t)
	a := adaptertest.Start(t)
	rec := adaptertest.Record(t, a.URL)
	return &env{
		pool: p, st: store.New(p), customer: storetest.NewCustomer(t, p), adapter: a, rec: rec,
		client: paymentclient.New(paymentclient.Config{BaseURL: rec.URL, ServiceToken: adaptertest.Token, Timeout: 3 * time.Second}),
		logs:   &syncBuffer{},
	}
}

func (e *env) worker(mod ...func(*payment.Config)) *payment.Worker {
	cfg := payment.Config{
		CallbackURL: callbackURL, Interval: 50 * time.Millisecond, Concurrency: 1, Scope: e.customer,
		Timing: store.PaymentTiming{ResumeAfter: time.Second, PendingCheckAfter: 2 * time.Minute, UnknownCheckAfter: 5 * time.Second},
	}
	for _, m := range mod {
		m(&cfg)
	}
	return payment.New(e.st, e.client, cfg, slog.New(slog.NewJSONHandler(e.logs, nil)))
}

// reservedOrder creates an order of total `amount` (one line) and moves it to
// STOCK_RESERVED, as the inventory consumer would. Returns its id and correlationId.
func (e *env) reservedOrder(t *testing.T, amount int64) (string, string) {
	t.Helper()
	ctx := context.Background()
	var h [32]byte
	copy(h[:], uuid.NewString())
	corr := uuid.NewString()
	res, err := e.st.CreateOrder(ctx, store.NewOrder{
		ID: uuid.NewString(), CustomerID: e.customer, IdempotencyKey: "k-" + uuid.NewString()[:12], RequestHash: h,
		CorrelationID: corr, Items: []store.Item{{SKU: "SKU-PAY-1", Quantity: 1, UnitPriceMinor: amount}}, TotalMinor: amount, Currency: "EGP",
	})
	if err != nil {
		t.Fatal(err)
	}
	o := res.Order.Domain()
	out, err := order.Transition(o, order.InventoryReserved{})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.st.ApplyTransition(ctx, o, out, store.Cause{CorrelationID: corr, CausationID: uuid.NewString()}); err != nil {
		t.Fatal(err)
	}
	return o.ID, corr
}

type snapshot struct {
	Status, Reason       string
	Attempt, AttemptStat string
	Alert                string
	Confirmed, Cancelled int
	CancelReason         string
	History              []string
}

func (e *env) state(t *testing.T, orderID string) snapshot {
	t.Helper()
	ctx := context.Background()
	var s snapshot
	var reason, attempt, astatus, alert *string
	if err := e.pool.QueryRow(ctx, `
		SELECT o.status, o.status_reason, p.attempt_id::text, p.status, p.alert
		FROM orders o LEFT JOIN payment_attempts p ON p.order_id = o.id WHERE o.id = $1`, orderID).
		Scan(&s.Status, &reason, &attempt, &astatus, &alert); err != nil {
		t.Fatal(err)
	}
	s.Reason, s.Attempt, s.AttemptStat, s.Alert = deref(reason), deref(attempt), deref(astatus), deref(alert)
	_ = e.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE event_type='OrderConfirmed'), count(*) FILTER (WHERE event_type='OrderCancelled'),
		coalesce(max(payload::jsonb->'data'->>'reason') FILTER (WHERE event_type='OrderCancelled'), '')
		FROM outbox WHERE msg_key = $1`, orderID).Scan(&s.Confirmed, &s.Cancelled, &s.CancelReason)
	rows, err := e.pool.Query(ctx, `SELECT "trigger" || ':' || to_status FROM order_history WHERE order_id = $1 ORDER BY id`, orderID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var h string
		_ = rows.Scan(&h)
		s.History = append(s.History, h)
	}
	return s
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// drain runs Step until there is no more work (bounded).
func drain(t *testing.T, w *payment.Worker) {
	t.Helper()
	for i := 0; i < 200; i++ {
		did, err := w.Step(context.Background())
		if err != nil {
			t.Fatalf("step: %v", err)
		}
		if !did {
			return
		}
	}
	t.Fatal("worker never ran out of work")
}

func outboxPayloads(t *testing.T, p *pgxpool.Pool, orderID string) [][]byte {
	t.Helper()
	rows, err := p.Query(context.Background(), `SELECT payload::text FROM outbox WHERE msg_key = $1 AND event_type <> 'OrderCreated' ORDER BY seq`, orderID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out [][]byte
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		out = append(out, []byte(s))
	}
	return out
}

func TestSuccessConfirmsOnceAndSendsTheContractRequest(t *testing.T) {
	e := setup(t)
	id, corr := e.reservedOrder(t, 125000)
	drain(t, e.worker())

	s := e.state(t, id)
	if s.Status != "CONFIRMED" || s.AttemptStat != "CONFIRMED" || s.Confirmed != 1 || s.Cancelled != 0 {
		t.Fatalf("state %+v", s)
	}
	want := []string{"OrderCreated:PENDING", "InventoryReserved:STOCK_RESERVED", "PaymentInitiated:PAYMENT_PENDING", "PaymentConfirmed:CONFIRMED"}
	if strings.Join(s.History, ",") != strings.Join(want, ",") {
		t.Fatalf("history %v", s.History)
	}
	// OrderConfirmed is contract-valid, keeps the original correlationId and is caused by the attempt.
	payloads := outboxPayloads(t, e.pool, id)
	contracttest.Validate(t, payloads...)
	var env struct{ CorrelationID, CausationID string }
	_ = json.Unmarshal(payloads[0], &env)
	if env.CorrelationID != corr || env.CausationID != s.Attempt {
		t.Errorf("envelope correlation %s causation %s, want %s / %s", env.CorrelationID, env.CausationID, corr, s.Attempt)
	}

	calls := e.rec.Calls()
	if len(calls) != 1 || calls[0].Method != "POST" || calls[0].Path != "/payments" {
		t.Fatalf("calls %+v", calls)
	}
	c := calls[0]
	var body map[string]any
	if err := json.Unmarshal(c.Body, &body); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(body))
	for k := range body {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if strings.Join(keys, ",") != "amountMinor,attemptId,callbackUrl,currency,orderId" {
		t.Errorf("request body keys %v (want exactly the contract's five)", keys)
	}
	if body["attemptId"] != s.Attempt || body["orderId"] != id || body["amountMinor"] != float64(125000) ||
		body["currency"] != "EGP" || body["callbackUrl"] != callbackURL {
		t.Errorf("request body %s", c.Body)
	}
	if c.CorrelationID != corr || !c.TokenSent {
		t.Errorf("headers: correlation %q (want %q), token sent %t", c.CorrelationID, corr, c.TokenSent)
	}
}

func TestFailCancelsWithPaymentFailedOnce(t *testing.T) {
	e := setup(t)
	id, _ := e.reservedOrder(t, 125090) // amount rule: FAIL
	drain(t, e.worker())
	s := e.state(t, id)
	if s.Status != "CANCELLED" || s.Reason != "PAYMENT_FAILED" || s.AttemptStat != "FAILED" ||
		s.Cancelled != 1 || s.CancelReason != "PAYMENT_FAILED" || s.Confirmed != 0 {
		t.Fatalf("state %+v", s)
	}
	contracttest.Validate(t, outboxPayloads(t, e.pool, id)...)
}

// The INITIATING row and PAYMENT_PENDING are committed BEFORE the adapter is
// called: while the call is held in flight (TIMEOUT_CHARGED with a 2 s hold, less
// than the 3 s timeout), the database already shows both.
func TestInitiatingIsCommittedBeforeTheCall(t *testing.T) {
	e := setup(t)
	id, _ := e.reservedOrder(t, 125000)
	e.adapter.SetScenario(t, id, "TIMEOUT_CHARGED", 2000)
	w := e.worker()
	done := make(chan error, 1)
	go func() { _, err := w.Step(context.Background()); done <- err }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	call, err := e.rec.WaitInFlight(ctx)
	if err != nil {
		t.Fatal("no call reached the adapter")
	}
	inFlight := e.state(t, id) // the adapter is still holding the answer
	if inFlight.Status != "PAYMENT_PENDING" || inFlight.AttemptStat != "INITIATING" || inFlight.Attempt != call.AttemptID() {
		t.Fatalf("while the call is in flight: %+v (call for attempt %s)", inFlight, call.AttemptID())
	}
	var attemptAt time.Time
	if err := e.pool.QueryRow(context.Background(), `SELECT created_at FROM payment_attempts WHERE order_id = $1`, id).Scan(&attemptAt); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// The adapter's own record of the payment, stamped by the same Postgres clock
	// when it received the call: the INITIATING row is older.
	p, err := e.client.Get(context.Background(), call.AttemptID(), uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	if !attemptAt.Before(p.UpdatedAt) {
		t.Errorf("attempt row created %v, adapter created the payment %v: the row must be first", attemptAt, p.UpdatedAt)
	}
	t.Logf("INITIATING row %s, adapter payment %s (+%s)", attemptAt.Format(time.RFC3339Nano), p.UpdatedAt.Format(time.RFC3339Nano), p.UpdatedAt.Sub(attemptAt))
	if s := e.state(t, id); s.Status != "CONFIRMED" {
		t.Fatalf("after the answer: %+v", s)
	}
}

func TestTimeoutsAreUnknownNeverFailed(t *testing.T) {
	for _, tc := range []struct {
		name       string
		amount     int64
		adapterGet string // what GET /payments says afterwards
	}{
		{"TIMEOUT_CHARGED (money moved, answer lost)", 125093, "CONFIRMED"},
		{"TIMEOUT_NOT_CHARGED (nothing created)", 125094, "404"},
		{"ERROR_THEN_SUCCESS (first try 500)", 125095, "404"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := setup(t)
			id, _ := e.reservedOrder(t, tc.amount)
			started := time.Now()
			drain(t, e.worker())
			s := e.state(t, id)
			if s.Status != "PAYMENT_UNKNOWN" || s.AttemptStat != "UNKNOWN" || s.Cancelled != 0 || s.Confirmed != 0 || s.Reason != "" {
				t.Fatalf("state %+v", s)
			}
			if s.History[len(s.History)-1] != "PaymentTimedOut:PAYMENT_UNKNOWN" {
				t.Errorf("history %v", s.History)
			}
			if tc.amount != 125095 && time.Since(started) < 3*time.Second {
				t.Errorf("the 3 s timeout should have been reached")
			}
			p, err := e.client.Get(context.Background(), s.Attempt, uuid.NewString())
			got := string(p.Status)
			if errors.Is(err, paymentclient.ErrNotFound) {
				got = "404"
			} else if err != nil {
				t.Fatal(err)
			}
			if got != tc.adapterGet {
				t.Errorf("adapter GET says %s, want %s", got, tc.adapterGet)
			}
		})
	}
}

func TestPendingAnswerWaitsForTheCallback(t *testing.T) {
	e := setup(t)
	id, _ := e.reservedOrder(t, 125091) // DELAYED_SUCCESS: 200 PENDING
	drain(t, e.worker())
	s := e.state(t, id)
	if s.Status != "PAYMENT_PENDING" || s.AttemptStat != "PENDING" || s.Confirmed != 0 {
		t.Fatalf("state %+v", s)
	}
	var due bool
	_ = e.pool.QueryRow(context.Background(), `SELECT next_check_at > now() + interval '1 minute' FROM payment_attempts WHERE order_id = $1`, id).Scan(&due)
	if !due {
		t.Error("a PENDING attempt must be scheduled for reconciliation (PAYMENT_PENDING_CHECK_AFTER)")
	}
}

// A 4xx from the adapter (here 401: wrong service token) is our bug or a
// misconfiguration: UNKNOWN with the ADAPTER_REJECTED alert, logged at ERROR with
// the status. Never FAILED.
func TestAdapter4xxIsUnknownWithAlertNeverFailed(t *testing.T) {
	e := setup(t)
	e.client = paymentclient.New(paymentclient.Config{BaseURL: e.rec.URL, ServiceToken: "wrong-token-wrong-token", Timeout: 3 * time.Second})
	id, _ := e.reservedOrder(t, 125000)
	drain(t, e.worker())
	s := e.state(t, id)
	if s.Status != "PAYMENT_UNKNOWN" || s.AttemptStat != "UNKNOWN" || s.Alert != store.AlertAdapterRejected || s.Cancelled != 0 {
		t.Fatalf("state %+v", s)
	}
	logs := e.logs.String()
	if !strings.Contains(logs, `"level":"ERROR"`) || !strings.Contains(logs, "401") || !strings.Contains(logs, `"orderId":"`+id+`"`) {
		t.Errorf("want an ERROR line with the status and the orderId:\n%s", logs)
	}
	if strings.Contains(logs, "wrong-token-wrong-token") || strings.Contains(logs, adaptertest.Token) {
		t.Error("a service token was logged")
	}
}

// The process dies right after the INITIATING commit (the hook), before the call.
// A restarted worker resumes the SAME attemptId; the adapter sees exactly one
// payment and the order resolves.
func TestCrashAfterInitiatingCommitResumesTheSameAttempt(t *testing.T) {
	e := setup(t)
	id, _ := e.reservedOrder(t, 125000)
	crashing := e.worker(func(c *payment.Config) {
		c.AfterInitiateCommit = func(store.PaymentAttempt) error { return payment.ErrSimulatedCrash }
	})
	if _, err := crashing.Step(context.Background()); !errors.Is(err, payment.ErrSimulatedCrash) {
		t.Fatalf("err = %v", err)
	}
	before := e.state(t, id)
	if before.Status != "PAYMENT_PENDING" || before.AttemptStat != "INITIATING" || len(e.rec.Calls()) != 0 {
		t.Fatalf("after the crash: %+v, calls %d", before, len(e.rec.Calls()))
	}

	restarted := e.worker()
	if did, _ := restarted.Step(context.Background()); did {
		t.Fatal("an INITIATING attempt younger than PAYMENT_RESUME_AFTER must not be resumed yet")
	}
	time.Sleep(1200 * time.Millisecond) // ResumeAfter = 1s
	drain(t, restarted)

	after := e.state(t, id)
	if after.Status != "CONFIRMED" || after.Attempt != before.Attempt || after.Confirmed != 1 {
		t.Fatalf("after resume: %+v (attempt before %s)", after, before.Attempt)
	}
	calls := e.rec.Calls()
	if len(calls) != 1 || calls[0].AttemptID() != before.Attempt {
		t.Fatalf("adapter calls %+v", calls)
	}
	p, err := e.client.Get(context.Background(), before.Attempt, uuid.NewString())
	if err != nil || p.Status != paymentclient.StatusConfirmed || p.OrderID != id {
		t.Fatalf("adapter payment %+v err %v", p, err)
	}
}

// The process died after the adapter charged but before the answer was stored
// (simulated: the call is made, nothing is stored). The resume POSTs the SAME
// attemptId again; the adapter returns the existing payment: still one payment.
func TestResumeAfterAnUnstoredAnswerReusesTheAttemptId(t *testing.T) {
	e := setup(t)
	id, _ := e.reservedOrder(t, 125000)
	crashing := e.worker(func(c *payment.Config) {
		c.AfterInitiateCommit = func(a store.PaymentAttempt) error {
			// the call the dead process made; its answer was never stored
			if _, err := e.client.Create(context.Background(), paymentclient.CreateRequest{
				AttemptID: a.AttemptID, OrderID: a.OrderID, AmountMinor: a.AmountMinor, Currency: a.Currency, CallbackURL: callbackURL,
			}, a.CorrelationID); err != nil {
				t.Errorf("first call: %v", err)
			}
			return payment.ErrSimulatedCrash
		}
	})
	_, _ = crashing.Step(context.Background())
	time.Sleep(1200 * time.Millisecond)
	drain(t, e.worker())

	s := e.state(t, id)
	if s.Status != "CONFIRMED" || s.Confirmed != 1 {
		t.Fatalf("state %+v", s)
	}
	calls := e.rec.Calls()
	if len(calls) != 2 || calls[0].AttemptID() != s.Attempt || calls[1].AttemptID() != s.Attempt {
		t.Fatalf("want 2 calls with attempt %s, got %+v", s.Attempt, calls)
	}
}

func TestResumeGivesUpAfterMaxTries(t *testing.T) {
	e := setup(t)
	id, _ := e.reservedOrder(t, 125000)
	crashing := e.worker(func(c *payment.Config) {
		c.AfterInitiateCommit = func(store.PaymentAttempt) error { return payment.ErrSimulatedCrash }
	})
	_, _ = crashing.Step(context.Background())
	// as if every resume so far had died before storing its answer
	if _, err := e.pool.Exec(context.Background(), `UPDATE payment_attempts SET tries = 3, next_check_at = now() WHERE order_id = $1`, id); err != nil {
		t.Fatal(err)
	}
	drain(t, e.worker(func(c *payment.Config) { c.ResumeMaxTries = 3 }))
	s := e.state(t, id)
	if s.Status != "PAYMENT_UNKNOWN" || s.AttemptStat != "UNKNOWN" || s.Cancelled != 0 {
		t.Fatalf("state %+v", s)
	}
	if len(e.rec.Calls()) != 0 {
		t.Error("giving up must not call the adapter")
	}
}

// Two initiator instances (each with 4 goroutines) racing over 20 orders: every
// order gets exactly one attempt, one PaymentInitiated, and one adapter call.
func TestTwoInitiatorsNeverInitiateTheSameOrderTwice(t *testing.T) {
	e := setup(t)
	const n = 20
	ids := make([]string, n)
	for i := range ids {
		ids[i], _ = e.reservedOrder(t, 125000+int64(i)) // 00-19: SUCCESS
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		w := e.worker(func(c *payment.Config) { c.Concurrency = 4 })
		wg.Add(1)
		go func() { defer wg.Done(); _ = w.Run(ctx) }()
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var done int
		_ = e.pool.QueryRow(context.Background(), `SELECT count(*) FROM orders WHERE customer_id = $1 AND status = 'CONFIRMED'`, e.customer).Scan(&done)
		if done == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d confirmed", done, n)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	wg.Wait()

	perOrder := map[string]map[string]int{}
	for _, c := range e.rec.Calls() {
		if perOrder[c.OrderID()] == nil {
			perOrder[c.OrderID()] = map[string]int{}
		}
		perOrder[c.OrderID()][c.AttemptID()]++
	}
	for _, id := range ids {
		var attempts, initiated, confirmedEvents int
		_ = e.pool.QueryRow(context.Background(), `SELECT
			(SELECT count(*) FROM payment_attempts WHERE order_id = $1),
			(SELECT count(*) FROM order_history WHERE order_id = $1 AND "trigger" = 'PaymentInitiated'),
			(SELECT count(*) FROM outbox WHERE msg_key = $1::text AND event_type = 'OrderConfirmed')`, id).
			Scan(&attempts, &initiated, &confirmedEvents)
		if attempts != 1 || initiated != 1 || confirmedEvents != 1 {
			t.Errorf("order %s: attempts=%d PaymentInitiated=%d OrderConfirmed=%d", id, attempts, initiated, confirmedEvents)
		}
		if len(perOrder[id]) != 1 {
			t.Errorf("order %s: calls by attemptId %v (want one attemptId)", id, perOrder[id])
		}
		for _, calls := range perOrder[id] {
			if calls != 1 {
				t.Errorf("order %s: %d adapter calls, want 1", id, calls)
			}
		}
	}
}

// Orders the worker must never touch: other states, deferred cancels, other customers.
func TestOnlyStockReservedOrdersAreInitiated(t *testing.T) {
	e := setup(t)
	reserved, _ := e.reservedOrder(t, 125000)
	pending, _ := e.reservedOrder(t, 125000)
	if _, err := e.pool.Exec(context.Background(), `UPDATE orders SET status = 'PENDING' WHERE id = $1`, pending); err != nil {
		t.Fatal(err)
	}
	drain(t, e.worker())
	if s := e.state(t, reserved); s.Status != "CONFIRMED" {
		t.Errorf("reserved: %+v", s)
	}
	if s := e.state(t, pending); s.Status != "PENDING" || s.Attempt != "" {
		t.Errorf("PENDING must not be paid: %+v", s)
	}
}

// Task 30 (ADR-049): an idle initiator does not wait out its poll interval when it is woken:
// the consumer signals Wake after committing an order's move to STOCK_RESERVED. With a 1 h
// interval only the wake-up can explain the pick-up; without it the order stays waiting.
func TestWakeEndsTheIdleWaitAtOnce(t *testing.T) {
	e := setup(t)
	wake := make(chan struct{}, 1)
	w := e.worker(func(c *payment.Config) { c.Interval = time.Hour; c.Wake = wake })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	time.Sleep(300 * time.Millisecond) // the loop found no work and is now in its idle wait
	id, _ := e.reservedOrder(t, 1000)
	time.Sleep(700 * time.Millisecond)
	if s := e.state(t, id); s.Status != "STOCK_RESERVED" || s.Attempt != "" {
		t.Fatalf("picked up without a wake-up (interval 1h): %+v", s)
	}

	woken := time.Now()
	wake <- struct{}{}
	deadline := time.Now().Add(5 * time.Second)
	for e.state(t, id).Status != "CONFIRMED" {
		if time.Now().After(deadline) {
			t.Fatalf("not initiated within 5 s of the wake-up: %+v", e.state(t, id))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if took := time.Since(woken); took > 2*time.Second {
		t.Fatalf("wake-up to CONFIRMED took %v", took)
	}
	if s := e.state(t, id); s.Confirmed != 1 {
		t.Fatalf("OrderConfirmed events = %d, want 1", s.Confirmed)
	}
}
