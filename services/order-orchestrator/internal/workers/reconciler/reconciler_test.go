package reconciler_test

// Reconciliation against the REAL adapter (child process), the real orders schema
// and the real callback route. The initiator and the reconciler talk to the adapter
// through separate recording proxies, so every test can assert that the reconciler
// only ever sent GETs.

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/callback"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/httpapi"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient/adaptertest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/payment"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/reconciler"
)

type env struct {
	pool      *pgxpool.Pool
	st        *store.Store
	customer  string
	adapter   *adaptertest.Adapter
	recInit   *adaptertest.Recorder
	recRecon  *adaptertest.Recorder
	initiator *payment.Worker
	recon     *reconciler.Reconciler
	// gateOpen controls the callback route. Closed: every delivery gets 503, so a
	// callback stays "lost" whichever adapter process sends it. (Every test adapter
	// shares the payments schema, and `go test ./...` runs packages in parallel, so
	// another package's adapter may dispatch this test's callbacks.)
	gateOpen *atomic.Bool
}

var quiet = slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))

func setup(t *testing.T, adapterEnv ...string) *env {
	t.Helper()
	p := storetest.Pool(t)
	st := store.New(p)
	customer := storetest.NewCustomer(t, p)
	a := adaptertest.Start(t, adapterEnv...)
	recInit := adaptertest.Record(t, a.URL)
	recRecon := adaptertest.Record(t, a.URL)
	api := httptest.NewServer(httpapi.New(httpapi.Deps{
		Callbacks: callback.New(adaptertest.CallbackSecret, st, quiet, httpapi.CorrelationID, store.IsUnavailable), Log: quiet,
	}))
	t.Cleanup(api.Close)
	target, _ := url.Parse(api.URL)
	proxy := httputil.NewSingleHostReverseProxy(target)
	gateOpen := &atomic.Bool{}
	gateOpen.Store(true)
	cbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !gateOpen.Load() {
			http.Error(w, "closed by the test", http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(cbSrv.Close)
	timing := store.PaymentTiming{ResumeAfter: 200 * time.Millisecond, PendingCheckAfter: 500 * time.Millisecond, UnknownCheckAfter: 100 * time.Millisecond}
	initiator := payment.New(st,
		paymentclient.New(paymentclient.Config{BaseURL: recInit.URL, ServiceToken: adaptertest.Token, Timeout: 3 * time.Second}),
		payment.Config{CallbackURL: cbSrv.URL + "/internal/payment-callbacks", Concurrency: 1, Scope: customer, Timing: timing}, quiet)
	recon := reconciler.New(st,
		paymentclient.New(paymentclient.Config{BaseURL: recRecon.URL, ServiceToken: adaptertest.Token, Timeout: 3 * time.Second}),
		reconciler.Config{FirstCheck: 100 * time.Millisecond, MaxBackoff: time.Second, MaxPerHour: 1000, Scope: customer}, quiet)
	return &env{pool: p, st: st, customer: customer, adapter: a, recInit: recInit, recRecon: recRecon, initiator: initiator, recon: recon, gateOpen: gateOpen}
}

func (e *env) reservedOrder(t *testing.T, amount int64) string {
	t.Helper()
	ctx := context.Background()
	var h [32]byte
	copy(h[:], uuid.NewString())
	corr := uuid.NewString()
	res, err := e.st.CreateOrder(ctx, store.NewOrder{
		ID: uuid.NewString(), CustomerID: e.customer, IdempotencyKey: "k-" + uuid.NewString()[:12], RequestHash: h,
		CorrelationID: corr, Items: []store.Item{{SKU: "SKU-REC-1", Quantity: 1, UnitPriceMinor: amount}}, TotalMinor: amount, Currency: "EGP",
	})
	if err != nil {
		t.Fatal(err)
	}
	o := res.Order.Domain()
	out, _ := order.Transition(o, order.InventoryReserved{})
	if err := e.st.ApplyTransition(ctx, o, out, store.Cause{CorrelationID: corr, CausationID: uuid.NewString()}); err != nil {
		t.Fatal(err)
	}
	return o.ID
}

func step(t *testing.T, w interface {
	Step(context.Context) (bool, error)
}) bool {
	t.Helper()
	did, err := w.Step(context.Background())
	if err != nil {
		t.Fatalf("step: %v", err)
	}
	return did
}

// until runs f every 100 ms until it returns true (or fails the test).
func until(t *testing.T, what string, timeout time.Duration, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

type state struct {
	Order, Attempt, Attempt2 string
	Confirmed, Cancelled     int
	PaymentRows              int
	Causation                string
}

func (e *env) state(t *testing.T, orderID string) state {
	t.Helper()
	var s state
	err := e.pool.QueryRow(context.Background(), `
		SELECT o.status, p.attempt_id::text, p.status,
		       (SELECT count(*) FROM outbox WHERE msg_key = o.id::text AND event_type = 'OrderConfirmed'),
		       (SELECT count(*) FROM outbox WHERE msg_key = o.id::text AND event_type = 'OrderCancelled'),
		       (SELECT count(*) FROM order_history WHERE order_id = o.id AND "trigger" IN ('PaymentConfirmed', 'PaymentFailed')),
		       coalesce((SELECT payload::jsonb->>'causationId' FROM outbox WHERE msg_key = o.id::text AND event_type IN ('OrderConfirmed','OrderCancelled') LIMIT 1), '')
		FROM orders o JOIN payment_attempts p ON p.order_id = o.id WHERE o.id = $1`, orderID).
		Scan(&s.Order, &s.Attempt, &s.Attempt2, &s.Confirmed, &s.Cancelled, &s.PaymentRows, &s.Causation)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// onlyGets fails the test if the reconciler's proxy saw anything but GET /payments/{id}.
func onlyGets(t *testing.T, r *adaptertest.Recorder) int {
	t.Helper()
	calls := r.Calls()
	for _, c := range calls {
		if c.Method != "GET" || len(c.Body) != 0 {
			t.Errorf("the reconciler sent %s %s (body %q): it may only GET", c.Method, c.Path, c.Body)
		}
	}
	return len(calls)
}

// TIMEOUT_CHARGED: the initiator times out (PAYMENT_UNKNOWN); the reconciler's GET
// finds CONFIRMED; the order ends CONFIRMED with exactly one charge and one
// OrderConfirmed.
func TestTimeoutChargedIsReconciledToConfirmed(t *testing.T) {
	e := setup(t)
	id := e.reservedOrder(t, 125093)
	step(t, e.initiator)
	if s := e.state(t, id); s.Order != "PAYMENT_UNKNOWN" || s.Attempt2 != "UNKNOWN" {
		t.Fatalf("after the timeout: %+v", s)
	}
	until(t, "reconciliation", 5*time.Second, func() bool { step(t, e.recon); return e.state(t, id).Order == "CONFIRMED" })
	s := e.state(t, id)
	if s.Attempt2 != "CONFIRMED" || s.Confirmed != 1 || s.Cancelled != 0 || s.PaymentRows != 1 || s.Causation != s.Attempt {
		t.Fatalf("state %+v (causationId must be the attemptId)", s)
	}
	if p, c := e.adapter.Ledger(t, s.Attempt); p != 1 || c != 1 {
		t.Fatalf("adapter ledger: %d payments, %d charges", p, c)
	}
	if n := onlyGets(t, e.recRecon); n < 1 {
		t.Fatal("the reconciler made no GET")
	}
}

// TIMEOUT_NOT_CHARGED: GET is 404 (the POST never arrived), so the SAME attemptId
// is POSTed again by the initiator; the second try succeeds. One payment, one charge.
func TestTimeoutNotChargedIsPostedAgainWithTheSameAttempt(t *testing.T) {
	e := setup(t)
	id := e.reservedOrder(t, 125094)
	step(t, e.initiator)
	first := e.state(t, id)
	if first.Order != "PAYMENT_UNKNOWN" {
		t.Fatalf("after the timeout: %+v", first)
	}
	time.Sleep(700 * time.Millisecond) // the adapter finishes holding the first request
	until(t, "a reconciliation GET answered 404", 5*time.Second, func() bool {
		step(t, e.recon)
		return e.state(t, id).Attempt2 == "INITIATING"
	})
	if s := e.state(t, id); s.Order != "PAYMENT_UNKNOWN" {
		t.Fatalf("while re-queued the order stays PAYMENT_UNKNOWN: %+v", s)
	}
	until(t, "the second POST", 5*time.Second, func() bool { step(t, e.initiator); return e.state(t, id).Order == "CONFIRMED" })
	s := e.state(t, id)
	if s.Attempt != first.Attempt || s.Confirmed != 1 || s.PaymentRows != 1 {
		t.Fatalf("state %+v (first attempt %s)", s, first.Attempt)
	}
	if p, c := e.adapter.Ledger(t, s.Attempt); p != 1 || c != 1 {
		t.Fatalf("adapter ledger: %d payments, %d charges", p, c)
	}
	posts := e.recInit.Calls()
	if len(posts) != 2 || posts[0].AttemptID() != s.Attempt || posts[1].AttemptID() != s.Attempt {
		t.Fatalf("initiator POSTs %+v (want 2 with attempt %s)", posts, s.Attempt)
	}
	onlyGets(t, e.recRecon)
}

// DELAYED_SUCCESS whose callback is lost (dispatch disabled): after
// PAYMENT_PENDING_CHECK_AFTER the reconciler finds CONFIRMED.
func TestLostCallbackIsFoundByTheReconciler(t *testing.T) {
	e := setup(t, "PAYMENT_CALLBACK_DISPATCH_ENABLED=false", "PAYMENT_DELAYED_OUTCOME_MS=300")
	e.gateOpen.Store(false) // the callback is lost: no delivery is ever accepted
	id := e.reservedOrder(t, 125091)
	step(t, e.initiator)
	if s := e.state(t, id); s.Order != "PAYMENT_PENDING" || s.Attempt2 != "PENDING" {
		t.Fatalf("after the POST: %+v", s)
	}
	until(t, "reconciliation of the PENDING payment", 8*time.Second, func() bool {
		step(t, e.recon)
		return e.state(t, id).Order == "CONFIRMED"
	})
	s := e.state(t, id)
	if s.Confirmed != 1 || s.PaymentRows != 1 {
		t.Fatalf("state %+v", s)
	}
	if cbs := e.adapter.Callbacks(t, s.Attempt); len(cbs) != 1 || cbs[0].Status != "PENDING" {
		t.Fatalf("the callback should still be undelivered (lost): %+v", cbs)
	}
	var inbox int
	_ = e.pool.QueryRow(context.Background(), `SELECT count(*) FROM callback_inbox WHERE attempt_id = $1`, s.Attempt).Scan(&inbox)
	if inbox != 0 {
		t.Fatalf("a callback was received (%d inbox rows): it was supposed to be lost", inbox)
	}
	onlyGets(t, e.recRecon)
}

// A callback (sent by the REAL adapter to the real route) and a reconciliation
// racing, 50 times: exactly one transition and one event each time.
func TestCallbackAndReconcilerRacing50Times(t *testing.T) {
	e := setup(t, "PAYMENT_CALLBACK_DISPATCH_ENABLED=false", "PAYMENT_DELAYED_OUTCOME_MS=50")
	e.gateOpen.Store(false) // nothing may settle the payments before the races
	const n = 50
	ids := make([]string, n)
	for i := range ids {
		ids[i] = e.reservedOrder(t, 125091)
	}
	for range ids {
		step(t, e.initiator)
	}
	type item struct {
		a  store.PaymentAttempt
		ev string
	}
	items := make([]item, n)
	for i, id := range ids {
		a, err := e.st.PaymentAttemptOf(context.Background(), id)
		if err != nil || a.Status != store.AttemptPending {
			t.Fatalf("order %d: attempt %+v err %v", i, a, err)
		}
		var cbs []adaptertest.CallbackInfo
		until(t, "the adapter's final outcome", 5*time.Second, func() bool { cbs = e.adapter.Callbacks(t, a.AttemptID); return len(cbs) == 1 })
		items[i] = item{a: a, ev: cbs[0].ProviderEventID}
	}
	wins := map[string]int{}
	// From here a dispatcher of ANY test adapter may also deliver the callback: that
	// is just one more racer; the property (one transition, one event) must still hold.
	e.gateOpen.Store(true)
	for i, it := range items {
		var wg sync.WaitGroup
		var status int
		var ps string
		var rerr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(rand.IntN(2000)) * time.Microsecond)
			status = e.adapter.SendCallback(t, it.ev, "duplicate") // a real, correctly signed delivery
		}()
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(rand.IntN(2000)) * time.Microsecond)
			ps, rerr = e.recon.Check(context.Background(), it.a)
		}()
		wg.Wait()
		if status != 200 || rerr != nil || ps != "CONFIRMED" {
			t.Fatalf("race %d: callback %d, reconcile %q err %v", i, status, ps, rerr)
		}
		s := e.state(t, ids[i])
		if s.Order != "CONFIRMED" || s.Attempt2 != "CONFIRMED" || s.Confirmed != 1 || s.PaymentRows != 1 {
			t.Fatalf("race %d: %+v", i, s)
		}
		var inbox string
		_ = e.pool.QueryRow(context.Background(), `SELECT result FROM callback_inbox WHERE provider_event_id = $1`, it.ev).Scan(&inbox)
		if s.Causation == it.ev {
			wins["callback"]++
		} else if s.Causation == it.a.AttemptID {
			wins["reconciler"]++
		}
		if (s.Causation == it.ev) != (inbox == "APPLIED") {
			t.Fatalf("race %d: event caused by %s but the inbox says %s", i, s.Causation, inbox)
		}
	}
	t.Logf("50 races: first writer %v (the other was STALE each time)", wins)
	onlyGets(t, e.recRecon)
}

// The back-off grows and at most MaxPerHour checks are claimed per attempt per hour;
// the attempt is deferred, never dropped.
func TestChecksBackOffAndAreBoundedPerHour(t *testing.T) {
	e := setup(t)
	id := e.reservedOrder(t, 125093)
	step(t, e.initiator) // UNKNOWN
	attempt := e.state(t, id).Attempt
	ctx := context.Background()
	backoff := func(checks int) time.Duration { return time.Duration(checks) * time.Minute }
	due := func() {
		if _, err := e.pool.Exec(ctx, `UPDATE payment_attempts SET next_check_at = now() WHERE attempt_id = $1`, attempt); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 2; i++ {
		due()
		a, err := e.st.ClaimCheck(ctx, e.customer, 2, backoff)
		if err != nil || a.AttemptID != attempt {
			t.Fatalf("claim %d: %+v %v", i, a, err)
		}
		var mins float64
		_ = e.pool.QueryRow(ctx, `SELECT extract(epoch FROM next_check_at - now()) / 60 FROM payment_attempts WHERE attempt_id = $1`, attempt).Scan(&mins)
		if mins < float64(i)-0.1 || mins > float64(i)+0.1 {
			t.Errorf("claim %d: next check in %.2f min, want %d (growing back-off)", i, mins, i)
		}
	}
	due()
	if _, err := e.st.ClaimCheck(ctx, e.customer, 2, backoff); !errors.Is(err, store.ErrNoWork) {
		t.Fatalf("third claim in the hour: %v, want ErrNoWork", err)
	}
	var status string
	var deferredMins float64
	_ = e.pool.QueryRow(ctx, `SELECT status, extract(epoch FROM next_check_at - checks_window_start) / 60 FROM payment_attempts WHERE attempt_id = $1`, attempt).
		Scan(&status, &deferredMins)
	if status != "UNKNOWN" || deferredMins < 59.9 || deferredMins > 60.1 {
		t.Fatalf("over budget: status %s, next check %.1f min after the window start (want UNKNOWN, 60)", status, deferredMins)
	}
}
