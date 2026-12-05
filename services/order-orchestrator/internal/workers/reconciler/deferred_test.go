package reconciler_test

// Task 23: a deferred cancel is resolved by the payment outcome, never executed
// while a charge may succeed. Three real paths (real adapter, real initiator,
// real callback route, real reconciler, real cancel use case), plus the exceptions
// list for every kind.

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/cancel"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/payment"
)

func (e *env) customerCancel(t *testing.T, id string) cancel.Result {
	t.Helper()
	corr := uuid.NewString()
	res, err := cancel.New(e.st).Cancel(context.Background(), id, e.customer, order.ReasonCustomer, store.Cause{CorrelationID: corr, CausationID: corr})
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	return res
}

// kinds returns the exception kinds listed for one order.
func (e *env) kinds(t *testing.T, id string) map[string]bool {
	t.Helper()
	items, err := e.st.ListExceptions(context.Background(), 100)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for _, it := range items {
		if it.OrderID == id {
			out[it.Kind] = true
		}
	}
	return out
}

// noCancelAfterConfirmedPayment is the SQL safety assertion over the WHOLE orders
// schema: no OrderCancelled exists for an order whose payment was ever CONFIRMED.
func (e *env) noCancelAfterConfirmedPayment(t *testing.T) {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM outbox ob JOIN payment_attempts p ON p.order_id::text = ob.msg_key
		WHERE ob.event_type = 'OrderCancelled' AND p.status = 'CONFIRMED'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d OrderCancelled events exist for orders whose payment was CONFIRMED", n)
	}
}

func (e *env) history(t *testing.T, id string) []string {
	t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT "trigger" || ':' || to_status FROM order_history WHERE order_id = $1 ORDER BY id`, id)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var h []string
	for rows.Next() {
		var s string
		_ = rows.Scan(&s)
		h = append(h, s)
	}
	return h
}

func TestDeferredCancelWhilePendingThenConfirmed(t *testing.T) {
	e := setup(t)
	id := e.reservedOrder(t, 125000)
	e.adapter.SetScenario(t, id, "DELAYED_SUCCESS", 1500)
	step(t, e.initiator) // PAYMENT_PENDING, attempt PENDING
	if res := e.customerCancel(t, id); !res.Deferred || res.Order.Status != order.StatusPaymentPending {
		t.Fatalf("cancel while PAYMENT_PENDING: %+v (want deferred)", res)
	}
	if k := e.kinds(t, id); !k["CANCEL_DEFERRED"] {
		t.Fatalf("listed kinds %v, want CANCEL_DEFERRED", k)
	}
	// The adapter confirms and its signed callback reaches the real route.
	until(t, "CONFIRMED by the callback", 10*time.Second, func() bool { return e.state(t, id).Order == "CONFIRMED" })
	s := e.state(t, id)
	if s.Confirmed != 1 || s.Cancelled != 0 {
		t.Fatalf("state %+v: the cancel must NOT be executed after the charge", s)
	}
	var exception *string
	_ = e.pool.QueryRow(context.Background(), `SELECT exception FROM orders WHERE id = $1`, id).Scan(&exception)
	if exception == nil || *exception != "CANCEL_AFTER_CHARGE" {
		t.Fatalf("exception %v, want CANCEL_AFTER_CHARGE", exception)
	}
	if k := e.kinds(t, id); !k["CANCEL_AFTER_CHARGE"] || k["CANCEL_DEFERRED"] {
		t.Fatalf("listed kinds %v, want CANCEL_AFTER_CHARGE only", k)
	}
	want := []string{"OrderCreated:PENDING", "InventoryReserved:STOCK_RESERVED", "PaymentInitiated:PAYMENT_PENDING",
		"CancelRequested:PAYMENT_PENDING", "PaymentConfirmed:CONFIRMED"}
	if h := e.history(t, id); len(h) != len(want) || h[3] != want[3] || h[4] != want[4] {
		t.Fatalf("history %v", h)
	}
	e.noCancelAfterConfirmedPayment(t)
}

func TestDeferredCancelWhileUnknownThenReconciledFailed(t *testing.T) {
	e := setup(t)
	id := e.reservedOrder(t, 125000)
	e.adapter.SetScenario(t, id, "TIMEOUT_FAILED", 0) // FAILED at the adapter, answer lost
	step(t, e.initiator)
	if s := e.state(t, id); s.Order != "PAYMENT_UNKNOWN" {
		t.Fatalf("after the timeout: %+v", s)
	}
	if res := e.customerCancel(t, id); !res.Deferred {
		t.Fatalf("cancel while PAYMENT_UNKNOWN: %+v (want deferred)", res)
	}
	if k := e.kinds(t, id); !k["PAYMENT_UNKNOWN"] || !k["CANCEL_DEFERRED"] {
		t.Fatalf("listed kinds %v, want PAYMENT_UNKNOWN and CANCEL_DEFERRED", k)
	}
	until(t, "reconciled FAILED", 6*time.Second, func() bool { step(t, e.recon); return e.state(t, id).Order == "CANCELLED" })
	s := e.state(t, id)
	var reason string
	_ = e.pool.QueryRow(context.Background(), `SELECT status_reason FROM orders WHERE id = $1`, id).Scan(&reason)
	var eventReason string
	_ = e.pool.QueryRow(context.Background(), `SELECT payload::jsonb->'data'->>'reason' FROM outbox WHERE msg_key = $1 AND event_type = 'OrderCancelled'`, id).Scan(&eventReason)
	if reason != "PAYMENT_FAILED" || s.Cancelled != 1 || eventReason != "PAYMENT_FAILED" || s.Confirmed != 0 {
		t.Fatalf("state %+v reason %s event reason %s", s, reason, eventReason)
	}
	if k := e.kinds(t, id); len(k) != 0 {
		t.Fatalf("a resolved order is still listed: %v", k)
	}
	if p, c := e.adapter.Ledger(t, s.Attempt); p != 1 || c != 0 {
		t.Fatalf("adapter ledger %d payments, %d charges (want 1, 0)", p, c)
	}
	e.noCancelAfterConfirmedPayment(t)
}

func TestDeferredCancelWhileUnknownThenReconciledConfirmed(t *testing.T) {
	e := setup(t)
	id := e.reservedOrder(t, 125093) // TIMEOUT_CHARGED
	step(t, e.initiator)
	if res := e.customerCancel(t, id); !res.Deferred {
		t.Fatalf("cancel while PAYMENT_UNKNOWN: %+v (want deferred)", res)
	}
	until(t, "reconciled CONFIRMED", 6*time.Second, func() bool { step(t, e.recon); return e.state(t, id).Order == "CONFIRMED" })
	s := e.state(t, id)
	if s.Confirmed != 1 || s.Cancelled != 0 {
		t.Fatalf("state %+v: the cancel must NOT be executed after the charge", s)
	}
	if k := e.kinds(t, id); !k["CANCEL_AFTER_CHARGE"] || len(k) != 1 {
		t.Fatalf("listed kinds %v, want CANCEL_AFTER_CHARGE only", k)
	}
	if p, c := e.adapter.Ledger(t, s.Attempt); p != 1 || c != 1 {
		t.Fatalf("adapter ledger %d payments, %d charges", p, c)
	}
	e.noCancelAfterConfirmedPayment(t)
}

// The two alert kinds: an adapter 4xx (listed while the payment is open) and a
// callback that contradicts a final outcome.
func TestExceptionsListAdapterRejectedAndCallbackContradiction(t *testing.T) {
	e := setup(t)
	ctx := context.Background()

	rejectedID := e.reservedOrder(t, 125000)
	badToken := payment.New(e.st,
		paymentclient.New(paymentclient.Config{BaseURL: e.adapter.URL, ServiceToken: "wrong-token-wrong-token", Timeout: 3 * time.Second}),
		payment.Config{CallbackURL: "http://127.0.0.1:9/cb", Concurrency: 1, Scope: e.customer,
			Timing: store.PaymentTiming{ResumeAfter: time.Hour, PendingCheckAfter: time.Hour, UnknownCheckAfter: time.Hour}}, quiet)
	step(t, badToken)
	if k := e.kinds(t, rejectedID); !k["ADAPTER_REJECTED"] || !k["PAYMENT_UNKNOWN"] {
		t.Fatalf("adapter 4xx: kinds %v, want ADAPTER_REJECTED and PAYMENT_UNKNOWN", k)
	}

	confirmedID := e.reservedOrder(t, 125000)
	step(t, e.initiator)
	a, err := e.st.PaymentAttemptOf(ctx, confirmedID)
	if err != nil || a.Status != store.AttemptConfirmed {
		t.Fatalf("attempt %+v %v", a, err)
	}
	if k := e.kinds(t, confirmedID); len(k) != 0 {
		t.Fatalf("a normally confirmed order is listed: %v", k)
	}
	res, err := e.st.ApplyCallback(ctx, store.Callback{ProviderEventID: uuid.NewString(), AttemptID: a.AttemptID, OrderID: confirmedID, Status: "FAILED"})
	if err != nil || res.Kind != string(store.SettleContradiction) {
		t.Fatalf("contradicting callback: %+v %v", res, err)
	}
	if k := e.kinds(t, confirmedID); !k["CALLBACK_CONTRADICTION"] {
		t.Fatalf("contradiction: kinds %v", k)
	}
	if s := e.state(t, confirmedID); s.Order != "CONFIRMED" || s.Cancelled != 0 {
		t.Fatalf("a contradiction flipped the order: %+v", s)
	}
}
