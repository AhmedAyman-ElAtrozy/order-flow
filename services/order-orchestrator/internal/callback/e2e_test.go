package callback_test

// Cross-service: the REAL adapter (node child process) signs and dispatches the
// callback of a DELAYED_SUCCESS payment started by the REAL initiator, to the
// Orchestrator's real callback route. The route is "down" (503) for the first
// tries; the adapter retries with fresh signatures until it is accepted.

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/callback"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/httpapi"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient/adaptertest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/payment"
)

func TestAdapterCallbackReachesTheOrchestratorAfterItWasDown(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	customer := storetest.NewCustomer(t, p)
	logs := &syncBuf{}
	log := slog.New(slog.NewJSONHandler(logs, nil))

	// The real callback route, behind a gate that answers 503 to the first 3 tries.
	api := httptest.NewServer(httpapi.New(httpapi.Deps{
		Callbacks: callback.New(adaptertest.CallbackSecret, st, log, httpapi.CorrelationID, store.IsUnavailable), Log: log,
	}))
	t.Cleanup(api.Close)
	target, _ := url.Parse(api.URL)
	proxy := httputil.NewSingleHostReverseProxy(target)
	var tries atomic.Int32
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tries.Add(1) <= 3 {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(gate.Close)

	a := adaptertest.Start(t)
	client := paymentclient.New(paymentclient.Config{BaseURL: a.URL, ServiceToken: adaptertest.Token, Timeout: 3 * time.Second})
	w := payment.New(st, client, payment.Config{
		CallbackURL: gate.URL + "/internal/payment-callbacks", Concurrency: 1, Scope: customer,
		Timing: store.PaymentTiming{ResumeAfter: time.Minute, PendingCheckAfter: time.Hour, UnknownCheckAfter: time.Hour},
	}, log)

	// An order of 125091 (DELAYED_SUCCESS) in STOCK_RESERVED.
	ctx := context.Background()
	var h [32]byte
	copy(h[:], uuid.NewString())
	res, err := st.CreateOrder(ctx, store.NewOrder{
		ID: uuid.NewString(), CustomerID: customer, IdempotencyKey: "k-" + uuid.NewString()[:12], RequestHash: h, CorrelationID: uuid.NewString(),
		Items: []store.Item{{SKU: "SKU-CB-E2E", Quantity: 1, UnitPriceMinor: 125091}}, TotalMinor: 125091, Currency: "EGP",
	})
	if err != nil {
		t.Fatal(err)
	}
	o := res.Order.Domain()
	out, _ := order.Transition(o, order.InventoryReserved{})
	if err := st.ApplyTransition(ctx, o, out, store.Cause{CorrelationID: uuid.NewString(), CausationID: uuid.NewString()}); err != nil {
		t.Fatal(err)
	}
	if did, err := w.Step(ctx); !did || err != nil {
		t.Fatalf("initiate: did=%t err=%v", did, err)
	}
	attempt, _ := st.GetPaymentAttempt(ctx, o.ID)
	if attempt.Status != store.AttemptPending {
		t.Fatalf("after the POST: attempt %s, want PENDING", attempt.Status)
	}

	// The adapter applies the outcome after ~3 s, then dispatches; tries 1-3 get 503.
	deadline := time.Now().Add(20 * time.Second)
	for {
		rec, _ := st.GetOrder(ctx, o.ID, "")
		if rec.Status == order.StatusConfirmed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("order still %s; gate saw %d tries", rec.Status, tries.Load())
		}
		time.Sleep(200 * time.Millisecond)
	}
	cbs := a.Callbacks(t, attempt.AttemptID)
	if len(cbs) != 1 || cbs[0].Status != "DELIVERED" || cbs[0].Tries != 4 {
		t.Fatalf("adapter callbacks %+v (want one, DELIVERED on try 4)", cbs)
	}
	var inbox, confirmed int
	_ = p.QueryRow(ctx, `SELECT (SELECT count(*) FROM callback_inbox WHERE attempt_id = $1),
		(SELECT count(*) FROM outbox WHERE msg_key = $2 AND event_type = 'OrderConfirmed')`, attempt.AttemptID, o.ID).Scan(&inbox, &confirmed)
	if inbox != 1 || confirmed != 1 {
		t.Fatalf("inbox %d, OrderConfirmed %d", inbox, confirmed)
	}

	// The adapter's test API: duplicate -> 200 with no second effect; forged and stale -> 401.
	ev := cbs[0].ProviderEventID
	if s := a.SendCallback(t, ev, "duplicate"); s != 200 {
		t.Errorf("duplicate: %d", s)
	}
	if s := a.SendCallback(t, ev, "forged"); s != 401 {
		t.Errorf("forged: %d", s)
	}
	if s := a.SendCallback(t, ev, "stale"); s != 401 {
		t.Errorf("stale: %d", s)
	}
	_ = p.QueryRow(ctx, `SELECT (SELECT count(*) FROM callback_inbox WHERE attempt_id = $1),
		(SELECT count(*) FROM outbox WHERE msg_key = $2 AND event_type = 'OrderConfirmed')`, attempt.AttemptID, o.ID).Scan(&inbox, &confirmed)
	if inbox != 1 || confirmed != 1 {
		t.Fatalf("after duplicate/forged/stale: inbox %d, OrderConfirmed %d", inbox, confirmed)
	}
}
