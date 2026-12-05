package httpapi

// POST /admin/orders/{id}/reconcile with real JWT verification, the real store, the
// real reconciler and the REAL payment adapter.

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient/adaptertest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/payment"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/reconciler"
)

func TestAdminReconcileFollowsTheContract(t *testing.T) {
	pool := storetest.Pool(t)
	st := store.New(pool)
	customer := storetest.NewCustomer(t, pool)
	a := adaptertest.Start(t)
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	client := paymentclient.New(paymentclient.Config{BaseURL: a.URL, ServiceToken: adaptertest.Token, Timeout: 3 * time.Second})
	k, _ := keys(t)
	h := New(Deps{
		Reader: st, Verifier: NewVerifier(&k.PublicKey, "orderflow-api-identity", "orderflow", 30*time.Second), Log: log,
		Reconciler: reconciler.New(st, client, reconciler.Config{}, log),
	})
	e := &env{t: t, h: h, store: st}
	initiator := payment.New(st, client, payment.Config{CallbackURL: "http://127.0.0.1:9/cb", Concurrency: 1, Scope: customer,
		Timing: store.PaymentTiming{ResumeAfter: time.Hour, PendingCheckAfter: time.Hour, UnknownCheckAfter: time.Hour}}, log)

	newOrder := func(amount int64, reserve bool) string {
		var hash [32]byte
		copy(hash[:], uuid.NewString())
		corr := uuid.NewString()
		res, err := st.CreateOrder(context.Background(), store.NewOrder{ID: uuid.NewString(), CustomerID: customer,
			IdempotencyKey: "k-" + uuid.NewString()[:12], RequestHash: hash, CorrelationID: corr,
			Items: []store.Item{{SKU: "SKU-ADM-1", Quantity: 1, UnitPriceMinor: amount}}, TotalMinor: amount, Currency: "EGP"})
		if err != nil {
			t.Fatal(err)
		}
		o := res.Order.Domain()
		if reserve {
			out, _ := order.Transition(o, order.InventoryReserved{})
			if err := st.ApplyTransition(context.Background(), o, out, store.Cause{CorrelationID: corr, CausationID: uuid.NewString()}); err != nil {
				t.Fatal(err)
			}
		}
		return o.ID
	}
	ops := tokenFor(t, uuid.NewString(), RoleOpsAdmin)
	support := tokenFor(t, uuid.NewString(), RoleSupport)
	owner := tokenFor(t, customer, RoleCustomer)

	unknown := newOrder(125093, true) // TIMEOUT_CHARGED: PAYMENT_UNKNOWN, money moved
	if did, err := initiator.Step(context.Background()); !did || err != nil {
		t.Fatal(did, err)
	}
	pendingOrder := newOrder(125091, true) // DELAYED_SUCCESS: PAYMENT_PENDING
	if _, err := initiator.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	notPaying := newOrder(1000, false) // PENDING: not waiting for a payment

	path := func(id string) string { return "/admin/orders/" + id + "/reconcile" }
	for _, c := range []struct {
		name, token, id string
		status          int
		code            string
	}{
		{"no token", "", unknown, 401, codeUnauthenticated},
		{"customer (even the owner)", owner, unknown, 403, codeForbidden},
		{"support", support, unknown, 403, codeForbidden},
		{"unknown order", ops, uuid.NewString(), 404, codeNotFound},
		{"order not in a payment state", ops, notPaying, 409, codeInvalidState},
	} {
		r := e.do(http.MethodPost, path(c.id), c.token, nil, "")
		if r.status != c.status || r.errBody(t).Error != c.code {
			t.Errorf("%s: %d %s, want %d %s", c.name, r.status, r.body, c.status, c.code)
		}
	}

	var body struct{ OrderID, Status, PaymentStatus string }
	r := e.do(http.MethodPost, path(unknown), ops, nil, "")
	if r.status != 200 || json.Unmarshal([]byte(r.body), &body) != nil ||
		body.OrderID != unknown || body.Status != "CONFIRMED" || body.PaymentStatus != "CONFIRMED" {
		t.Fatalf("ops_admin reconcile of PAYMENT_UNKNOWN: %d %s", r.status, r.body)
	}
	// Now CONFIRMED: reconciling again is 409.
	if r := e.do(http.MethodPost, path(unknown), ops, nil, ""); r.status != 409 {
		t.Errorf("reconcile of a CONFIRMED order: %d", r.status)
	}
	// A PAYMENT_PENDING order whose payment is still PENDING at the adapter.
	r = e.do(http.MethodPost, path(pendingOrder), ops, nil, "")
	if r.status != 200 || json.Unmarshal([]byte(r.body), &body) != nil || body.Status != "PAYMENT_PENDING" || body.PaymentStatus != "PENDING" {
		t.Fatalf("reconcile of a pending payment: %d %s", r.status, r.body)
	}

	// The adapter is down: 503 UPSTREAM_UNAVAILABLE, nothing changes.
	down := New(Deps{Reader: st, Verifier: NewVerifier(&k.PublicKey, "orderflow-api-identity", "orderflow", 30*time.Second), Log: log,
		Reconciler: reconciler.New(st, paymentclient.New(paymentclient.Config{BaseURL: "http://127.0.0.1:9", ServiceToken: adaptertest.Token, Timeout: time.Second}), reconciler.Config{}, log)})
	ed := &env{t: t, h: down, store: st}
	if r := ed.do(http.MethodPost, path(pendingOrder), ops, nil, ""); r.status != 503 || r.errBody(t).Error != codeUpstreamUnavailable {
		t.Errorf("adapter down: %d %s", r.status, r.body)
	}
}
