package store_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

func newOrder(customerID, key string, hashByte byte) store.NewOrder {
	var h [32]byte
	h[0] = hashByte
	return store.NewOrder{
		ID:             uuid.NewString(),
		CustomerID:     customerID,
		IdempotencyKey: key,
		RequestHash:    h,
		CorrelationID:  uuid.NewString(),
		Items: []store.Item{
			{SKU: "SKU-KEYBOARD-01", Quantity: 2, UnitPriceMinor: 125000},
			{SKU: "SKU-MOUSE-02", Quantity: 1, UnitPriceMinor: 45000},
		},
		TotalMinor: 295000,
		Currency:   "EGP",
	}
}

// count runs SELECT count(*) with one $1 parameter.
func count(t *testing.T, p *pgxpool.Pool, sql string, arg any) int {
	t.Helper()
	var n int
	if err := p.QueryRow(context.Background(), sql, arg).Scan(&n); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return n
}

func TestCreateOrderWritesOrderItemsHistoryAndKey(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	ctx := context.Background()
	cust := storetest.NewCustomer(t, pool)

	n := newOrder(cust, "k1", 1)
	res, err := s.CreateOrder(ctx, n)
	if err != nil {
		t.Fatal(err)
	}
	if res.Replayed || res.Order.ID != n.ID || res.Order.Status != order.StatusPending || res.Order.CreatedAt.IsZero() {
		t.Fatalf("unexpected result %+v", res)
	}
	if got := count(t, pool, `SELECT count(*) FROM orders WHERE id = $1`, n.ID); got != 1 {
		t.Errorf("orders rows = %d", got)
	}
	if got := count(t, pool, `SELECT count(*) FROM order_items WHERE order_id = $1`, n.ID); got != 2 {
		t.Errorf("order_items rows = %d", got)
	}
	if got := count(t, pool, `SELECT count(*) FROM order_history WHERE order_id = $1 AND "trigger" = 'OrderCreated' AND from_status IS NULL AND to_status = 'PENDING'`, n.ID); got != 1 {
		t.Errorf("creation history rows = %d", got)
	}
	if got := count(t, pool, `SELECT count(*) FROM idempotency WHERE order_id = $1`, n.ID); got != 1 {
		t.Errorf("idempotency rows = %d", got)
	}

	got, err := s.GetOrder(ctx, n.ID, cust)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, res.Order) {
		t.Errorf("GetOrder right after create differs:\n got %+v\nwant %+v", got, res.Order)
	}
}

// TestCreateOrderIsOneTransaction proves atomicity by making a LATER
// statement of the transaction fail. If the writes were not in one
// transaction, the idempotency claim and the order row (written before the
// failure) would survive.
func TestCreateOrderIsOneTransaction(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	ctx := context.Background()

	failures := map[string]func(*store.NewOrder){
		// Bypasses intake validation; the CHECK on order_items.sku rejects it
		// after the idempotency and orders inserts already ran.
		"items insert fails": func(n *store.NewOrder) { n.Items[1].SKU = "bad sku" },
		// The history insert is the last statement; a non-UUID correlation id fails it.
		"history insert fails": func(n *store.NewOrder) { n.CorrelationID = "not-a-uuid" },
	}
	for name, breakIt := range failures {
		t.Run(name, func(t *testing.T) {
			cust := storetest.NewCustomer(t, pool)
			n := newOrder(cust, "atomic", 1)
			breakIt(&n)
			if _, err := s.CreateOrder(ctx, n); err == nil {
				t.Fatal("expected the insert to fail")
			}
			for _, q := range []string{
				`SELECT count(*) FROM idempotency WHERE customer_id = $1`,
				`SELECT count(*) FROM orders WHERE customer_id = $1`,
			} {
				if got := count(t, pool, q, cust); got != 0 {
					t.Errorf("%s = %d after rollback, want 0", q, got)
				}
			}
			for _, q := range []string{
				`SELECT count(*) FROM order_items WHERE order_id = $1`,
				`SELECT count(*) FROM order_history WHERE order_id = $1`,
			} {
				if got := count(t, pool, q, n.ID); got != 0 {
					t.Errorf("%s = %d after rollback, want 0", q, got)
				}
			}
			// The key is free again: a correct retry succeeds.
			good := newOrder(cust, "atomic", 1)
			if res, err := s.CreateOrder(ctx, good); err != nil || res.Replayed {
				t.Fatalf("retry after rollback: %+v, %v", res, err)
			}
		})
	}
}

func TestReplaySameKeySamePayloadReturnsOriginal(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	ctx := context.Background()
	cust := storetest.NewCustomer(t, pool)

	first, err := s.CreateOrder(ctx, newOrder(cust, "replay", 7))
	if err != nil {
		t.Fatal(err)
	}

	// Move the order on, so "current" and "original" differ.
	before := first.Order.Domain()
	out, err := order.Transition(before, order.InventoryReserved{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyTransition(ctx, before, out, uuid.NewString()); err != nil {
		t.Fatal(err)
	}

	again := newOrder(cust, "replay", 7) // new candidate id, same key and hash
	second, err := s.CreateOrder(ctx, again)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Replayed {
		t.Fatal("want Replayed=true")
	}
	if !reflect.DeepEqual(second.Order, first.Order) {
		t.Fatalf("replay must return the ORIGINAL order:\n got %+v\nwant %+v", second.Order, first.Order)
	}
	if got := count(t, pool, `SELECT count(*) FROM orders WHERE customer_id = $1`, cust); got != 1 {
		t.Errorf("orders for customer = %d, want 1", got)
	}
	cur, _ := s.GetOrder(ctx, first.Order.ID, cust)
	if cur.Status != order.StatusStockReserved {
		t.Errorf("current status = %s, want STOCK_RESERVED", cur.Status)
	}
}

func TestSameKeyDifferentPayloadIsConflict(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	ctx := context.Background()
	cust := storetest.NewCustomer(t, pool)

	if _, err := s.CreateOrder(ctx, newOrder(cust, "conflict", 1)); err != nil {
		t.Fatal(err)
	}
	_, err := s.CreateOrder(ctx, newOrder(cust, "conflict", 2))
	if !errors.Is(err, store.ErrIdempotencyConflict) {
		t.Fatalf("err = %v, want ErrIdempotencyConflict", err)
	}
	if got := count(t, pool, `SELECT count(*) FROM orders WHERE customer_id = $1`, cust); got != 1 {
		t.Errorf("orders for customer = %d, want 1", got)
	}
}

func TestSameKeyOtherCustomerIsIndependent(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	ctx := context.Background()
	a, b := storetest.NewCustomer(t, pool), storetest.NewCustomer(t, pool)

	ra, err := s.CreateOrder(ctx, newOrder(a, "shared-key", 1))
	if err != nil {
		t.Fatal(err)
	}
	rb, err := s.CreateOrder(ctx, newOrder(b, "shared-key", 1))
	if err != nil {
		t.Fatal(err)
	}
	if rb.Replayed || ra.Order.ID == rb.Order.ID {
		t.Fatal("keys are scoped per customer: a second customer must get a new order")
	}
}

func TestGetOrderIsOwnerScoped(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	ctx := context.Background()
	owner, other := storetest.NewCustomer(t, pool), storetest.NewCustomer(t, pool)

	res, err := s.CreateOrder(ctx, newOrder(owner, "scoped", 1))
	if err != nil {
		t.Fatal(err)
	}
	id := res.Order.ID
	if _, err := s.GetOrder(ctx, id, other); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("other customer: err = %v, want ErrNotFound", err)
	}
	if _, err := s.GetHistory(ctx, id, other); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("other customer history: err = %v, want ErrNotFound", err)
	}
	if _, err := s.GetOrder(ctx, id, ""); err != nil {
		t.Errorf("unscoped (support/ops): %v", err)
	}
	for _, bad := range []string{"not-a-uuid", uuid.NewString()} {
		if _, err := s.GetOrder(ctx, bad, owner); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("GetOrder(%q): err = %v, want ErrNotFound", bad, err)
		}
	}
}

func TestApplyTransitionCompareAndSet(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	ctx := context.Background()
	cust := storetest.NewCustomer(t, pool)

	res, err := s.CreateOrder(ctx, newOrder(cust, "cas", 1))
	if err != nil {
		t.Fatal(err)
	}
	id := res.Order.ID
	apply := func(before order.Order, ev order.Event) error {
		t.Helper()
		out, err := order.Transition(before, ev)
		if err != nil {
			t.Fatal(err)
		}
		return s.ApplyTransition(ctx, before, out, uuid.NewString())
	}

	pending := res.Order.Domain()
	if err := apply(pending, order.InventoryReserved{}); err != nil {
		t.Fatal(err)
	}
	// A second writer that still believes the order is PENDING loses.
	if err := apply(pending, order.InventoryRejected{Reason: order.ReasonOutOfStock}); !errors.Is(err, store.ErrConcurrentUpdate) {
		t.Fatalf("stale write: err = %v, want ErrConcurrentUpdate", err)
	}

	reserved := mustGet(t, s, id, cust).Domain()
	if err := apply(reserved, order.PaymentInitiated{}); err != nil {
		t.Fatal(err)
	}

	// Deferred cancel vs payment confirmation, both computed from the same
	// PAYMENT_PENDING snapshot. The cancel only flips cancel_requested; the
	// guard on that column makes the confirm lose instead of overwriting the
	// flag (which would drop CANCEL_AFTER_CHARGE).
	snap := mustGet(t, s, id, cust).Domain()
	if err := apply(snap, order.CancelRequested{Reason: order.ReasonCustomer}); err != nil {
		t.Fatal(err)
	}
	confirmOut, _ := order.Transition(snap, order.PaymentConfirmed{})
	confirmOut.Effects = nil // the effect guard is tested separately; here we test the CAS
	if err := s.ApplyTransition(ctx, snap, confirmOut, uuid.NewString()); !errors.Is(err, store.ErrConcurrentUpdate) {
		t.Fatalf("confirm on stale flag: err = %v, want ErrConcurrentUpdate", err)
	}
	cur := mustGet(t, s, id, cust)
	if cur.Status != order.StatusPaymentPending || !cur.CancelRequested {
		t.Fatalf("after deferred cancel: %+v", cur)
	}

	hist, err := s.GetHistory(ctx, id, cust)
	if err != nil {
		t.Fatal(err)
	}
	var triggers []order.EventKind
	for _, h := range hist {
		triggers = append(triggers, h.Trigger)
	}
	want := []order.EventKind{order.TriggerOrderCreated, order.KindInventoryReserved, order.KindPaymentInitiated, order.KindCancelRequested}
	if !reflect.DeepEqual(triggers, want) {
		t.Fatalf("history triggers = %v, want %v", triggers, want)
	}
	last := hist[len(hist)-1]
	if last.From != order.StatusPaymentPending || last.To != order.StatusPaymentPending || last.Reason != order.ReasonCustomer {
		t.Errorf("deferred cancel history entry = %+v", last)
	}
}

func TestApplyTransitionRefusesEffectsUntilOutbox(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	ctx := context.Background()
	cust := storetest.NewCustomer(t, pool)

	res, err := s.CreateOrder(ctx, newOrder(cust, "effects", 1))
	if err != nil {
		t.Fatal(err)
	}
	before := res.Order.Domain()
	out, _ := order.Transition(before, order.CancelRequested{Reason: order.ReasonCustomer})
	if err := s.ApplyTransition(ctx, before, out, uuid.NewString()); !errors.Is(err, store.ErrEffectsNotSupported) {
		t.Fatalf("err = %v, want ErrEffectsNotSupported", err)
	}
	if cur := mustGet(t, s, before.ID, cust); cur.Status != order.StatusPending {
		t.Fatalf("nothing may be written without the outbox, status = %s", cur.Status)
	}
}

func TestApplyTransitionNotAppliedWritesNothing(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	ctx := context.Background()
	cust := storetest.NewCustomer(t, pool)

	res, err := s.CreateOrder(ctx, newOrder(cust, "noop", 1))
	if err != nil {
		t.Fatal(err)
	}
	before := res.Order.Domain()
	out, _ := order.Transition(before, order.PaymentConfirmed{}) // stale in PENDING
	if err := s.ApplyTransition(ctx, before, out, uuid.NewString()); err != nil {
		t.Fatal(err)
	}
	if got := count(t, pool, `SELECT count(*) FROM order_history WHERE order_id = $1`, before.ID); got != 1 {
		t.Errorf("history rows = %d, want 1 (creation only)", got)
	}
}

func mustGet(t *testing.T, s *store.Store, id, owner string) store.OrderRecord {
	t.Helper()
	r, err := s.GetOrder(context.Background(), id, owner)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
