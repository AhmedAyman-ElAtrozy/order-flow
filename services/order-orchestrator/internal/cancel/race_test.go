package cancel_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/cancel"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/saga"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/expiry"
)

const races = 50

func newOrder(t *testing.T, st *store.Store, customer string) string {
	t.Helper()
	var h [32]byte
	copy(h[:], uuid.NewString())
	res, err := st.CreateOrder(context.Background(), store.NewOrder{
		ID: uuid.NewString(), CustomerID: customer, IdempotencyKey: "k-" + uuid.NewString()[:8], RequestHash: h,
		CorrelationID: uuid.NewString(), Items: []store.Item{{SKU: "SKU-A1", Quantity: 1, UnitPriceMinor: 100}}, TotalMinor: 100, Currency: "EGP",
	})
	if err != nil {
		t.Fatal(err)
	}
	return res.Order.ID
}

type final struct {
	status, reason       string
	cancels              int
	toCancelled          int
	historyLen           int
	inventoryReservedRow int
}

func finalState(t *testing.T, p *pgxpool.Pool, id string) final {
	t.Helper()
	ctx := context.Background()
	var f final
	var r *string
	if err := p.QueryRow(ctx, `SELECT status, status_reason FROM orders WHERE id = $1`, id).Scan(&f.status, &r); err != nil {
		t.Fatal(err)
	}
	if r != nil {
		f.reason = *r
	}
	_ = p.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE msg_key = $1 AND event_type = 'OrderCancelled'`, id).Scan(&f.cancels)
	_ = p.QueryRow(ctx, `SELECT count(*) FROM order_history WHERE order_id = $1 AND to_status = 'CANCELLED'`, id).Scan(&f.toCancelled)
	_ = p.QueryRow(ctx, `SELECT count(*) FROM order_history WHERE order_id = $1`, id).Scan(&f.historyLen)
	_ = p.QueryRow(ctx, `SELECT count(*) FROM order_history WHERE order_id = $1 AND "trigger" = 'InventoryReserved'`, id).Scan(&f.inventoryReservedRow)
	return f
}

// jitter spreads the start by 0-2 ms so both interleavings actually happen.
func jitter() { time.Sleep(time.Duration(rand.IntN(2000)) * time.Microsecond) }

// together runs a and b at (almost) the same instant (a barrier) and waits for both.
func together(a, b func()) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(2)
	go func() { defer wg.Done(); <-start; jitter(); a() }()
	go func() { defer wg.Done(); <-start; jitter(); b() }()
	close(start)
	wg.Wait()
}

// A customer cancel racing the InventoryReserved consumer, 50 times. Whatever
// the interleaving, the order ends CANCELLED(CUSTOMER) with exactly ONE
// OrderCancelled and a history that matches it:
//   - cancel first: PENDING -> CANCELLED, the late InventoryReserved is ignored
//   - result first: PENDING -> STOCK_RESERVED -> CANCELLED
func TestCancelRacingTheInventoryResultEndsInOneConsistentState(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	svc := cancel.New(st)
	customer := storetest.NewCustomer(t, p)
	var eventIDs []string
	t.Cleanup(func() {
		for _, e := range eventIDs {
			_, _ = p.Exec(context.Background(), `DELETE FROM processed_events WHERE event_id = $1`, e)
		}
	})

	reservedFirst := 0
	for i := 0; i < races; i++ {
		id := newOrder(t, st, customer)
		ev := uuid.NewString()
		eventIDs = append(eventIDs, ev)
		var cerr, perr error
		together(
			func() {
				_, cerr = svc.Cancel(context.Background(), id, customer, order.ReasonCustomer, store.Cause{CorrelationID: uuid.NewString(), CausationID: uuid.NewString()})
			},
			func() {
				_, _, perr = st.ProcessEvent(context.Background(), ev, id, saga.OnInventoryReserved, store.Cause{CorrelationID: uuid.NewString(), CausationID: ev})
			},
		)
		if cerr != nil || perr != nil {
			t.Fatalf("run %d: cancel err=%v, consumer err=%v", i, cerr, perr)
		}
		f := finalState(t, p, id)
		if f.status != "CANCELLED" || f.reason != "CUSTOMER" || f.cancels != 1 || f.toCancelled != 1 {
			t.Fatalf("run %d: %+v", i, f)
		}
		// History length matches the path taken.
		wantLen := 2 + f.inventoryReservedRow
		if f.historyLen != wantLen || f.inventoryReservedRow > 1 {
			t.Fatalf("run %d: history %d rows with %d InventoryReserved: inconsistent", i, f.historyLen, f.inventoryReservedRow)
		}
		reservedFirst += f.inventoryReservedRow
	}
	t.Logf("%d runs: result-first %d, cancel-first %d", races, reservedFirst, races-reservedFirst)
}

// A customer cancel racing the expiry worker on an overdue PENDING order, 50
// times. Exactly one wins: CANCELLED with reason CUSTOMER (cancel won) or
// EXPIRED (expiry won, and the cancel gets ErrOrderFinal = 409), and exactly
// ONE OrderCancelled either way.
func TestCancelRacingExpiryEndsInOneConsistentState(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	svc := cancel.New(st)
	w := expiry.New(st, expiry.Config{After: time.Minute, Interval: time.Second, Batch: 1000}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	customer := storetest.NewCustomer(t, p)

	won := map[string]int{}
	for i := 0; i < races; i++ {
		id := newOrder(t, st, customer)
		if _, err := p.Exec(context.Background(), `UPDATE orders SET created_at = now() - interval '10 years' WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
		var cerr, werr error
		together(
			func() {
				_, cerr = svc.Cancel(context.Background(), id, customer, order.ReasonCustomer, store.Cause{CorrelationID: uuid.NewString(), CausationID: uuid.NewString()})
			},
			func() { _, werr = w.Tick(context.Background()) },
		)
		if werr != nil {
			t.Fatalf("run %d: expiry err=%v", i, werr)
		}
		f := finalState(t, p, id)
		if f.status == "PENDING" {
			// Impossible: if the worker skipped the row (the cancel held it),
			// the cancel cancelled it. PENDING means neither won: a bug.
			t.Fatalf("run %d: still PENDING", i)
		}
		if f.status != "CANCELLED" || f.cancels != 1 || f.toCancelled != 1 {
			t.Fatalf("run %d: %+v", i, f)
		}
		switch f.reason {
		case "CUSTOMER":
			if cerr != nil {
				t.Fatalf("run %d: cancel won but returned %v", i, cerr)
			}
		case "EXPIRED":
			if !errors.Is(cerr, order.ErrOrderFinal) {
				t.Fatalf("run %d: expiry won, the cancel must be ErrOrderFinal (409), got %v", i, cerr)
			}
		default:
			t.Fatalf("run %d: reason %q", i, f.reason)
		}
		won[f.reason]++
	}
	t.Logf("%d runs: %v", races, won)
}
