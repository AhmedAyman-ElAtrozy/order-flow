package expiry_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/expiry"
)

func newOrder(t *testing.T, p *pgxpool.Pool, st *store.Store, customer string) (id, corr string) {
	t.Helper()
	var h [32]byte
	copy(h[:], uuid.NewString())
	corr = uuid.NewString()
	res, err := st.CreateOrder(context.Background(), store.NewOrder{
		ID: uuid.NewString(), CustomerID: customer, IdempotencyKey: "k-" + uuid.NewString()[:8], RequestHash: h,
		CorrelationID: corr, Items: []store.Item{{SKU: "SKU-A1", Quantity: 1, UnitPriceMinor: 100}}, TotalMinor: 100, Currency: "EGP",
	})
	if err != nil {
		t.Fatal(err)
	}
	return res.Order.ID, corr
}

// age moves created_at into the past (the expiry clock is the database's).
func age(t *testing.T, p *pgxpool.Pool, id string, by time.Duration) {
	t.Helper()
	if _, err := p.Exec(context.Background(), `UPDATE orders SET created_at = now() - make_interval(secs => $2) WHERE id = $1`, id, by.Seconds()); err != nil {
		t.Fatal(err)
	}
}

func setStatus(t *testing.T, p *pgxpool.Pool, id string, s order.Status) {
	t.Helper()
	if _, err := p.Exec(context.Background(), `UPDATE orders SET status = $2 WHERE id = $1`, id, s); err != nil {
		t.Fatal(err)
	}
}

func state(t *testing.T, p *pgxpool.Pool, id string) (status, reason string, cancels, expiryRows int) {
	t.Helper()
	var r *string
	ctx := context.Background()
	if err := p.QueryRow(ctx, `SELECT status, status_reason FROM orders WHERE id = $1`, id).Scan(&status, &r); err != nil {
		t.Fatal(err)
	}
	if r != nil {
		reason = *r
	}
	_ = p.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE msg_key = $1 AND event_type = 'OrderCancelled'`, id).Scan(&cancels)
	_ = p.QueryRow(ctx, `SELECT count(*) FROM order_history WHERE order_id = $1 AND "trigger" = 'ExpiryElapsed'`, id).Scan(&expiryRows)
	return
}

func worker(st *store.Store) *expiry.Worker {
	return expiry.New(st, expiry.Config{After: time.Minute, Interval: time.Second, Batch: 1000},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestExpiresOnlyOverduePendingOrders(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	customer := storetest.NewCustomer(t, p)

	old, oldCorr := newOrder(t, p, st, customer)
	age(t, p, old, 2*time.Hour)
	young, _ := newOrder(t, p, st, customer)
	untouched := map[string]order.Status{}
	for _, s := range []order.Status{order.StatusPaymentPending, order.StatusPaymentUnknown, order.StatusStockReserved} {
		id, _ := newOrder(t, p, st, customer)
		setStatus(t, p, id, s)
		age(t, p, id, 2*time.Hour)
		untouched[id] = s
	}

	if _, err := worker(st).Tick(context.Background()); err != nil {
		t.Fatal(err)
	}

	if s, r, n, h := state(t, p, old); s != "CANCELLED" || r != "EXPIRED" || n != 1 || h != 1 {
		t.Errorf("old PENDING: status=%s reason=%s OrderCancelled=%d ExpiryElapsed rows=%d", s, r, n, h)
	}
	if s, _, n, _ := state(t, p, young); s != "PENDING" || n != 0 {
		t.Errorf("young PENDING was touched: %s, events %d", s, n)
	}
	for id, want := range untouched {
		if s, _, n, _ := state(t, p, id); s != string(want) || n != 0 {
			t.Errorf("%s older than the threshold was touched: now %s, events %d", want, s, n)
		}
	}

	// The event: reason EXPIRED, the ORIGINAL correlationId, causationId = OrderCreated's eventId.
	var payload, createdEventID string
	ctx := context.Background()
	_ = p.QueryRow(ctx, `SELECT payload::text FROM outbox WHERE msg_key = $1 AND event_type = 'OrderCancelled'`, old).Scan(&payload)
	_ = p.QueryRow(ctx, `SELECT event_id::text FROM outbox WHERE msg_key = $1 AND event_type = 'OrderCreated'`, old).Scan(&createdEventID)
	var env struct {
		CorrelationID string `json:"correlationId"`
		CausationID   string `json:"causationId"`
		Data          struct {
			Reason string `json:"reason"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(payload), &env); err != nil {
		t.Fatal(err)
	}
	if env.Data.Reason != "EXPIRED" || env.CorrelationID != oldCorr || env.CausationID != createdEventID {
		t.Errorf("OrderCancelled envelope = %+v (want correlation %s, causation %s)", env, oldCorr, createdEventID)
	}
}

func TestTwoWorkersAtOnceExpireEachOrderExactlyOnce(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	customer := storetest.NewCustomer(t, p)
	var ids []string
	for i := 0; i < 20; i++ {
		id, _ := newOrder(t, p, st, customer)
		age(t, p, id, 3*time.Hour)
		ids = append(ids, id)
	}

	for round := 0; round < 3; round++ {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for w := 0; w < 2; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if _, err := worker(st).Tick(context.Background()); err != nil {
					t.Error(err)
				}
			}()
		}
		close(start)
		wg.Wait()
	}

	for _, id := range ids {
		if s, r, n, h := state(t, p, id); s != "CANCELLED" || r != "EXPIRED" || n != 1 || h != 1 {
			t.Errorf("%s: status=%s reason=%s OrderCancelled=%d ExpiryElapsed rows=%d (want exactly one)", id, s, r, n, h)
		}
	}
}

// Rule 14 (Task 22): PAYMENT_UNKNOWN and PAYMENT_PENDING orders never expire, however
// old, with the expiry worker actually RUNNING (several ticks) next to them. Both
// carry a real payment attempt, as the initiator leaves them.
func TestPaymentOrdersNeverExpireWithTheWorkerRunning(t *testing.T) {
	p := storetest.Pool(t)
	st := store.New(p)
	customer := storetest.NewCustomer(t, p)
	ctx := context.Background()
	ids := map[string]order.Status{}
	for _, s := range []order.Status{order.StatusPaymentUnknown, order.StatusPaymentPending} {
		id, _ := newOrder(t, p, st, customer)
		setStatus(t, p, id, s)
		age(t, p, id, 6*time.Hour)
		if _, err := p.Exec(ctx, `INSERT INTO payment_attempts (attempt_id, order_id, status, amount_minor, currency)
			VALUES ($1, $2, $3, 100, 'EGP')`, uuid.NewString(), id, map[order.Status]string{
			order.StatusPaymentUnknown: "UNKNOWN", order.StatusPaymentPending: "PENDING"}[s]); err != nil {
			t.Fatal(err)
		}
		ids[id] = s
	}
	w := expiry.New(st, expiry.Config{After: time.Minute, Interval: 100 * time.Millisecond, Batch: 1000},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	runCtx, stop := context.WithTimeout(ctx, 1500*time.Millisecond) // about 15 ticks
	defer stop()
	_ = w.Run(runCtx)
	for id, want := range ids {
		if s, _, n, h := state(t, p, id); s != string(want) || n != 0 || h != 0 {
			t.Errorf("%s order 6 h old was touched by the expiry worker: now %s, OrderCancelled=%d, ExpiryElapsed=%d", want, s, n, h)
		}
	}
}
