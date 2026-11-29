package store_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/events"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/events/contracttest"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

type outboxRow struct {
	Seq       int64
	EventID   string
	Topic     string
	Key       string
	Type      string
	Payload   string
	Published bool
}

func outboxFor(t *testing.T, p *pgxpool.Pool, orderID string) []outboxRow {
	t.Helper()
	rows, err := p.Query(context.Background(), `
		SELECT seq, event_id::text, topic, msg_key, event_type, payload::text, published_at IS NOT NULL
		FROM outbox WHERE msg_key = $1 ORDER BY seq`, orderID)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[outboxRow])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func decodeEnvelope(t *testing.T, payload string, data any) events.Envelope {
	t.Helper()
	var raw struct {
		events.Envelope
		Data json.RawMessage `json:"data"`
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(payload)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&raw); err != nil {
		t.Fatalf("envelope %s: %v", payload, err)
	}
	if data != nil {
		d := json.NewDecoder(bytes.NewReader(raw.Data))
		d.DisallowUnknownFields()
		if err := d.Decode(data); err != nil {
			t.Fatalf("data %s: %v", raw.Data, err)
		}
	}
	return raw.Envelope
}

func TestCreateOrderWritesOrderCreatedToOutbox(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	cust := storetest.NewCustomer(t, pool)
	n := newOrder(cust, "outbox", 1)

	res, err := s.CreateOrder(context.Background(), n)
	if err != nil {
		t.Fatal(err)
	}
	rows := outboxFor(t, pool, n.ID)
	if len(rows) != 1 {
		t.Fatalf("outbox rows = %d, want 1", len(rows))
	}
	r := rows[0]
	if r.Topic != events.TopicOrders || r.Key != n.ID || r.Type != events.TypeOrderCreated || r.Published {
		t.Fatalf("row %+v", r)
	}
	var data events.OrderCreatedData
	env := decodeEnvelope(t, r.Payload, &data)
	if env.EventID != r.EventID || env.Type != "OrderCreated" || env.Version != 1 || env.OrderID != n.ID ||
		env.CorrelationID != n.CorrelationID || env.CausationID != n.CorrelationID || env.Producer != "order-orchestrator" ||
		env.OccurredAt != events.Timestamp(res.Order.CreatedAt) {
		t.Fatalf("envelope %+v", env)
	}
	if data.CustomerID != cust || data.TotalMinor != 295000 || data.Currency != "EGP" || len(data.Items) != 2 ||
		data.Items[0] != (events.Item{SKU: "SKU-KEYBOARD-01", Quantity: 2}) {
		t.Fatalf("data %+v", data)
	}
	contracttest.Validate(t, []byte(r.Payload))

	// A replay must not write a second event.
	if _, err := s.CreateOrder(context.Background(), newOrder(cust, "outbox", 1)); err != nil {
		t.Fatal(err)
	}
	if got := len(outboxFor(t, pool, n.ID)); got != 1 {
		t.Fatalf("outbox rows after replay = %d, want 1", got)
	}
}

// TestOrderAndOutboxCommitTogether: the failure is injected AFTER the outbox
// insert, as the very last statement before COMMIT. Every write of the
// transaction (key, order, items, history, outbox) has run, and all of them
// must disappear together.
func TestOrderAndOutboxCommitTogether(t *testing.T) {
	pool := storetest.Pool(t)
	s := store.New(pool)
	cust := storetest.NewCustomer(t, pool)
	n := newOrder(cust, "rollback", 1)

	injected := errors.New("injected failure before commit")
	var sawOutboxRow bool
	store.SetBeforeCommitHook(s, func(ctx context.Context, tx pgx.Tx) error {
		// Inside the transaction the outbox row is already there...
		var c int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE msg_key = $1`, n.ID).Scan(&c); err != nil {
			return err
		}
		sawOutboxRow = c == 1
		return injected
	})
	if _, err := s.CreateOrder(context.Background(), n); !errors.Is(err, injected) {
		t.Fatalf("err = %v, want the injected failure", err)
	}
	if !sawOutboxRow {
		t.Fatal("the outbox row must exist inside the transaction before the failure")
	}
	// ...and after the rollback neither the order nor its event exists.
	for q, arg := range map[string]any{
		`SELECT count(*) FROM orders WHERE id = $1`:              n.ID,
		`SELECT count(*) FROM outbox WHERE msg_key = $1`:         n.ID,
		`SELECT count(*) FROM idempotency WHERE order_id = $1`:   n.ID,
		`SELECT count(*) FROM order_history WHERE order_id = $1`: n.ID,
	} {
		if got := count(t, pool, q, arg); got != 0 {
			t.Errorf("%s = %d after rollback, want 0", q, got)
		}
	}

	// The other direction: when the order commits, so does its event.
	store.SetBeforeCommitHook(s, nil)
	if _, err := s.CreateOrder(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	if count(t, pool, `SELECT count(*) FROM orders WHERE id = $1`, n.ID) != 1 || len(outboxFor(t, pool, n.ID)) != 1 {
		t.Fatal("order and outbox row must both exist after commit")
	}
}

func TestApplyTransitionWritesEffectsToOutbox(t *testing.T) {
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
	cause := newCause()

	// Failure after the outbox insert: no state change, no event.
	injected := errors.New("injected")
	store.SetBeforeCommitHook(s, func(context.Context, pgx.Tx) error { return injected })
	if err := s.ApplyTransition(ctx, before, out, cause); !errors.Is(err, injected) {
		t.Fatalf("err = %v", err)
	}
	if cur := mustGet(t, s, before.ID, cust); cur.Status != order.StatusPending || len(outboxFor(t, pool, before.ID)) != 1 {
		t.Fatalf("rollback must leave PENDING and only OrderCreated: %s, %d rows", cur.Status, len(outboxFor(t, pool, before.ID)))
	}

	store.SetBeforeCommitHook(s, nil)
	if err := s.ApplyTransition(ctx, before, out, cause); err != nil {
		t.Fatal(err)
	}
	rows := outboxFor(t, pool, before.ID)
	if len(rows) != 2 || rows[0].Type != "OrderCreated" || rows[1].Type != "OrderCancelled" || rows[1].Seq <= rows[0].Seq {
		t.Fatalf("outbox %+v", rows)
	}
	var data events.OrderCancelledData
	env := decodeEnvelope(t, rows[1].Payload, &data)
	if data.Reason != "CUSTOMER" || env.CorrelationID != cause.CorrelationID || env.CausationID != cause.CausationID || env.OrderID != before.ID {
		t.Fatalf("envelope %+v data %+v", env, data)
	}
	contracttest.Validate(t, []byte(rows[0].Payload), []byte(rows[1].Payload))

	// A transition without effects writes no event.
	res2, _ := s.CreateOrder(ctx, newOrder(cust, "no-effects", 1))
	b2 := res2.Order.Domain()
	out2, _ := order.Transition(b2, order.InventoryReserved{})
	if err := s.ApplyTransition(ctx, b2, out2, newCause()); err != nil {
		t.Fatal(err)
	}
	if got := len(outboxFor(t, pool, b2.ID)); got != 1 {
		t.Fatalf("InventoryReserved must not publish anything, outbox rows = %d", got)
	}
}
