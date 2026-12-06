package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/events"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// errKeyTaken aborts the CreateOrder transaction when the idempotency key is
// already claimed. It never leaves this file.
var errKeyTaken = errors.New("idempotency key already claimed")

// querier is what both a pool and a transaction offer.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// CreateOrder writes the idempotency claim, the order, its items and its
// first history entry in ONE transaction.
//
// Race safety: the first statement is INSERT ... ON CONFLICT DO NOTHING on
// UNIQUE(customer_id, idem_key). If another transaction holds the same key
// uncommitted, Postgres makes this INSERT wait for it. When it commits we see
// the conflict (0 rows) and roll back having written nothing; when it rolls
// back our INSERT succeeds. There is no SELECT-then-INSERT window, so N
// concurrent identical requests create exactly one order.
func (s *Store) CreateOrder(ctx context.Context, n NewOrder) (CreateResult, error) {
	rec := OrderRecord{
		ID:         n.ID,
		CustomerID: n.CustomerID,
		Status:     order.StatusPending,
		Items:      n.Items,
		TotalMinor: n.TotalMinor,
		Currency:   n.Currency,
	}

	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// 1. Claim the key. order_id points at a row that does not exist yet;
		// the FK is DEFERRABLE INITIALLY DEFERRED and is checked at COMMIT.
		tag, err := tx.Exec(ctx, `
			INSERT INTO idempotency (customer_id, idem_key, request_hash, order_id)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (customer_id, idem_key) DO NOTHING`,
			n.CustomerID, n.IdempotencyKey, n.RequestHash[:], n.ID)
		if err != nil {
			return fmt.Errorf("claim idempotency key: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return errKeyTaken
		}

		// 2. The order. created_at comes from the database clock and is
		// returned so the first response and every replay carry the same value.
		err = tx.QueryRow(ctx, `
			INSERT INTO orders (id, customer_id, status, total_minor, currency)
			VALUES ($1, $2, $3, $4, $5)
			RETURNING created_at`,
			n.ID, n.CustomerID, order.StatusPending, n.TotalMinor, n.Currency,
		).Scan(&rec.CreatedAt)
		if err != nil {
			return fmt.Errorf("insert order: %w", err)
		}
		rec.UpdatedAt = rec.CreatedAt

		// 3. Items, in one round trip.
		batch := &pgx.Batch{}
		for i, it := range n.Items {
			batch.Queue(`
				INSERT INTO order_items (order_id, line_no, sku, quantity, unit_price_minor)
				VALUES ($1, $2, $3, $4, $5)`,
				n.ID, i+1, it.SKU, it.Quantity, it.UnitPriceMinor)
		}
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("insert order items: %w", err)
		}

		// 4. First history entry.
		if err := insertHistory(ctx, tx, n.ID, order.HistoryEntry{
			To: order.StatusPending, Trigger: order.TriggerOrderCreated,
		}, n.CorrelationID); err != nil {
			return err
		}

		// 5. The OrderCreated event, in THIS transaction: the order and the
		// event that announces it commit together or not at all (rule 2).
		// causationId = the request's correlationId (HTTP-caused event).
		items := make([]events.Item, len(n.Items))
		for i, it := range n.Items {
			items[i] = events.Item{SKU: it.SKU, Quantity: it.Quantity}
		}
		if err := insertOutbox(ctx, tx, events.OrderCreated(events.Meta{
			EventID:       uuid.NewString(),
			OrderID:       n.ID,
			CorrelationID: n.CorrelationID,
			CausationID:   n.CorrelationID,
			OccurredAt:    rec.CreatedAt,
		}, events.OrderCreatedData{
			CustomerID: n.CustomerID,
			Items:      items,
			TotalMinor: n.TotalMinor,
			Currency:   n.Currency,
		})); err != nil {
			return err
		}

		return s.beforeCommit(ctx, tx)
	})

	switch {
	case err == nil:
		return CreateResult{Order: rec}, nil
	case errors.Is(err, errKeyTaken):
		return s.replay(ctx, n)
	default:
		return CreateResult{}, fmt.Errorf("create order %s: %w", n.ID, err)
	}
}

// replay handles a key that is already claimed: same payload returns the
// original order, a different payload is a conflict. It runs after the
// claiming transaction committed, so the row is visible.
func (s *Store) replay(ctx context.Context, n NewOrder) (CreateResult, error) {
	var hash []byte
	var orderID string
	err := s.pool.QueryRow(ctx, `
		SELECT request_hash, order_id FROM idempotency
		WHERE customer_id = $1 AND idem_key = $2`,
		n.CustomerID, n.IdempotencyKey).Scan(&hash, &orderID)
	if err != nil {
		return CreateResult{}, fmt.Errorf("read idempotency record: %w", err)
	}
	if !bytes.Equal(hash, n.RequestHash[:]) {
		return CreateResult{}, ErrIdempotencyConflict
	}
	rec, err := orderAsCreated(ctx, s.pool, orderID)
	if err != nil {
		return CreateResult{}, fmt.Errorf("load original order %s: %w", orderID, err)
	}
	return CreateResult{Order: rec, Replayed: true}, nil
}

// orderAsCreated rebuilds the order exactly as CreateOrder returned it. Only
// immutable data is used: id, customer, items, total, currency and
// created_at never change, and the creation status is the first history
// entry. The current status, flags and updated_at are deliberately ignored:
// a replay returns the ORIGINAL response (rule 10), not the current state.
func orderAsCreated(ctx context.Context, q querier, id string) (OrderRecord, error) {
	rec := OrderRecord{ID: id}
	err := q.QueryRow(ctx, `
		SELECT o.customer_id, o.total_minor, o.currency, o.created_at,
		       (SELECT h.to_status FROM order_history h
		         WHERE h.order_id = o.id ORDER BY h.id LIMIT 1)
		FROM orders o WHERE o.id = $1`, id,
	).Scan(&rec.CustomerID, &rec.TotalMinor, &rec.Currency, &rec.CreatedAt, &rec.Status)
	if err != nil {
		return OrderRecord{}, err
	}
	rec.UpdatedAt = rec.CreatedAt
	if rec.Items, err = loadItems(ctx, q, id); err != nil {
		return OrderRecord{}, err
	}
	return rec, nil
}

// GetOrder returns the current order. If ownerID is non-empty the query is
// scoped to that customer, so another customer's order is ErrNotFound
// (rule 16). An empty ownerID is for support and ops_admin.
func (s *Store) GetOrder(ctx context.Context, id, ownerID string) (OrderRecord, error) {
	if !isUUID(id) || (ownerID != "" && !isUUID(ownerID)) {
		return OrderRecord{}, ErrNotFound
	}
	var rec OrderRecord
	var reason, exception *string
	err := s.pool.QueryRow(ctx, `
		SELECT id, customer_id, status, status_reason, cancel_requested, exception,
		       total_minor, currency, created_at, updated_at
		FROM orders
		WHERE id = $1 AND ($2::uuid IS NULL OR customer_id = $2::uuid)`,
		id, nullable(ownerID),
	).Scan(&rec.ID, &rec.CustomerID, &rec.Status, &reason, &rec.CancelRequested, &exception,
		&rec.TotalMinor, &rec.Currency, &rec.CreatedAt, &rec.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return OrderRecord{}, ErrNotFound
	}
	if err != nil {
		return OrderRecord{}, fmt.Errorf("get order %s: %w", id, err)
	}
	rec.StatusReason = order.StatusReason(deref(reason))
	rec.Exception = order.Exception(deref(exception))
	if rec.Items, err = loadItems(ctx, s.pool, id); err != nil {
		return OrderRecord{}, fmt.Errorf("get order %s items: %w", id, err)
	}
	return rec, nil
}

// GetHistory returns the order's history, oldest first, with the same owner
// scoping as GetOrder.
func (s *Store) GetHistory(ctx context.Context, id, ownerID string) ([]HistoryRow, error) {
	if !isUUID(id) || (ownerID != "" && !isUUID(ownerID)) {
		return nil, ErrNotFound
	}
	var exists bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM orders
		               WHERE id = $1 AND ($2::uuid IS NULL OR customer_id = $2::uuid))`,
		id, nullable(ownerID)).Scan(&exists)
	if err != nil {
		return nil, fmt.Errorf("check order %s: %w", id, err)
	}
	if !exists {
		return nil, ErrNotFound
	}
	rows, err := s.pool.Query(ctx, `
		SELECT at, from_status, to_status, "trigger", reason, correlation_id
		FROM order_history WHERE order_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, fmt.Errorf("get order %s history: %w", id, err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (HistoryRow, error) {
		var h HistoryRow
		var from, reason *string
		err := r.Scan(&h.At, &from, &h.To, &h.Trigger, &reason, &h.CorrelationID)
		h.From = order.Status(deref(from))
		h.Reason = order.StatusReason(deref(reason))
		return h, err
	})
}

// Cause identifies the flow and the direct cause of a transition; it ends up
// in history and in the envelope of any event the transition publishes
// (contracts/events.md, "correlationId vs causationId").
type Cause struct {
	CorrelationID string
	CausationID   string
}

// ApplyTransition persists an applied order.Transition outcome in ONE
// transaction: a guarded compare-and-set on the order, its history entry,
// and one outbox row per effect (rule 2).
//
// The WHERE clause checks the status AND cancel_requested the outcome was
// computed from. Checking status alone is not enough: a deferred cancel
// changes only cancel_requested, so a concurrent PaymentConfirmed computed
// on the old flag would still match and silently drop CANCEL_AFTER_CHARGE.
// Zero rows means someone else moved the order: ErrConcurrentUpdate, and the
// caller must re-read and decide again (rule 5).
//
// The UPDATE comes first on purpose: it locks the order row, so outbox rows
// for one order get seq values in commit order (see 00002_create_outbox.sql).
func (s *Store) ApplyTransition(ctx context.Context, before order.Order, out order.Outcome, cause Cause) error {
	if !out.Applied {
		return nil // stale or duplicate: nothing to write
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := applyInTx(ctx, tx, before, out, cause); err != nil {
			return err
		}
		return s.beforeCommit(ctx, tx)
	})
	if err != nil {
		return fmt.Errorf("apply %s to order %s: %w", out.History.Trigger, before.ID, err)
	}
	return nil
}

// applyInTx is the body of ApplyTransition inside an existing transaction:
// the guarded compare-and-set, the history row and one outbox row per effect.
// ProcessEvent (the Kafka consumer path) uses it after its inbox insert, so
// inbox, state change, history and outbox commit together.
func applyInTx(ctx context.Context, tx pgx.Tx, before order.Order, out order.Outcome, cause Cause) error {
	after := out.Order
	var txStartedAt time.Time // now() = transaction start time, not commit time
	err := tx.QueryRow(ctx, `
		UPDATE orders
		SET status = $3, status_reason = $4, cancel_requested = $5,
		    exception = $6, updated_at = now()
		WHERE id = $1 AND status = $2 AND cancel_requested = $7
		RETURNING updated_at`,
		before.ID, before.Status, after.Status, nullable(string(after.StatusReason)),
		after.CancelRequested, nullable(string(after.Exception)), before.CancelRequested,
	).Scan(&txStartedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrConcurrentUpdate
	}
	if err != nil {
		return fmt.Errorf("update order: %w", err)
	}
	if err := insertHistory(ctx, tx, before.ID, out.History, cause.CorrelationID); err != nil {
		return err
	}
	for _, eff := range out.Effects {
		meta := events.Meta{
			EventID:       uuid.NewString(),
			OrderID:       before.ID,
			CorrelationID: cause.CorrelationID,
			CausationID:   cause.CausationID,
			OccurredAt:    txStartedAt,
		}
		var env events.Envelope
		switch e := eff.(type) {
		case order.PublishOrderConfirmed:
			env = events.OrderConfirmed(meta)
		case order.PublishOrderCancelled:
			env = events.OrderCancelled(meta, string(e.Reason))
		default:
			return fmt.Errorf("unknown effect %T", eff)
		}
		if err := insertOutbox(ctx, tx, env); err != nil {
			return err
		}
	}
	return nil
}

func insertHistory(ctx context.Context, tx pgx.Tx, orderID string, h order.HistoryEntry, correlationID string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO order_history (order_id, from_status, to_status, "trigger", reason, correlation_id)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		orderID, nullable(string(h.From)), h.To, h.Trigger, nullable(string(h.Reason)), correlationID)
	if err != nil {
		return fmt.Errorf("insert order history: %w", err)
	}
	metrics.Transitions.WithLabelValues(string(h.To)).Inc()
	return nil
}

func loadItems(ctx context.Context, q querier, orderID string) ([]Item, error) {
	rows, err := q.Query(ctx, `
		SELECT sku, quantity, unit_price_minor FROM order_items
		WHERE order_id = $1 ORDER BY line_no`, orderID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Item])
}

// nullable maps "" to SQL NULL.
func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// isUUID rejects malformed ids before they reach SQL, where they would be a
// 22P02 error instead of a clean "not found".
func isUUID(s string) bool {
	_, err := uuid.Parse(s)
	return err == nil && len(s) == 36
}
