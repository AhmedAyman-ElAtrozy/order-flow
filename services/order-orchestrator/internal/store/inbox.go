package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
)

// EventResult says what ProcessEvent did with one consumed event. Every value
// means the database transaction committed, so the caller may now commit the
// Kafka offset (rule 4).
type EventResult string

const (
	// EventApplied: the transition was applied (state, history, outbox).
	EventApplied EventResult = "APPLIED"
	// EventIgnored: a stale or late event (Transition returned Applied=false).
	// Only the inbox row was written.
	EventIgnored EventResult = "IGNORED"
	// EventDuplicate: this eventId was already processed. Nothing was written.
	EventDuplicate EventResult = "DUPLICATE"
	// EventUnknownOrder: no such order. The inbox row is written, so a
	// redelivery is a duplicate and the record is never retried forever.
	EventUnknownOrder EventResult = "UNKNOWN_ORDER"
)

// Decide computes the outcome of an event for the order as it is right now.
// It must be pure (the saga functions call order.Transition).
type Decide func(order.Order) (order.Outcome, error)

// ProcessEvent applies one consumed event in ONE transaction (rules 2, 3, 5):
//
//  1. INSERT the eventId into processed_events FIRST. ON CONFLICT DO NOTHING:
//     zero rows means a duplicate, and the transaction ends having changed
//     nothing.
//  2. SELECT the order FOR UPDATE: from here until COMMIT no other writer
//     (HTTP cancel, expiry worker) can move it, so the decision is made on the
//     current state.
//  3. decide(order): the pure Transition. Applied=false (stale, late,
//     duplicate result) writes nothing more.
//  4. The guarded compare-and-set (status AND cancel_requested), the history
//     row and any outbox rows (applyInTx).
//  5. COMMIT. Only after this returns may the caller commit the offset.
//
// Any error rolls everything back, including the inbox row, so the event is
// processed again on the next delivery.
func (s *Store) ProcessEvent(ctx context.Context, eventID, orderID string, decide Decide, cause Cause) (EventResult, order.Outcome, error) {
	var result EventResult
	var outcome order.Outcome
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT (event_id) DO NOTHING`, eventID)
		if err != nil {
			return fmt.Errorf("insert inbox row: %w", err)
		}
		if tag.RowsAffected() == 0 {
			result = EventDuplicate
			return nil
		}

		var o order.Order
		var reason, exception *string
		err = tx.QueryRow(ctx, `
			SELECT id, customer_id, status, status_reason, cancel_requested, exception
			FROM orders WHERE id = $1 FOR UPDATE`, orderID).
			Scan(&o.ID, &o.CustomerID, &o.Status, &reason, &o.CancelRequested, &exception)
		if errors.Is(err, pgx.ErrNoRows) {
			result = EventUnknownOrder
			return s.beforeCommit(ctx, tx)
		}
		if err != nil {
			return fmt.Errorf("read order: %w", err)
		}
		o.StatusReason = order.StatusReason(deref(reason))
		o.Exception = order.Exception(deref(exception))

		outcome, err = decide(o)
		if err != nil {
			return fmt.Errorf("decide: %w", err)
		}
		if !outcome.Applied {
			result = EventIgnored
			return s.beforeCommit(ctx, tx)
		}
		if err := applyInTx(ctx, tx, o, outcome, cause); err != nil {
			return err
		}
		result = EventApplied
		return s.beforeCommit(ctx, tx)
	})
	if err != nil {
		return "", order.Outcome{}, fmt.Errorf("process event %s for order %s: %w", eventID, orderID, err)
	}
	return result, outcome, nil
}

// IsProcessed reports whether an eventId is in the inbox (tests, invariants).
func (s *Store) IsProcessed(ctx context.Context, eventID string) (bool, error) {
	var ok bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)`, eventID).Scan(&ok)
	return ok, err
}
