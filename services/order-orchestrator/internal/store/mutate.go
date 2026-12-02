package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
)

// MutateResult is what Mutate did.
type MutateResult struct {
	Before  order.Order
	Outcome order.Outcome
}

// Mutate applies one decision to one order in ONE transaction (rules 2, 5):
//
//  1. SELECT the order FOR UPDATE, owner-scoped when ownerID != "" (another
//     customer's order is ErrNotFound, rule 16). Concurrent writers of this
//     order (the inventory consumer, the expiry worker, another cancel) wait
//     here, so the decision is made on the state that will be updated.
//  2. decide(order): pure (order.Transition). An error (e.g. ErrOrderFinal)
//     rolls back and is returned as is.
//  3. If applied: the guarded compare-and-set, history and outbox (applyInTx).
//
// Used by the HTTP cancel use case.
func (s *Store) Mutate(ctx context.Context, id, ownerID string, decide Decide, cause Cause) (MutateResult, error) {
	if !isUUID(id) || (ownerID != "" && !isUUID(ownerID)) {
		return MutateResult{}, ErrNotFound
	}
	var res MutateResult
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		o, err := lockOrder(ctx, tx, id, ownerID)
		if err != nil {
			return err
		}
		out, err := decide(o)
		if err != nil {
			return err
		}
		res = MutateResult{Before: o, Outcome: out}
		if !out.Applied {
			return nil
		}
		if err := applyInTx(ctx, tx, o, out, cause); err != nil {
			return err
		}
		return s.beforeCommit(ctx, tx)
	})
	if err != nil {
		return MutateResult{}, fmt.Errorf("mutate order %s: %w", id, err)
	}
	return res, nil
}

// ExpireNext expires at most ONE overdue PENDING order, in its own
// transaction, and reports whether it found one (Task 16, rule 14).
//
//	SELECT ... WHERE status = 'PENDING' AND created_at < now() - $1
//	ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED
//
// SKIP LOCKED: several workers (or a worker and a cancel/consumer holding the
// row) never wait for each other and never pick the same order; whoever holds
// the lock decides, and the order is no longer PENDING afterwards. The age is
// judged by the DATABASE clock, so order.Transition stays pure (rule 6).
// Only PENDING is ever selected: STOCK_RESERVED, PAYMENT_PENDING and
// PAYMENT_UNKNOWN never expire (rule 14, and the user's Week 3 decision).
//
// The OrderCancelled(EXPIRED) event keeps the order's ORIGINAL correlationId
// and has causationId = the order's OrderCreated eventId (contracts/events.md,
// timer-caused events).
func (s *Store) ExpireNext(ctx context.Context, after time.Duration, decide Decide) (orderID string, expired bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var o order.Order
		var reason, exception *string
		qerr := tx.QueryRow(ctx, `
			SELECT id, customer_id, status, status_reason, cancel_requested, exception
			FROM orders
			WHERE status = 'PENDING' AND created_at < now() - make_interval(secs => $1)
			ORDER BY created_at
			LIMIT 1
			FOR UPDATE SKIP LOCKED`, after.Seconds()).
			Scan(&o.ID, &o.CustomerID, &o.Status, &reason, &o.CancelRequested, &exception)
		if errors.Is(qerr, pgx.ErrNoRows) {
			return nil
		}
		if qerr != nil {
			return fmt.Errorf("select overdue order: %w", qerr)
		}
		o.StatusReason = order.StatusReason(deref(reason))
		o.Exception = order.Exception(deref(exception))
		orderID = o.ID

		out, derr := decide(o)
		if derr != nil {
			return derr
		}
		if !out.Applied {
			return nil
		}
		cause, cerr := timerCause(ctx, tx, o.ID)
		if cerr != nil {
			return cerr
		}
		if aerr := applyInTx(ctx, tx, o, out, cause); aerr != nil {
			return aerr
		}
		expired = true
		return s.beforeCommit(ctx, tx)
	})
	if err != nil {
		return orderID, false, fmt.Errorf("expire order: %w", err)
	}
	return orderID, expired, nil
}

// timerCause: correlationId = the flow that created the order; causationId =
// the OrderCreated eventId (falls back to the correlationId if that outbox row
// was cleaned up).
func timerCause(ctx context.Context, tx pgx.Tx, orderID string) (Cause, error) {
	var corr, created *string
	err := tx.QueryRow(ctx, `
		SELECT (SELECT correlation_id::text FROM order_history
		         WHERE order_id = $1 AND "trigger" = 'OrderCreated' ORDER BY at LIMIT 1),
		       (SELECT event_id::text FROM outbox
		         WHERE msg_key = $1::text AND event_type = 'OrderCreated' ORDER BY seq LIMIT 1)`, orderID).
		Scan(&corr, &created)
	if err != nil {
		return Cause{}, fmt.Errorf("read timer cause: %w", err)
	}
	c := Cause{CorrelationID: deref(corr), CausationID: deref(created)}
	if !isUUID(c.CorrelationID) {
		c.CorrelationID = uuid.NewString()
	}
	if !isUUID(c.CausationID) {
		c.CausationID = c.CorrelationID
	}
	return c, nil
}

// lockOrder reads the domain view of an order FOR UPDATE.
func lockOrder(ctx context.Context, tx pgx.Tx, id, ownerID string) (order.Order, error) {
	var o order.Order
	var reason, exception *string
	q := `SELECT id, customer_id, status, status_reason, cancel_requested, exception FROM orders WHERE id = $1`
	args := []any{id}
	if ownerID != "" {
		q += ` AND customer_id = $2`
		args = append(args, ownerID)
	}
	err := tx.QueryRow(ctx, q+` FOR UPDATE`, args...).
		Scan(&o.ID, &o.CustomerID, &o.Status, &reason, &o.CancelRequested, &exception)
	if errors.Is(err, pgx.ErrNoRows) {
		return order.Order{}, ErrNotFound
	}
	if err != nil {
		return order.Order{}, fmt.Errorf("lock order: %w", err)
	}
	o.StatusReason = order.StatusReason(deref(reason))
	o.Exception = order.Exception(deref(exception))
	return o, nil
}
