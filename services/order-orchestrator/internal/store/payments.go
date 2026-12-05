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

// Payment attempt statuses (payment_attempts.status).
const (
	AttemptInitiating = "INITIATING"
	AttemptPending    = "PENDING"
	AttemptConfirmed  = "CONFIRMED"
	AttemptFailed     = "FAILED"
	AttemptUnknown    = "UNKNOWN"
)

// AlertAdapterRejected: the adapter answered 4xx. That is a bug or a
// misconfiguration on our side, never a decline (Task 20), so the attempt is
// UNKNOWN and the order is listed for a human (Task 23).
const AlertAdapterRejected = "ADAPTER_REJECTED"

// PaymentAttempt is one payment_attempts row plus what a caller of the adapter
// needs: the order's ORIGINAL correlationId (the flow POST /orders started).
type PaymentAttempt struct {
	AttemptID     string
	OrderID       string
	Status        string
	AmountMinor   int64
	Currency      string
	Tries         int
	CorrelationID string
	CreatedAt     time.Time
}

// AnswerKind is what the adapter's answer means for the attempt.
type AnswerKind int

const (
	AnswerConfirmed AnswerKind = iota + 1 // 200 CONFIRMED
	AnswerFailed                          // 200 FAILED: a real decline
	AnswerPending                         // 200 PENDING: the outcome comes by callback
	AnswerUnknown                         // timeout, connection error, 5xx, 4xx: NEVER FAILED (rule 11)
)

// PaymentAnswer is the adapter's answer to one call, as the worker classified it.
type PaymentAnswer struct {
	Kind      AnswerKind
	Alert     string // AlertAdapterRejected for a 4xx, else ""
	LastError string // short, no secrets, no bodies
}

// PaymentTiming are the delays the store writes into next_check_at.
type PaymentTiming struct {
	ResumeAfter       time.Duration // INITIATING not finished after this -> resume with the same attemptId
	PendingCheckAfter time.Duration // PENDING: the reconciler looks after this (a callback can be lost)
	UnknownCheckAfter time.Duration // UNKNOWN: first reconciliation after this
}

// ErrNoWork: nothing to do right now.
var ErrNoWork = errors.New("no payment work")

// InitiateNext takes ONE STOCK_RESERVED order that has no payment attempt and,
// in ONE short transaction (rule 11: BEFORE the adapter is called):
//
//  1. SELECT the order FOR UPDATE SKIP LOCKED: several initiators never pick the
//     same order, and an order held by a cancel or the consumer is skipped;
//  2. INSERT payment_attempts (INITIATING, a new attemptId, the order's total);
//     UNIQUE(order_id) makes a second attempt for the order impossible;
//  3. Transition(PaymentInitiated): STOCK_RESERVED -> PAYMENT_PENDING, history,
//     through the guarded compare-and-set (applyInTx).
//
// COMMIT, then the caller makes the HTTP call with NO transaction open. scope
// limits the search to one customer (tests only; "" in production).
func (s *Store) InitiateNext(ctx context.Context, scope string, t PaymentTiming) (PaymentAttempt, error) {
	var a PaymentAttempt
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var o order.Order
		var reason, exception *string
		var total int64
		var currency string
		qerr := tx.QueryRow(ctx, `
			SELECT o.id, o.customer_id, o.status, o.status_reason, o.cancel_requested, o.exception,
			       o.total_minor, o.currency
			FROM orders o
			WHERE o.status = 'STOCK_RESERVED' AND NOT o.cancel_requested
			  AND NOT EXISTS (SELECT 1 FROM payment_attempts p WHERE p.order_id = o.id)
			  AND ($1::uuid IS NULL OR o.customer_id = $1::uuid)
			ORDER BY o.updated_at
			LIMIT 1
			FOR UPDATE OF o SKIP LOCKED`, nullable(scope)).
			Scan(&o.ID, &o.CustomerID, &o.Status, &reason, &o.CancelRequested, &exception, &total, &currency)
		if errors.Is(qerr, pgx.ErrNoRows) {
			return ErrNoWork
		}
		if qerr != nil {
			return fmt.Errorf("select order to pay: %w", qerr)
		}
		o.StatusReason = order.StatusReason(deref(reason))
		o.Exception = order.Exception(deref(exception))

		out, derr := order.Transition(o, order.PaymentInitiated{})
		if derr != nil {
			return derr
		}
		if !out.Applied { // cannot happen for STOCK_RESERVED; never write an attempt without the transition
			return fmt.Errorf("PaymentInitiated not applicable to %s order %s", o.Status, o.ID)
		}
		a = PaymentAttempt{AttemptID: uuid.NewString(), OrderID: o.ID, Status: AttemptInitiating, AmountMinor: total, Currency: currency, Tries: 1}
		tag, ierr := tx.Exec(ctx, `
			INSERT INTO payment_attempts (attempt_id, order_id, status, amount_minor, currency, tries, next_check_at)
			VALUES ($1, $2, 'INITIATING', $3, $4, 1, now() + make_interval(secs => $5))
			ON CONFLICT (order_id) DO NOTHING`,
			a.AttemptID, a.OrderID, a.AmountMinor, a.Currency, t.ResumeAfter.Seconds())
		if ierr != nil {
			return fmt.Errorf("insert payment attempt: %w", ierr)
		}
		if tag.RowsAffected() == 0 {
			return ErrNoWork // another instance initiated it first (UNIQUE(order_id))
		}
		corr, cerr := originalCorrelation(ctx, tx, o.ID)
		if cerr != nil {
			return cerr
		}
		a.CorrelationID = corr
		if err := tx.QueryRow(ctx, `SELECT created_at FROM payment_attempts WHERE attempt_id = $1`, a.AttemptID).Scan(&a.CreatedAt); err != nil {
			return fmt.Errorf("read attempt: %w", err)
		}
		// No event: PaymentInitiated is a history entry and a state change only.
		if err := applyInTx(ctx, tx, o, out, Cause{CorrelationID: corr, CausationID: a.AttemptID}); err != nil {
			return err
		}
		return s.beforeCommit(ctx, tx)
	})
	if err != nil {
		if errors.Is(err, ErrNoWork) {
			return PaymentAttempt{}, ErrNoWork
		}
		return PaymentAttempt{}, fmt.Errorf("initiate payment: %w", err)
	}
	return a, nil
}

// ClaimResume takes ONE attempt stuck in INITIATING whose next_check_at is due:
// the process died after the INITIATING commit (before or during the call, or
// before the answer was stored), or storing the answer failed. It is resumed
// with the SAME attemptId (safe: the adapter is idempotent by attemptId).
//
// The claim bumps tries and next_check_at and commits before the call, so no
// other worker resumes it at the same time. After maxTries calls the attempt
// gives up: UNKNOWN, order PAYMENT_UNKNOWN (PaymentTimedOut), and reconciliation
// takes over. gaveUp reports that case; the returned attempt must not be called.
func (s *Store) ClaimResume(ctx context.Context, scope string, maxTries int, backoff func(tries int) time.Duration, t PaymentTiming) (a PaymentAttempt, gaveUp bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		qerr := tx.QueryRow(ctx, `
			SELECT p.attempt_id, p.order_id, p.status, p.amount_minor, p.currency, p.tries, p.created_at
			FROM payment_attempts p JOIN orders o ON o.id = p.order_id
			WHERE p.status = 'INITIATING' AND p.next_check_at <= now()
			  AND ($1::uuid IS NULL OR o.customer_id = $1::uuid)
			ORDER BY p.next_check_at
			LIMIT 1
			FOR UPDATE OF p SKIP LOCKED`, nullable(scope)).
			Scan(&a.AttemptID, &a.OrderID, &a.Status, &a.AmountMinor, &a.Currency, &a.Tries, &a.CreatedAt)
		if errors.Is(qerr, pgx.ErrNoRows) {
			return ErrNoWork
		}
		if qerr != nil {
			return fmt.Errorf("select attempt to resume: %w", qerr)
		}
		corr, cerr := originalCorrelation(ctx, tx, a.OrderID)
		if cerr != nil {
			return cerr
		}
		a.CorrelationID = corr
		if a.Tries >= maxTries {
			gaveUp = true
			return applyAnswerInTx(ctx, tx, a, PaymentAnswer{Kind: AnswerUnknown, LastError: fmt.Sprintf("no stored answer after %d calls", a.Tries)}, t)
		}
		a.Tries++
		if _, uerr := tx.Exec(ctx, `
			UPDATE payment_attempts SET tries = $2, next_check_at = now() + make_interval(secs => $3), updated_at = now()
			WHERE attempt_id = $1`, a.AttemptID, a.Tries, backoff(a.Tries).Seconds()); uerr != nil {
			return fmt.Errorf("claim attempt: %w", uerr)
		}
		return nil
	})
	if errors.Is(err, ErrNoWork) {
		return PaymentAttempt{}, false, ErrNoWork
	}
	if err != nil {
		return PaymentAttempt{}, false, fmt.Errorf("resume payment: %w", err)
	}
	return a, gaveUp, nil
}

// ApplyPaymentAnswer stores the adapter's answer to a call for an INITIATING
// attempt, in ONE transaction (a new one, after the HTTP call):
//
//	CONFIRMED -> attempt CONFIRMED + PaymentConfirmed (order CONFIRMED, OrderConfirmed in the outbox)
//	FAILED    -> attempt FAILED    + PaymentFailed    (order CANCELLED/PAYMENT_FAILED, OrderCancelled)
//	PENDING   -> attempt PENDING; the order stays PAYMENT_PENDING and waits for the callback
//	UNKNOWN   -> attempt UNKNOWN   + PaymentTimedOut  (order PAYMENT_UNKNOWN); never FAILED
//
// Lock order: the attempt row, then the order row (the same order every payment
// path uses). An attempt that is no longer INITIATING was settled by someone
// else: applied=false, nothing written.
func (s *Store) ApplyPaymentAnswer(ctx context.Context, attemptID string, ans PaymentAnswer, t PaymentTiming) (applied bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var a PaymentAttempt
		qerr := tx.QueryRow(ctx, `
			SELECT attempt_id, order_id, status, amount_minor, currency, tries, created_at
			FROM payment_attempts WHERE attempt_id = $1 FOR UPDATE`, attemptID).
			Scan(&a.AttemptID, &a.OrderID, &a.Status, &a.AmountMinor, &a.Currency, &a.Tries, &a.CreatedAt)
		if errors.Is(qerr, pgx.ErrNoRows) {
			return fmt.Errorf("payment attempt %s: %w", attemptID, ErrNotFound)
		}
		if qerr != nil {
			return fmt.Errorf("lock attempt: %w", qerr)
		}
		if a.Status != AttemptInitiating {
			return nil
		}
		corr, cerr := originalCorrelation(ctx, tx, a.OrderID)
		if cerr != nil {
			return cerr
		}
		a.CorrelationID = corr
		if err := applyAnswerInTx(ctx, tx, a, ans, t); err != nil {
			return err
		}
		applied = true
		return s.beforeCommit(ctx, tx)
	})
	if err != nil {
		return false, fmt.Errorf("apply payment answer for attempt %s: %w", attemptID, err)
	}
	return applied, nil
}

// applyAnswerInTx updates the (locked) attempt and moves the order. The order's
// events keep its ORIGINAL correlationId; causationId is the attemptId, because
// the outcome was learned by calling the adapter for that attempt (ADR-037;
// contracts/events.md uses the attemptId for outcomes found by reconciliation).
func applyAnswerInTx(ctx context.Context, tx pgx.Tx, a PaymentAttempt, ans PaymentAnswer, t PaymentTiming) error {
	var status string
	var ev order.Event
	var next *time.Duration
	switch ans.Kind {
	case AnswerConfirmed:
		status, ev = AttemptConfirmed, order.PaymentConfirmed{}
	case AnswerFailed:
		status, ev = AttemptFailed, order.PaymentFailed{}
	case AnswerPending:
		status, next = AttemptPending, &t.PendingCheckAfter
	case AnswerUnknown:
		status, ev, next = AttemptUnknown, order.PaymentTimedOut{}, &t.UnknownCheckAfter
	default:
		return fmt.Errorf("unknown answer kind %d", ans.Kind)
	}
	var nextSecs any
	if next != nil {
		nextSecs = next.Seconds()
	}
	if _, err := tx.Exec(ctx, `
		UPDATE payment_attempts
		SET status = $2, last_error = $3, alert = COALESCE($4, alert), updated_at = now(),
		    next_check_at = CASE WHEN $5::float8 IS NULL THEN NULL ELSE now() + make_interval(secs => $5::float8) END
		WHERE attempt_id = $1`,
		a.AttemptID, status, nullable(ans.LastError), nullable(ans.Alert), nextSecs); err != nil {
		return fmt.Errorf("update attempt: %w", err)
	}
	if ev == nil {
		return nil
	}
	o, err := lockOrder(ctx, tx, a.OrderID, "")
	if err != nil {
		return err
	}
	out, err := order.Transition(o, ev)
	if err != nil {
		return err
	}
	if !out.Applied {
		return nil // e.g. a PaymentTimedOut for an order a callback already settled
	}
	return applyInTx(ctx, tx, o, out, Cause{CorrelationID: a.CorrelationID, CausationID: a.AttemptID})
}

// GetPaymentAttempt returns the attempt of an order (ErrNotFound if none).
func (s *Store) GetPaymentAttempt(ctx context.Context, orderID string) (PaymentAttempt, error) {
	var a PaymentAttempt
	err := s.pool.QueryRow(ctx, `
		SELECT attempt_id, order_id, status, amount_minor, currency, tries, created_at
		FROM payment_attempts WHERE order_id = $1`, orderID).
		Scan(&a.AttemptID, &a.OrderID, &a.Status, &a.AmountMinor, &a.Currency, &a.Tries, &a.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return PaymentAttempt{}, ErrNotFound
	}
	if err != nil {
		return PaymentAttempt{}, fmt.Errorf("get payment attempt of %s: %w", orderID, err)
	}
	return a, nil
}

// originalCorrelation is the correlationId of the flow that created the order
// (its OrderCreated history row). Payment events continue that flow
// (contracts/events.md).
func originalCorrelation(ctx context.Context, tx pgx.Tx, orderID string) (string, error) {
	var corr *string
	err := tx.QueryRow(ctx, `
		SELECT correlation_id::text FROM order_history
		WHERE order_id = $1 AND "trigger" = 'OrderCreated' ORDER BY id LIMIT 1`, orderID).Scan(&corr)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("read original correlation id: %w", err)
	}
	if c := deref(corr); isUUID(c) {
		return c, nil
	}
	return uuid.NewString(), nil
}
