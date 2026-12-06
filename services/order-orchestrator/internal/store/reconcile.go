package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/jackc/pgx/v5"
)

// ClaimCheck takes ONE payment attempt that needs reconciliation and claims it
// (Task 22): status UNKNOWN, or PENDING (a callback can be lost), whose
// next_check_at is due. FOR UPDATE SKIP LOCKED, so several reconcilers never check
// the same attempt at once.
//
// The claim bumps checks and next_check_at = now() + backoff(checks), and commits
// BEFORE the adapter is called (no transaction is open during HTTP). At most
// maxPerHour checks are claimed per attempt per hour: past that, next_check_at
// moves to the end of the hour window. An attempt is never given up on.
func (s *Store) ClaimCheck(ctx context.Context, scope string, maxPerHour int, backoff func(checks int) time.Duration) (PaymentAttempt, error) {
	var a PaymentAttempt
	found := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for {
			var checks, inWindow int
			var windowStart *time.Time
			qerr := tx.QueryRow(ctx, `
				SELECT p.attempt_id, p.order_id, p.status, p.amount_minor, p.currency, p.tries, p.created_at,
				       p.checks, p.checks_window_start, p.checks_in_window
				FROM payment_attempts p JOIN orders o ON o.id = p.order_id
				WHERE p.status IN ('UNKNOWN', 'PENDING') AND p.next_check_at <= now()
				  AND ($1::uuid IS NULL OR o.customer_id = $1::uuid)
				ORDER BY p.next_check_at
				LIMIT 1
				FOR UPDATE OF p SKIP LOCKED`, nullable(scope)).
				Scan(&a.AttemptID, &a.OrderID, &a.Status, &a.AmountMinor, &a.Currency, &a.Tries, &a.CreatedAt,
					&checks, &windowStart, &inWindow)
			if errors.Is(qerr, pgx.ErrNoRows) {
				// COMMIT, not roll back: deferrals of over-budget attempts made in
				// this transaction must stick (else they are picked again every tick).
				return nil
			}
			if qerr != nil {
				return fmt.Errorf("select attempt to check: %w", qerr)
			}
			// Hour window: a new window starts when the old one is over.
			var full bool
			if err := tx.QueryRow(ctx, `
				UPDATE payment_attempts
				SET checks_window_start = CASE WHEN checks_window_start IS NULL OR checks_window_start < now() - interval '1 hour'
				                               THEN now() ELSE checks_window_start END,
				    checks_in_window = CASE WHEN checks_window_start IS NULL OR checks_window_start < now() - interval '1 hour'
				                            THEN 0 ELSE checks_in_window END
				WHERE attempt_id = $1
				RETURNING checks_in_window >= $2`, a.AttemptID, maxPerHour).Scan(&full); err != nil {
				return fmt.Errorf("check window: %w", err)
			}
			if full {
				// Budget for this hour used up: come back when the window ends. Not given up.
				metrics.ReconcileBudgetExhausted.Inc()
				if _, err := tx.Exec(ctx, `
					UPDATE payment_attempts SET next_check_at = checks_window_start + interval '1 hour' WHERE attempt_id = $1`,
					a.AttemptID); err != nil {
					return fmt.Errorf("defer check: %w", err)
				}
				continue // look for another due attempt in the same transaction
			}
			a.Tries = checks + 1 // reused here as "this is check number n"
			if _, err := tx.Exec(ctx, `
				UPDATE payment_attempts
				SET checks = checks + 1, checks_in_window = checks_in_window + 1, last_checked_at = now(),
				    next_check_at = now() + make_interval(secs => $2), updated_at = now()
				WHERE attempt_id = $1`, a.AttemptID, backoff(checks+1).Seconds()); err != nil {
				return fmt.Errorf("claim check: %w", err)
			}
			corr, cerr := originalCorrelation(ctx, tx, a.OrderID)
			if cerr != nil {
				return cerr
			}
			a.CorrelationID = corr
			found = true
			return nil
		}
	})
	if err != nil {
		return PaymentAttempt{}, fmt.Errorf("claim payment check: %w", err)
	}
	if !found {
		return PaymentAttempt{}, ErrNoWork
	}
	return a, nil
}

// ApplyReconcile stores a FINAL outcome found by GET /payments/{attemptId}
// (CONFIRMED or FAILED) through settleInTx, the same code path as the POST answer
// and the callback. The order's events keep its original correlationId;
// causationId is the attemptId (contracts/events.md: outcome found by
// reconciliation). A racing callback and reconciliation give one transition: the
// second sees a final attempt and is STALE.
func (s *Store) ApplyReconcile(ctx context.Context, attemptID, outcome string) (SettleResult, error) {
	var res SettleResult
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		a, err := lockAttempt(ctx, tx, attemptID)
		if err != nil {
			return err
		}
		corr, err := originalCorrelation(ctx, tx, a.OrderID)
		if err != nil {
			return err
		}
		res, err = settleInTx(ctx, tx, a, outcome, Cause{CorrelationID: corr, CausationID: a.AttemptID})
		if err != nil {
			return err
		}
		return s.beforeCommit(ctx, tx)
	})
	if err != nil {
		return "", fmt.Errorf("apply reconciliation for attempt %s: %w", attemptID, err)
	}
	return res, nil
}

// RequeueAttempt handles GET /payments/{attemptId} = 404: the POST never arrived,
// so nothing was created and a POST with the SAME attemptId is safe
// (contracts/http.md). The attempt goes back to INITIATING, due now, with its POST
// counter reset; the initiator re-POSTs it (ClaimResume) while the order stays
// PAYMENT_UNKNOWN (or PAYMENT_PENDING). Only an UNKNOWN or PENDING attempt is
// requeued. requeued=false: it had moved on meanwhile.
func (s *Store) RequeueAttempt(ctx context.Context, attemptID string) (requeued bool, err error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE payment_attempts
		SET status = 'INITIATING', tries = 0, next_check_at = now(), updated_at = now(),
		    last_error = 'adapter has no payment for this attempt (GET 404): POST again with the same attemptId'
		WHERE attempt_id = $1 AND status IN ('UNKNOWN', 'PENDING')`, attemptID)
	if err != nil {
		return false, fmt.Errorf("requeue attempt %s: %w", attemptID, err)
	}
	return tag.RowsAffected() == 1, nil
}

// PaymentAttemptOf returns an order's attempt with its original correlationId
// (ErrNotFound if the order has none).
func (s *Store) PaymentAttemptOf(ctx context.Context, orderID string) (PaymentAttempt, error) {
	a, err := s.GetPaymentAttempt(ctx, orderID)
	if err != nil {
		return PaymentAttempt{}, err
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		c, cerr := originalCorrelation(ctx, tx, orderID)
		a.CorrelationID = c
		return cerr
	})
	return a, err
}

func lockAttempt(ctx context.Context, tx pgx.Tx, attemptID string) (PaymentAttempt, error) {
	var a PaymentAttempt
	err := tx.QueryRow(ctx, `
		SELECT attempt_id, order_id, status, amount_minor, currency, tries, created_at
		FROM payment_attempts WHERE attempt_id = $1 FOR UPDATE`, attemptID).
		Scan(&a.AttemptID, &a.OrderID, &a.Status, &a.AmountMinor, &a.Currency, &a.Tries, &a.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return PaymentAttempt{}, fmt.Errorf("payment attempt %s: %w", attemptID, ErrNotFound)
	}
	if err != nil {
		return PaymentAttempt{}, fmt.Errorf("lock attempt: %w", err)
	}
	return a, nil
}
