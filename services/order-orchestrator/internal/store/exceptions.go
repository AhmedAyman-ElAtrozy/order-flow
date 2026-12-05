package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Exception kinds (GET /admin/exceptions, contracts/http.md).
const (
	KindPaymentUnknown        = "PAYMENT_UNKNOWN"        // the order waits on an unknown payment outcome
	KindCancelDeferred        = "CANCEL_DEFERRED"        // a cancel waits on the payment outcome (rule 13)
	KindCancelAfterCharge     = "CANCEL_AFTER_CHARGE"    // the cancel came too late: the payment was CONFIRMED
	KindAdapterRejected       = "ADAPTER_REJECTED"       // the adapter answered 4xx (a bug or misconfiguration), payment still open
	KindCallbackContradiction = "CALLBACK_CONTRADICTION" // a callback contradicted a final payment outcome
)

// ExceptionItem is one order that needs a human, for one reason (kind). An order
// with several reasons appears once per kind.
type ExceptionItem struct {
	OrderID         string
	Status          string
	CancelRequested bool
	AttemptID       string // "" if the order has no payment attempt
	Since           time.Time
	Kind            string
}

// ListExceptions returns up to limit items, newest first (by "since"). "since" is
// when the order entered that condition:
//
//	PAYMENT_UNKNOWN        the last PaymentTimedOut history entry
//	CANCEL_DEFERRED        the first CancelRequested history entry (deferred: from = to)
//	CANCEL_AFTER_CHARGE    the PaymentConfirmed history entry
//	ADAPTER_REJECTED       when the attempt was last updated; listed only while the
//	                       order still waits on the payment (PAYMENT_PENDING / PAYMENT_UNKNOWN)
//	CALLBACK_CONTRADICTION when the contradiction was recorded; always listed
func (s *Store) ListExceptions(ctx context.Context, limit int) ([]ExceptionItem, error) {
	rows, err := s.pool.Query(ctx, `
		WITH x AS (
			SELECT o.id AS order_id, 'PAYMENT_UNKNOWN' AS kind,
			       (SELECT max(h.at) FROM order_history h WHERE h.order_id = o.id AND h."trigger" = 'PaymentTimedOut') AS since
			FROM orders o WHERE o.status = 'PAYMENT_UNKNOWN'
			UNION ALL
			SELECT o.id, 'CANCEL_DEFERRED',
			       (SELECT min(h.at) FROM order_history h WHERE h.order_id = o.id AND h."trigger" = 'CancelRequested')
			FROM orders o WHERE o.cancel_requested AND o.status IN ('PAYMENT_PENDING', 'PAYMENT_UNKNOWN')
			UNION ALL
			SELECT o.id, 'CANCEL_AFTER_CHARGE',
			       (SELECT max(h.at) FROM order_history h WHERE h.order_id = o.id AND h."trigger" = 'PaymentConfirmed')
			FROM orders o WHERE o.exception = 'CANCEL_AFTER_CHARGE'
			UNION ALL
			SELECT p.order_id, p.alert, p.updated_at
			FROM payment_attempts p JOIN orders o ON o.id = p.order_id
			WHERE p.alert = 'CALLBACK_CONTRADICTION'
			   OR (p.alert = 'ADAPTER_REJECTED' AND o.status IN ('PAYMENT_PENDING', 'PAYMENT_UNKNOWN'))
		)
		SELECT x.order_id::text, o.status, o.cancel_requested, coalesce(p.attempt_id::text, ''),
		       coalesce(x.since, o.updated_at), x.kind
		FROM x JOIN orders o ON o.id = x.order_id
		LEFT JOIN payment_attempts p ON p.order_id = x.order_id
		ORDER BY coalesce(x.since, o.updated_at) DESC, x.order_id, x.kind
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list exceptions: %w", err)
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (ExceptionItem, error) {
		var it ExceptionItem
		err := r.Scan(&it.OrderID, &it.Status, &it.CancelRequested, &it.AttemptID, &it.Since, &it.Kind)
		return it, err
	})
}
