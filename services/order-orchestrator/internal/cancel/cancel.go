// Package cancel is the cancel use case behind POST /orders/{id}/cancel
// (Task 16, contracts/http.md, rule 13, ADR-013).
package cancel

import (
	"context"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

// Store is what the use case needs.
type Store interface {
	Mutate(ctx context.Context, id, ownerID string, decide store.Decide, cause store.Cause) (store.MutateResult, error)
	GetOrder(ctx context.Context, id, ownerID string) (store.OrderRecord, error)
}

// Result of a cancel request.
type Result struct {
	// Order is the order after the request (status CANCELLED when executed).
	Order store.OrderRecord
	// Deferred: the order is PAYMENT_PENDING or PAYMENT_UNKNOWN, so the cancel
	// is recorded (cancelRequested=true) but NOT executed: a charge may still
	// succeed (rule 13). HTTP answers 202.
	Deferred bool
}

// Service runs cancels.
type Service struct{ st Store }

func New(st Store) *Service { return &Service{st: st} }

// Cancel decides with the pure order.Transition and persists in ONE
// transaction (store.Mutate):
//
//	PENDING, STOCK_RESERVED              -> CANCELLED now, with an OrderCancelled
//	                                        outbox row (reason CUSTOMER or OPS)
//	PAYMENT_PENDING, PAYMENT_UNKNOWN     -> cancel_requested = true, deferred
//	                                        (a repeat changes nothing, still deferred)
//	CONFIRMED, CANCELLED, REJECTED_...   -> order.ErrOrderFinal (HTTP 409)
//
// ownerID scopes a customer to their own orders (another customer's order is
// store.ErrNotFound, HTTP 404). reason is CUSTOMER for the owner and OPS for
// ops_admin; it comes from the caller's role, never from the request body.
// Races (a concurrent inventory result, expiry, another cancel) are decided by
// the row lock plus the guarded compare-and-set in store.Mutate.
func (s *Service) Cancel(ctx context.Context, id, ownerID string, reason order.StatusReason, cause store.Cause) (Result, error) {
	ev := order.CancelRequested{Reason: reason}
	m, err := s.st.Mutate(ctx, id, ownerID, func(o order.Order) (order.Outcome, error) {
		return order.Transition(o, ev)
	}, cause)
	if err != nil {
		return Result{}, err
	}
	rec, err := s.st.GetOrder(ctx, id, ownerID)
	if err != nil {
		return Result{}, err
	}
	after := m.Outcome.Order
	deferred := after.CancelRequested &&
		(after.Status == order.StatusPaymentPending || after.Status == order.StatusPaymentUnknown)
	if deferred {
		// The response reports the state the decision was made on, not a
		// later one read by GetOrder.
		rec.Status = after.Status
		rec.CancelRequested = true
	}
	return Result{Order: rec, Deferred: deferred}, nil
}
