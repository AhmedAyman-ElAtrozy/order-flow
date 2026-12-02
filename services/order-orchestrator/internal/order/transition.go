package order

import (
	"errors"
	"fmt"
)

var (
	// ErrOrderFinal: a cancel was requested for an order in an end state.
	// The HTTP layer maps it to 409 INVALID_STATE.
	ErrOrderFinal = errors.New("order is in a final state")

	// ErrInvalidEvent: the event is nil or carries a value outside the
	// contract (for example an unknown cancel reason). This is a caller bug,
	// not a business outcome.
	ErrInvalidEvent = errors.New("invalid event")

	// ErrInvalidOrder: the order's status is not one of the seven states,
	// i.e. corrupt data was loaded.
	ErrInvalidOrder = errors.New("invalid order")
)

// Effect is an intent the caller must carry out after persisting the new
// order, in the same database transaction (outbox). Transition only says
// what should be published; it never publishes.
type Effect interface{ isEffect() }

// PublishOrderConfirmed: write an OrderConfirmed event to the outbox.
type PublishOrderConfirmed struct{}

// PublishOrderCancelled: write an OrderCancelled event with Reason to the outbox.
type PublishOrderCancelled struct{ Reason StatusReason }

func (PublishOrderConfirmed) isEffect() {}
func (PublishOrderCancelled) isEffect() {}

// HistoryEntry is the order_history row the caller must write. It has no
// timestamp: Transition has no clock, so the store stamps it.
type HistoryEntry struct {
	From    Status
	To      Status
	Trigger EventKind
	Reason  StatusReason
}

// Outcome is the result of a transition.
//
//   - Applied=false: the event changes nothing (stale, duplicate, or not
//     meaningful in this state). Order equals the input, Effects is nil and
//     History is the zero value. The caller writes nothing.
//   - Applied=true: persist Order with a compare-and-set on the input's
//     status (and cancel flag), write History, and enqueue Effects, all in
//     one transaction.
type Outcome struct {
	Order   Order
	Applied bool
	Effects []Effect
	History HistoryEntry
}

// Transition decides what event e does to order o. It is a pure function:
// no I/O, no clock, no randomness, and o is never mutated (it is a value).
//
// Errors are returned only for ErrOrderFinal (cancel in an end state),
// ErrInvalidEvent and ErrInvalidOrder. A stale or duplicate event is not an
// error: it returns Applied=false.
func Transition(o Order, e Event) (Outcome, error) {
	if !o.Status.Valid() {
		return Outcome{}, fmt.Errorf("%w: status %q", ErrInvalidOrder, o.Status)
	}
	if e == nil {
		return Outcome{}, fmt.Errorf("%w: nil event", ErrInvalidEvent)
	}
	if err := e.validate(); err != nil {
		return Outcome{}, err
	}

	// Cancel is handled first because it is the only event whose meaning
	// depends on every state, including end states (ErrOrderFinal).
	if c, ok := e.(CancelRequested); ok {
		return cancel(o, c)
	}

	// InventoryReleased never changes the state. For a CANCELLED order it is a
	// history entry only (contracts/events.md: CANCELLED -> CANCELLED), keeping
	// the cancel reason; in any other state it is ignored.
	if _, ok := e.(InventoryReleased); ok {
		if o.Status != StatusCancelled {
			return unchanged(o), nil
		}
		return Outcome{
			Order:   o,
			Applied: true,
			History: HistoryEntry{From: o.Status, To: o.Status, Trigger: e.Kind(), Reason: o.StatusReason},
		}, nil
	}

	switch o.Status {
	case StatusPending:
		switch ev := e.(type) {
		case InventoryReserved:
			return moved(o, StatusStockReserved, ReasonNone, e), nil
		case InventoryRejected:
			// Nothing was reserved, so there is nothing to release and no
			// event to publish (ADR-010). The reason is kept on the order.
			return moved(o, StatusRejectedOutOfStock, ev.Reason, e), nil
		case ExpiryElapsed:
			return cancelled(o, ReasonExpired, e), nil
		}

	case StatusStockReserved:
		if _, ok := e.(PaymentInitiated); ok {
			return moved(o, StatusPaymentPending, ReasonNone, e), nil
		}

	case StatusPaymentPending:
		switch e.(type) {
		case PaymentConfirmed:
			return confirmed(o, e), nil
		case PaymentFailed:
			return cancelled(o, ReasonPaymentFailed, e), nil
		case PaymentTimedOut:
			return moved(o, StatusPaymentUnknown, ReasonNone, e), nil
		}

	case StatusPaymentUnknown:
		switch e.(type) {
		case PaymentConfirmed:
			return confirmed(o, e), nil
		case PaymentFailed:
			return cancelled(o, ReasonPaymentFailed, e), nil
		}
	}

	// Every other combination, including every event on an end state:
	// stale or duplicate, ignore it.
	return unchanged(o), nil
}

func cancel(o Order, c CancelRequested) (Outcome, error) {
	switch o.Status {
	case StatusPending, StatusStockReserved:
		return cancelled(o, c.Reason, c), nil

	case StatusPaymentPending, StatusPaymentUnknown:
		// Rule 13 / ADR-013: a charge may still succeed, so the cancel is
		// deferred, not executed. No state change and no stock release; the
		// payment outcome decides later (see confirmed and cancelled).
		if o.CancelRequested {
			return unchanged(o), nil // repeated request: already deferred
		}
		n := o
		n.CancelRequested = true
		return Outcome{
			Order:   n,
			Applied: true,
			History: HistoryEntry{From: o.Status, To: o.Status, Trigger: c.Kind(), Reason: c.Reason},
		}, nil
	}

	// Only end states are left.
	return Outcome{}, fmt.Errorf("%w: cannot cancel %s order", ErrOrderFinal, o.Status)
}

// moved changes the status and records history, with no effects.
func moved(o Order, to Status, reason StatusReason, e Event) Outcome {
	n := o
	n.Status = to
	n.StatusReason = reason
	return Outcome{
		Order:   n,
		Applied: true,
		History: HistoryEntry{From: o.Status, To: to, Trigger: e.Kind(), Reason: reason},
	}
}

// cancelled moves to CANCELLED and asks for an OrderCancelled event, which
// makes Inventory release the reservation.
func cancelled(o Order, reason StatusReason, e Event) Outcome {
	out := moved(o, StatusCancelled, reason, e)
	out.Effects = []Effect{PublishOrderCancelled{Reason: reason}}
	return out
}

// confirmed moves to CONFIRMED and asks for an OrderConfirmed event. If a
// cancel was deferred while the payment was open, the money has moved: the
// cancel is not executed and the order is flagged for a human (ADR-013).
func confirmed(o Order, e Event) Outcome {
	out := moved(o, StatusConfirmed, ReasonNone, e)
	if o.CancelRequested {
		out.Order.Exception = ExceptionCancelAfterCharge
	}
	out.Effects = []Effect{PublishOrderConfirmed{}}
	return out
}

func unchanged(o Order) Outcome {
	return Outcome{Order: o, Applied: false}
}
