package order

import "fmt"

// EventKind names a fact that can happen to an order. The value is also the
// history "trigger" in contracts/http.md.
type EventKind string

const (
	KindInventoryReserved EventKind = "InventoryReserved"
	KindInventoryRejected EventKind = "InventoryRejected"
	KindPaymentInitiated  EventKind = "PaymentInitiated"
	KindPaymentConfirmed  EventKind = "PaymentConfirmed"
	KindPaymentFailed     EventKind = "PaymentFailed"
	KindPaymentTimedOut   EventKind = "PaymentTimedOut"
	KindCancelRequested   EventKind = "CancelRequested"
	KindExpiryElapsed     EventKind = "ExpiryElapsed"
	KindInventoryReleased EventKind = "InventoryReleased"
)

// TriggerOrderCreated is the history trigger of an order's first entry. It is
// not an Event: creation is not a transition, there is no "from" state.
const TriggerOrderCreated EventKind = "OrderCreated"

// AllEventKinds returns every event kind Transition handles. Tests use it to
// make sure the transition table has a row for each one.
func AllEventKinds() []EventKind {
	return []EventKind{
		KindInventoryReserved,
		KindInventoryRejected,
		KindPaymentInitiated,
		KindPaymentConfirmed,
		KindPaymentFailed,
		KindPaymentTimedOut,
		KindCancelRequested,
		KindExpiryElapsed,
		KindInventoryReleased,
	}
}

// Event is a fact reported to the Orchestrator: by Inventory (over Kafka), by
// the payment flow (HTTP response, callback or reconciliation), by a customer
// or ops (HTTP), or by the expiry timer. The set is closed: only types in
// this package implement it.
type Event interface {
	Kind() EventKind
	validate() error
}

// InventoryReserved: every line of the order was reserved.
type InventoryReserved struct{}

// InventoryRejected: the order could not be reserved; nothing is reserved.
type InventoryRejected struct{ Reason StatusReason }

// PaymentInitiated: the payment attempt was recorded and the adapter is
// being called.
type PaymentInitiated struct{}

// PaymentConfirmed: the payment provider confirmed the charge.
type PaymentConfirmed struct{}

// PaymentFailed: the payment provider declined the charge.
type PaymentFailed struct{}

// PaymentTimedOut: the adapter call timed out. The outcome is UNKNOWN, never
// FAILED (rule 11).
type PaymentTimedOut struct{}

// CancelRequested: the owner (CUSTOMER) or ops_admin (OPS) asked to cancel.
type CancelRequested struct{ Reason StatusReason }

// ExpiryElapsed: the expiry timer fired for this order.
type ExpiryElapsed struct{}

// InventoryReleased: Inventory released the order's reservation after
// OrderCancelled (Task 17). It never changes the state: for a CANCELLED order
// it is a history entry only (contracts/events.md), anything else ignores it.
type InventoryReleased struct{}

func (InventoryReserved) Kind() EventKind { return KindInventoryReserved }
func (InventoryRejected) Kind() EventKind { return KindInventoryRejected }
func (PaymentInitiated) Kind() EventKind  { return KindPaymentInitiated }
func (PaymentConfirmed) Kind() EventKind  { return KindPaymentConfirmed }
func (PaymentFailed) Kind() EventKind     { return KindPaymentFailed }
func (PaymentTimedOut) Kind() EventKind   { return KindPaymentTimedOut }
func (CancelRequested) Kind() EventKind   { return KindCancelRequested }
func (ExpiryElapsed) Kind() EventKind     { return KindExpiryElapsed }
func (InventoryReleased) Kind() EventKind { return KindInventoryReleased }

func (InventoryReserved) validate() error { return nil }
func (PaymentInitiated) validate() error  { return nil }
func (PaymentConfirmed) validate() error  { return nil }
func (PaymentFailed) validate() error     { return nil }
func (PaymentTimedOut) validate() error   { return nil }
func (ExpiryElapsed) validate() error     { return nil }
func (InventoryReleased) validate() error { return nil }

func (e InventoryRejected) validate() error {
	switch e.Reason {
	case ReasonOutOfStock, ReasonUnknownSKU, ReasonInvalidQuantity:
		return nil
	}
	return fmt.Errorf("%w: InventoryRejected reason %q", ErrInvalidEvent, e.Reason)
}

func (e CancelRequested) validate() error {
	switch e.Reason {
	case ReasonCustomer, ReasonOps:
		return nil
	}
	return fmt.Errorf("%w: CancelRequested reason %q (want CUSTOMER or OPS)", ErrInvalidEvent, e.Reason)
}
