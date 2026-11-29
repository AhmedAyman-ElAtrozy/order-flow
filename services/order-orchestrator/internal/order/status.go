// Package order is the Order Orchestrator's domain: the order states, the
// facts that can happen to an order, and the pure Transition function that
// decides what each fact does to an order.
//
// Nothing in this package does I/O or reads a clock (CLAUDE.md rule 6). The
// store, the saga and the HTTP layer call Transition and then persist or
// publish what the returned Outcome describes. That split is what makes every
// (state x event) pair table-testable.
package order

// Status is the lifecycle state of an order. The values are exactly the
// OrderStatus enum in contracts/schemas/common.schema.json.
type Status string

const (
	StatusPending            Status = "PENDING"
	StatusStockReserved      Status = "STOCK_RESERVED"
	StatusRejectedOutOfStock Status = "REJECTED_OUT_OF_STOCK"
	StatusPaymentPending     Status = "PAYMENT_PENDING"
	StatusPaymentUnknown     Status = "PAYMENT_UNKNOWN"
	StatusConfirmed          Status = "CONFIRMED"
	StatusCancelled          Status = "CANCELLED"
)

// AllStatuses returns every status, in lifecycle order. Tests use it to make
// sure the transition table has a row for each one.
func AllStatuses() []Status {
	return []Status{
		StatusPending,
		StatusStockReserved,
		StatusRejectedOutOfStock,
		StatusPaymentPending,
		StatusPaymentUnknown,
		StatusConfirmed,
		StatusCancelled,
	}
}

// Valid reports whether s is one of the seven contract states.
func (s Status) Valid() bool {
	switch s {
	case StatusPending, StatusStockReserved, StatusRejectedOutOfStock,
		StatusPaymentPending, StatusPaymentUnknown, StatusConfirmed, StatusCancelled:
		return true
	}
	return false
}

// IsTerminal reports whether s is an end state. An order in an end state
// never changes again.
func (s Status) IsTerminal() bool {
	switch s {
	case StatusConfirmed, StatusCancelled, StatusRejectedOutOfStock:
		return true
	}
	return false
}

// StatusReason explains an end state. It is empty while the order is in
// flight. Values are the OrderCancelled reasons and the InventoryRejected
// reasons from contracts/.
type StatusReason string

const (
	ReasonNone StatusReason = ""

	// Cancel reasons (OrderCancelled.data.reason).
	ReasonCustomer      StatusReason = "CUSTOMER"
	ReasonExpired       StatusReason = "EXPIRED"
	ReasonPaymentFailed StatusReason = "PAYMENT_FAILED"
	ReasonOps           StatusReason = "OPS"

	// Rejection reasons (InventoryRejected.data.reason).
	ReasonOutOfStock      StatusReason = "OUT_OF_STOCK"
	ReasonUnknownSKU      StatusReason = "UNKNOWN_SKU"
	ReasonInvalidQuantity StatusReason = "INVALID_QUANTITY"
)

// CancelReasons are the reasons an OrderCancelled event may carry.
func CancelReasons() []StatusReason {
	return []StatusReason{ReasonCustomer, ReasonExpired, ReasonPaymentFailed, ReasonOps}
}

// RejectReasons are the reasons an InventoryRejected event may carry.
func RejectReasons() []StatusReason {
	return []StatusReason{ReasonOutOfStock, ReasonUnknownSKU, ReasonInvalidQuantity}
}

// Exception marks an order a human must look at (GET /admin/exceptions).
// Only CANCEL_AFTER_CHARGE is stored. PAYMENT_UNKNOWN and CANCEL_DEFERRED
// are derived from Status and CancelRequested.
type Exception string

const (
	ExceptionNone              Exception = ""
	ExceptionCancelAfterCharge Exception = "CANCEL_AFTER_CHARGE"
)

// Order is the part of an order the lifecycle decision needs. It is a value
// type: Transition receives a copy and returns a new value, and never mutates
// its input.
//
// Order must stay comparable (no slices, maps or pointers). A test compares
// orders with ==, so adding a reference-typed field breaks the build of the
// tests on purpose: such a field could be shared between the input and the
// output and mutated through either.
type Order struct {
	ID              string
	CustomerID      string
	Status          Status
	StatusReason    StatusReason
	CancelRequested bool
	Exception       Exception
}
