package store

import (
	"errors"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
)

var (
	// ErrNotFound: no such order, or it belongs to another customer. The two
	// cases are deliberately indistinguishable (rule 16: 404, not 403).
	ErrNotFound = errors.New("order not found")

	// ErrIdempotencyConflict: the Idempotency-Key was already used by this
	// customer for a different payload. HTTP maps it to 409.
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different payload")

	// ErrConcurrentUpdate: the compare-and-set matched zero rows, so someone
	// else moved the order first. Re-read and decide again; never retry the
	// same write blindly (rule 5).
	ErrConcurrentUpdate = errors.New("order changed concurrently")

	// ErrEffectsNotSupported: an Outcome asked for an event to be published
	// but the outbox does not exist yet. Failing loudly beats silently
	// dropping an event. Task 06 removes this.
	ErrEffectsNotSupported = errors.New("outcome effects need the outbox (Task 06)")
)

// Item is one order line as stored.
type Item struct {
	SKU            string
	Quantity       int
	UnitPriceMinor int64
}

// OrderRecord is a full order as stored.
type OrderRecord struct {
	ID              string
	CustomerID      string
	Status          order.Status
	StatusReason    order.StatusReason
	CancelRequested bool
	Exception       order.Exception
	Items           []Item
	TotalMinor      int64
	Currency        string
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// Domain returns the lifecycle part of the record, the input to
// order.Transition.
func (r OrderRecord) Domain() order.Order {
	return order.Order{
		ID:              r.ID,
		CustomerID:      r.CustomerID,
		Status:          r.Status,
		StatusReason:    r.StatusReason,
		CancelRequested: r.CancelRequested,
		Exception:       r.Exception,
	}
}

// HistoryRow is one order_history entry. From is empty for the creation entry.
type HistoryRow struct {
	At            time.Time
	From          order.Status
	To            order.Status
	Trigger       order.EventKind
	Reason        order.StatusReason
	CorrelationID string
}

// NewOrder is everything CreateOrder writes. The intake use case has already
// validated it and computed TotalMinor and RequestHash.
type NewOrder struct {
	ID             string
	CustomerID     string
	IdempotencyKey string
	RequestHash    [32]byte
	CorrelationID  string
	Items          []Item
	TotalMinor     int64
	Currency       string
}

// CreateResult is the order as it was created. Replayed is true when the
// Idempotency-Key had already been used with the same payload: Order is then
// the ORIGINAL order, byte for byte what the first call returned.
type CreateResult struct {
	Order    OrderRecord
	Replayed bool
}
