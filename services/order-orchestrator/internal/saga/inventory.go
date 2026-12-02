// Package saga maps facts reported by other services onto the order domain.
// Every function here is PURE (rule 6): no database, no Kafka, no clock. The
// single decider stays order.Transition; the saga only translates an incoming
// fact into the domain event it means.
package saga

import (
	"fmt"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
)

// OnInventoryReserved: every line was reserved. PENDING -> STOCK_RESERVED.
// In any other state the result is late, duplicate or stale and changes
// nothing (Applied=false). That includes CANCELLED: Inventory consumes
// OrderCreated before OrderCancelled on the same partition, so it will have
// released the stock itself.
//
// STOCK_RESERVED does not start payment yet (Week 4).
func OnInventoryReserved(o order.Order) (order.Outcome, error) {
	return order.Transition(o, order.InventoryReserved{})
}

// OnInventoryRejected: nothing could be reserved. PENDING ->
// REJECTED_OUT_OF_STOCK for every contract reason (ADR-010); the reason
// (OUT_OF_STOCK, UNKNOWN_SKU, INVALID_QUANTITY) is kept in statusReason and in
// the history row. Any other state: no change.
func OnInventoryRejected(o order.Order, reason string) (order.Outcome, error) {
	r := order.StatusReason(reason)
	switch r {
	case order.ReasonOutOfStock, order.ReasonUnknownSKU, order.ReasonInvalidQuantity:
	default:
		return order.Outcome{}, fmt.Errorf("%w: InventoryRejected reason %q", order.ErrInvalidEvent, reason)
	}
	return order.Transition(o, order.InventoryRejected{Reason: r})
}

// OnInventoryReleased: Inventory gave the stock back after OrderCancelled.
// For a CANCELLED order this is a history entry only (CANCELLED -> CANCELLED,
// contracts/events.md); in any other state it changes nothing.
func OnInventoryReleased(o order.Order) (order.Outcome, error) {
	return order.Transition(o, order.InventoryReleased{})
}
