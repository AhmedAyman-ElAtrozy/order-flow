// Package events builds the Kafka envelopes the Orchestrator produces
// (contracts/events.md, contracts/schemas/). Field names, order and formats
// here are the contract; a test validates the output against the JSON
// Schemas with the contracts validator.
//
// It only builds values. Writing them to the outbox is the store's job, in
// the same transaction as the state change (rule 2); publishing is the
// relay's.
package events

import (
	"encoding/json"
	"fmt"
	"time"
)

// TopicOrders is the only topic the Orchestrator produces to (via the relay).
const TopicOrders = "orderflow.orders.v1"

// Producer is this service's envelope producer value.
const Producer = "order-orchestrator"

// Event types this service produces.
const (
	TypeOrderCreated   = "OrderCreated"
	TypeOrderConfirmed = "OrderConfirmed"
	TypeOrderCancelled = "OrderCancelled"
)

// Envelope is the contract envelope. Every field is required.
type Envelope struct {
	EventID       string `json:"eventId"`
	Type          string `json:"type"`
	Version       int    `json:"version"`
	OccurredAt    string `json:"occurredAt"`
	OrderID       string `json:"orderId"`
	CorrelationID string `json:"correlationId"`
	CausationID   string `json:"causationId"`
	Producer      string `json:"producer"`
	Data          any    `json:"data"`
}

// Meta is what every envelope needs besides its data.
type Meta struct {
	EventID       string
	OrderID       string
	CorrelationID string
	// CausationID: the request's correlationId for HTTP-caused events, the
	// causing eventId for event-caused events (contracts/events.md).
	CausationID string
	// OccurredAt is the database clock of the transaction that made the state
	// change: Postgres now(), i.e. the transaction START time, not its commit
	// time (no clock gives the commit time). Close enough for ordering by humans;
	// consumers order by partition offset, never by this field.
	OccurredAt time.Time
}

// Item is one order line in event data: sku and quantity, no price.
type Item struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

// OrderCreatedData is OrderCreated v1 data.
type OrderCreatedData struct {
	CustomerID string `json:"customerId"`
	Items      []Item `json:"items"`
	TotalMinor int64  `json:"totalMinor"`
	Currency   string `json:"currency"`
}

// OrderCancelledData is OrderCancelled v1 data.
type OrderCancelledData struct {
	Reason string `json:"reason"`
}

// emptyData marshals to {} (OrderConfirmed). A nil map or struct pointer
// would marshal to null, which the schema rejects.
type emptyData struct{}

func envelope(m Meta, typ string, data any) Envelope {
	return Envelope{
		EventID:       m.EventID,
		Type:          typ,
		Version:       1,
		OccurredAt:    Timestamp(m.OccurredAt),
		OrderID:       m.OrderID,
		CorrelationID: m.CorrelationID,
		CausationID:   m.CausationID,
		Producer:      Producer,
		Data:          data,
	}
}

// OrderCreated v1.
func OrderCreated(m Meta, d OrderCreatedData) Envelope { return envelope(m, TypeOrderCreated, d) }

// OrderConfirmed v1, data {}.
func OrderConfirmed(m Meta) Envelope { return envelope(m, TypeOrderConfirmed, emptyData{}) }

// OrderCancelled v1.
func OrderCancelled(m Meta, reason string) Envelope {
	return envelope(m, TypeOrderCancelled, OrderCancelledData{Reason: reason})
}

// Marshal returns the exact bytes the relay will publish.
func (e Envelope) Marshal() ([]byte, error) {
	b, err := json.Marshal(e)
	if err != nil {
		return nil, fmt.Errorf("marshal %s envelope: %w", e.Type, err)
	}
	return b, nil
}

// Timestamp is ISO-8601 UTC, millisecond precision, Z suffix (the schema
// requires the Z).
func Timestamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }
