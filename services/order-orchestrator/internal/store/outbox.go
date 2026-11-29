package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/events"
)

// insertOutbox writes one event to the outbox inside tx. It never talks to
// Kafka: the relay publishes the row after this transaction commits, so an
// event exists if and only if the state change it announces exists.
func insertOutbox(ctx context.Context, tx pgx.Tx, e events.Envelope) error {
	payload, err := e.Marshal()
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (event_id, topic, msg_key, event_type, payload)
		VALUES ($1, $2, $3, $4, $5)`,
		e.EventID, events.TopicOrders, e.OrderID, e.Type, string(payload))
	if err != nil {
		return fmt.Errorf("insert %s into outbox: %w", e.Type, err)
	}
	return nil
}

// beforeCommit runs s.beforeCommitHook (tests only) as the last statement of
// a write transaction, to prove that everything before it rolls back together.
func (s *Store) beforeCommit(ctx context.Context, tx pgx.Tx) error {
	if s.beforeCommitHook == nil {
		return nil
	}
	return s.beforeCommitHook(ctx, tx)
}
