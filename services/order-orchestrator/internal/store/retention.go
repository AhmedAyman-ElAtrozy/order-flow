package store

import (
	"context"
	"fmt"
	"time"
)

// Retention (Task 28, ADR-048). ONE rule:
//   - published outbox rows are deleted once published_at is older than the outbox retention;
//     an UNPUBLISHED or QUARANTINED row is never deleted (the WHERE clause cannot select it);
//   - inbox rows (processed_events, callback_inbox) are deleted once older than the inbox
//     retention, which config requires to be at least twice the Kafka topic retention, so a
//     record still on a topic always finds its inbox row (a redelivery stays a no-op).
// Each call deletes at most limit rows in one short statement, oldest first.

// PruneOutbox deletes up to limit published outbox rows published before now-olderThan.
func (s *Store) PruneOutbox(ctx context.Context, olderThan time.Duration, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM outbox WHERE seq IN (
			SELECT seq FROM outbox
			 WHERE published_at IS NOT NULL AND quarantined_at IS NULL
			   AND published_at < now() - make_interval(secs => $1)
			 ORDER BY published_at LIMIT $2)`, olderThan.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("prune outbox: %w", err)
	}
	return tag.RowsAffected(), nil
}

// PruneProcessedEvents deletes up to limit inbox rows processed before now-olderThan.
func (s *Store) PruneProcessedEvents(ctx context.Context, olderThan time.Duration, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM processed_events WHERE event_id IN (
			SELECT event_id FROM processed_events
			 WHERE processed_at < now() - make_interval(secs => $1)
			 ORDER BY processed_at LIMIT $2)`, olderThan.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("prune processed_events: %w", err)
	}
	return tag.RowsAffected(), nil
}

// PruneCallbackInbox deletes up to limit callback_inbox rows received before now-olderThan.
func (s *Store) PruneCallbackInbox(ctx context.Context, olderThan time.Duration, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM callback_inbox WHERE provider_event_id IN (
			SELECT provider_event_id FROM callback_inbox
			 WHERE received_at < now() - make_interval(secs => $1)
			 ORDER BY received_at LIMIT $2)`, olderThan.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("prune callback_inbox: %w", err)
	}
	return tag.RowsAffected(), nil
}
