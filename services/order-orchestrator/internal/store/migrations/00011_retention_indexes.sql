-- Task 28: retention (ADR-048). The pruning deletes read these indexes, in small batches.

-- +goose Up
CREATE INDEX outbox_published_at_idx ON outbox (published_at) WHERE published_at IS NOT NULL;
CREATE INDEX processed_events_processed_at_idx ON processed_events (processed_at);
CREATE INDEX callback_inbox_received_at_idx ON callback_inbox (received_at);

-- +goose Down
DROP INDEX callback_inbox_received_at_idx;
DROP INDEX processed_events_processed_at_idx;
DROP INDEX outbox_published_at_idx;
