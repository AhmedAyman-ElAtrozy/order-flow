-- Inbox for the orderflow.inventory.v1 consumer (rule 3, Task 15).
-- A consumed event's id is inserted FIRST, in the same transaction as its
-- effect (state change, history, outbox). A conflict means "already applied":
-- the consumer commits the offset and does nothing else.

-- +goose Up
CREATE TABLE processed_events (
    event_id     uuid        PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE processed_events;
