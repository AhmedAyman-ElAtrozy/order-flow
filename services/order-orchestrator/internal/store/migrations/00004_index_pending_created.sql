-- The expiry worker's only query (Task 16): the oldest PENDING orders.
-- A partial index holds just the PENDING rows, so it stays small however many
-- finished orders the table accumulates.

-- +goose Up
CREATE INDEX orders_pending_created_idx ON orders (created_at) WHERE status = 'PENDING';

-- +goose Down
DROP INDEX orders_pending_created_idx;
