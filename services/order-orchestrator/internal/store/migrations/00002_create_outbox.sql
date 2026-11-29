-- Transactional outbox (rule 2). A state change and the event announcing it
-- are inserted in ONE transaction; the relay publishes rows later, in seq
-- order, and sets published_at only after the broker ack (rule 7).

-- +goose Up
CREATE TABLE outbox (
    -- Publish order. For one order, seq order equals commit order: every
    -- transaction that writes an order's event first locks that order's row
    -- (INSERT or the compare-and-set UPDATE), so two transactions for the
    -- same order can never take seq values out of commit order.
    seq          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     uuid        NOT NULL UNIQUE,
    topic        text        NOT NULL CHECK (topic IN ('orderflow.orders.v1')),
    -- Kafka key = orderId (rule 8). Stored, not derived, so the relay never
    -- has to parse the payload.
    msg_key      text        NOT NULL,
    event_type   text        NOT NULL CHECK (event_type IN ('OrderCreated', 'OrderConfirmed', 'OrderCancelled')),
    -- json (not jsonb) keeps the exact bytes we serialized; jsonb would
    -- reorder keys.
    payload      json        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz NULL
);

-- The relay's only query: the oldest unpublished rows.
CREATE INDEX outbox_unpublished_idx ON outbox (seq) WHERE published_at IS NULL;
CREATE INDEX outbox_msg_key_idx ON outbox (msg_key);

-- +goose Down
DROP TABLE outbox;
