-- Inventory schema, applied by Flyway at startup as inventory_svc (owner of
-- schema "inventory"). Unqualified names resolve to "inventory" through
-- Flyway's default-schema. Append-only: never edit an applied migration.

-- One row per SKU. available >= 0 is the last line of defence against
-- overselling: even a buggy UPDATE cannot drive stock negative.
CREATE TABLE stock (
    sku        text        PRIMARY KEY CHECK (sku ~ '^[A-Z0-9][A-Z0-9-]{1,63}$'),
    available  integer     NOT NULL CHECK (available >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- At most one reservation per order: UNIQUE(order_id) makes a second
-- reserve attempt for the same order a no-op (ON CONFLICT DO NOTHING).
CREATE TABLE reservations (
    id         uuid        PRIMARY KEY,
    order_id   uuid        NOT NULL UNIQUE,
    status     text        NOT NULL CHECK (status IN ('RESERVED', 'COMMITTED', 'RELEASED')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE reservation_items (
    reservation_id uuid    NOT NULL REFERENCES reservations (id),
    sku            text    NOT NULL REFERENCES stock (sku),
    quantity       integer NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (reservation_id, sku)
);

-- Inbox: the eventId of every event this service has applied (rule 3).
CREATE TABLE processed_events (
    event_id     uuid        PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);

-- Transactional outbox (rule 2). payload is json, NOT jsonb: json keeps the
-- exact bytes that were serialized, so what the relay publishes is what was
-- written. msg_key is the orderId (rule 8), so the relay never parses payload.
CREATE TABLE outbox (
    seq          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     uuid        NOT NULL UNIQUE,
    topic        text        NOT NULL CHECK (topic IN ('orderflow.inventory.v1')),
    msg_key      text        NOT NULL,
    event_type   text        NOT NULL CHECK (event_type IN ('InventoryReserved', 'InventoryRejected', 'InventoryReleased')),
    payload      json        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz NULL
);

-- The relay's only query is "unpublished rows in seq order"; this partial
-- index holds just those rows, so it stays small however big outbox grows.
CREATE INDEX outbox_unpublished_seq_idx ON outbox (seq) WHERE published_at IS NULL;
