-- Orders schema, owned by orders_svc. Tables are unqualified: the role's
-- search_path is "orders" (db/init.sql) and the pool sets it explicitly too.
--
-- The CHECK constraints repeat the contract (contracts/schemas) on purpose:
-- if application code ever has a bug, the database refuses the bad row
-- instead of storing it.

-- +goose Up
CREATE TABLE orders (
    id               uuid        PRIMARY KEY,
    customer_id      uuid        NOT NULL,
    status           text        NOT NULL CHECK (status IN (
                         'PENDING', 'STOCK_RESERVED', 'REJECTED_OUT_OF_STOCK',
                         'PAYMENT_PENDING', 'PAYMENT_UNKNOWN', 'CONFIRMED', 'CANCELLED')),
    status_reason    text        NULL CHECK (status_reason IN (
                         'CUSTOMER', 'EXPIRED', 'PAYMENT_FAILED', 'OPS',
                         'OUT_OF_STOCK', 'UNKNOWN_SKU', 'INVALID_QUANTITY')),
    total_minor      bigint      NOT NULL CHECK (total_minor > 0 AND total_minor <= 9007199254740991),
    currency         char(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    cancel_requested boolean     NOT NULL DEFAULT false,
    exception        text        NULL CHECK (exception IN ('CANCEL_AFTER_CHARGE')),
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now()
);

-- "My orders" and admin exception listings.
CREATE INDEX orders_customer_created_idx ON orders (customer_id, created_at DESC);
CREATE INDEX orders_open_payment_idx ON orders (status)
    WHERE status IN ('PAYMENT_PENDING', 'PAYMENT_UNKNOWN') OR exception IS NOT NULL;

CREATE TABLE order_items (
    order_id         uuid    NOT NULL REFERENCES orders (id),
    line_no          integer NOT NULL CHECK (line_no BETWEEN 1 AND 50),
    sku              text    NOT NULL CHECK (sku ~ '^[A-Z0-9][A-Z0-9-]{1,63}$'),
    quantity         integer NOT NULL CHECK (quantity BETWEEN 1 AND 1000),
    unit_price_minor bigint  NOT NULL CHECK (unit_price_minor > 0),
    PRIMARY KEY (order_id, line_no),
    UNIQUE (order_id, sku)
);

CREATE TABLE order_history (
    id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id       uuid        NOT NULL REFERENCES orders (id),
    from_status    text        NULL,
    to_status      text        NOT NULL,
    "trigger"      text        NOT NULL CHECK ("trigger" IN (
                       'OrderCreated', 'InventoryReserved', 'InventoryRejected',
                       'PaymentInitiated', 'PaymentConfirmed', 'PaymentFailed',
                       'PaymentTimedOut', 'CancelRequested', 'ExpiryElapsed')),
    reason         text        NULL,
    correlation_id uuid        NOT NULL,
    -- clock_timestamp(), not now(): now() is the transaction start time, so
    -- several entries written in one transaction would tie.
    at             timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX order_history_order_idx ON order_history (order_id, id);

-- Idempotent intake (rule 10). The UNIQUE constraint is what makes 20
-- concurrent identical requests produce one order: every INSERT ... ON
-- CONFLICT after the first waits for the first transaction, then sees the
-- conflict. The FK is DEFERRABLE INITIALLY DEFERRED so this row can be
-- inserted FIRST in the transaction (claiming the key before any other work)
-- and the order row after it; the FK is checked at COMMIT.
CREATE TABLE idempotency (
    customer_id  uuid        NOT NULL,
    idem_key     text        NOT NULL CHECK (idem_key ~ '^[A-Za-z0-9_-]{1,128}$'),
    request_hash bytea       NOT NULL CHECK (octet_length(request_hash) = 32),
    order_id     uuid        NOT NULL UNIQUE
                             REFERENCES orders (id) DEFERRABLE INITIALLY DEFERRED,
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT idempotency_customer_key_uq UNIQUE (customer_id, idem_key)
);

-- +goose Down
DROP TABLE idempotency;
DROP TABLE order_history;
DROP TABLE order_items;
DROP TABLE orders;
