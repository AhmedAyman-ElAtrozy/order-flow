-- Task 20: one payment attempt per order (ADR-037). The row is written with
-- status INITIATING in the same transaction that moves the order to
-- PAYMENT_PENDING, BEFORE the adapter is called (rule 11), and the same
-- attempt_id is reused on every call for the order.
--
--   tries          adapter calls made for this attempt (POST, later GET)
--   next_check_at  when a worker may look at it again: resume a stuck
--                  INITIATING (Task 20), check a PENDING/UNKNOWN (Task 22)
--   alert          why a human must look (GET /admin/exceptions, Task 23):
--                  ADAPTER_REJECTED = the adapter answered 4xx (a bug or a
--                  misconfiguration, never a decline)

-- +goose Up
CREATE TABLE payment_attempts (
    attempt_id    uuid        PRIMARY KEY,
    order_id      uuid        NOT NULL UNIQUE REFERENCES orders (id),
    status        text        NOT NULL CHECK (status IN ('INITIATING', 'PENDING', 'CONFIRMED', 'FAILED', 'UNKNOWN')),
    amount_minor  bigint      NOT NULL CHECK (amount_minor > 0 AND amount_minor <= 9007199254740991),
    currency      char(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    tries         integer     NOT NULL DEFAULT 0 CHECK (tries >= 0),
    last_error    text        NULL,
    alert         text        NULL CHECK (alert IN ('ADAPTER_REJECTED')),
    next_check_at timestamptz NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

-- Workers look for due, unfinished attempts only.
CREATE INDEX payment_attempts_due_idx ON payment_attempts (next_check_at)
    WHERE status IN ('INITIATING', 'PENDING', 'UNKNOWN');

-- The initiator looks for STOCK_RESERVED orders without an attempt.
CREATE INDEX orders_stock_reserved_idx ON orders (updated_at) WHERE status = 'STOCK_RESERVED';

-- +goose Down
DROP INDEX orders_stock_reserved_idx;
DROP TABLE payment_attempts;
