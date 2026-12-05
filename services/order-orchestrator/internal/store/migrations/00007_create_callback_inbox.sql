-- Task 21: signed payment callbacks (rule 12). callback_inbox deduplicates by
-- the provider's event id: the INSERT ... ON CONFLICT DO NOTHING is the first
-- write of the callback's transaction, so a callback delivered twice (or 20 times
-- concurrently) changes the order once.
--
-- payment_attempts.alert gains CALLBACK_CONTRADICTION: a callback said the
-- opposite of an outcome already stored (FAILED after CONFIRMED or the reverse).
-- Nothing is flipped; the order is listed for a human (Task 23).

-- +goose Up
CREATE TABLE callback_inbox (
    provider_event_id uuid        PRIMARY KEY,
    attempt_id        uuid        NOT NULL,
    order_id          uuid        NOT NULL,
    status            text        NOT NULL CHECK (status IN ('CONFIRMED', 'FAILED')),
    result            text        NOT NULL CHECK (result IN ('APPLIED', 'STALE', 'CONTRADICTION')),
    received_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX callback_inbox_attempt_idx ON callback_inbox (attempt_id);

ALTER TABLE payment_attempts DROP CONSTRAINT payment_attempts_alert_check;
ALTER TABLE payment_attempts ADD CONSTRAINT payment_attempts_alert_check
    CHECK (alert IN ('ADAPTER_REJECTED', 'CALLBACK_CONTRADICTION'));

-- +goose Down
ALTER TABLE payment_attempts DROP CONSTRAINT payment_attempts_alert_check;
ALTER TABLE payment_attempts ADD CONSTRAINT payment_attempts_alert_check
    CHECK (alert IN ('ADAPTER_REJECTED'));
DROP TABLE callback_inbox;
