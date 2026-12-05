-- Task 23: GET /admin/exceptions reads open payment orders (orders_open_payment_idx,
-- 00001) and attempts with an alert. This partial index keeps the alert side small.

-- +goose Up
CREATE INDEX payment_attempts_alert_idx ON payment_attempts (updated_at) WHERE alert IS NOT NULL;

-- +goose Down
DROP INDEX payment_attempts_alert_idx;
