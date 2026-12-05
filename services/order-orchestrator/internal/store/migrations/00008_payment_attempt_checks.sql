-- Task 22: reconciliation bookkeeping on payment_attempts.
--   checks               GET /payments/{attemptId} calls made for this attempt (back-off exponent)
--   last_checked_at      when the last check was claimed
--   checks_window_start  start of the current one-hour window
--   checks_in_window     checks claimed in that window (bounded per hour; never "given up")

-- +goose Up
ALTER TABLE payment_attempts
    ADD COLUMN checks              integer     NOT NULL DEFAULT 0 CHECK (checks >= 0),
    ADD COLUMN last_checked_at     timestamptz NULL,
    ADD COLUMN checks_window_start timestamptz NULL,
    ADD COLUMN checks_in_window    integer     NOT NULL DEFAULT 0 CHECK (checks_in_window >= 0);

-- +goose Down
ALTER TABLE payment_attempts
    DROP COLUMN checks_in_window,
    DROP COLUMN checks_window_start,
    DROP COLUMN last_checked_at,
    DROP COLUMN checks;
