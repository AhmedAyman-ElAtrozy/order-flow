-- Task 28: relay quarantine (ADR-046). A row whose send keeps failing while the broker is
-- reachable is set aside after RELAY_QUARANTINE_AFTER counted failures, so it no longer stops
-- the relay for every order. Rows with the same msg_key and a higher seq are held back until
-- it is released (scripts/outbox.ps1 release <seq>), so per-order ordering never breaks.

-- +goose Up
ALTER TABLE outbox
    ADD COLUMN failure_count  int         NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    ADD COLUMN quarantined_at timestamptz NULL;
-- The relay's "is an earlier row of this order quarantined?" check reads only these rows.
CREATE INDEX outbox_quarantined_key_idx ON outbox (msg_key, seq) WHERE quarantined_at IS NOT NULL;

-- +goose Down
DROP INDEX outbox_quarantined_key_idx;
ALTER TABLE outbox DROP COLUMN quarantined_at, DROP COLUMN failure_count;
