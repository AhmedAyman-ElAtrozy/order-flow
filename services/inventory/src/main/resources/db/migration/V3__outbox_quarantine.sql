-- Task 28: relay quarantine (ADR-046), the same columns as the Orchestrator's outbox.
-- A row whose send keeps failing while the broker is reachable is set aside after
-- INVENTORY_RELAY_POISON_THRESHOLD counted failures; later rows of the same order (msg_key)
-- are held back until it is released (scripts/outbox.ps1 release <seq>).
ALTER TABLE outbox
    ADD COLUMN failure_count  int         NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    ADD COLUMN quarantined_at timestamptz NULL;
CREATE INDEX outbox_quarantined_key_idx ON outbox (msg_key, seq) WHERE quarantined_at IS NOT NULL;
