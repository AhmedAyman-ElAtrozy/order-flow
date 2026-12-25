# 0014. Retention, and why a replay stays safe after pruning

- **Status:** accepted
- **Decision log:** [ADR-048](../decisions.md).

## Context

Outboxes and inboxes grow forever unless pruned. Pruning an inbox row too early would let a replay apply an old event again.

## Decision

- **Topic retention:** every topic keeps records for 7 days (`retention.ms`, set by `kafka-init` or `create-topics.ps1`).
- **Outbox:** only **published** outbox rows older than 7 days are deleted; an unpublished or quarantined row never is.
- **Inbox:** rows (`processed_events`, `callback_inbox`) are deleted after 14 days, **at least twice the topic retention**. A service refuses to start otherwise.
- **The replay-safety rule:** a replay of an event whose inbox row is gone is stopped by the status guards. The order has moved on, so the guarded transition ignores the stale event; Inventory's `UNIQUE(order_id)` and status-guarded release do the same.
  > Correction (2026-12-24): two cases were missed. An OrderCreated replayed from the DLQ after its order's cancel reserved stock that nobody released (D-82, fixed: the cancel now leaves a tombstone row). An InventoryReleased replayed after the prune adds a duplicate CANCELLED -> CANCELLED history row (D-83, open; state and stock unchanged). Details: ADR-048 in the [decision log](../decisions.md).

## Consequences

- **Good:** the tables stay bounded, and a replay is harmless whether the inbox row is still there or not.
- **Cost:** two retention numbers must stay consistent; the startup check enforces it.

## Links

- **Code:**
  - [internal/store/retention.go](../../services/order-orchestrator/internal/store/retention.go);
  - [internal/workers/retention/retention.go](../../services/order-orchestrator/internal/workers/retention/retention.go).
- **Tests:**
  - `TestRetentionDeletesOnlyOldPublishedOutboxRowsAndOldInboxRows` ([retention_test.go](../../services/order-orchestrator/internal/store/retention_test.go));
  - `TestRetentionConfigKeepsTheInboxTwiceTheTopicRetention`;
  - `TestReplayAfterTheInboxRowWasPrunedChangesNothing` ([consumer_test.go](../../services/order-orchestrator/internal/consumer/consumer_test.go));
  - [ReplayAfterPruneTest.java](../../services/inventory/src/test/java/com/orderflow/inventory/messaging/ReplayAfterPruneTest.java).
