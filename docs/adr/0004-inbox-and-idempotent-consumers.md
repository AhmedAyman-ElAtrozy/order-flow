# 0004. Inbox first: every consumer is idempotent

- **Status:** accepted
- **Decision log:** [ADR-028](../decisions.md), [ADR-032](../decisions.md), [ADR-038](../decisions.md) (the callback inbox); rule 3.

## Context

The outbox delivers at least once ([0003](0003-transactional-outbox-single-leader-relay.md)), a consumer can crash after its database commit, and a replay re-delivers old records. Applying an event twice would reserve stock twice or confirm a payment twice.

## Decision

- **Each consumer first inserts the event's `eventId` into `processed_events`,** in the same transaction as the effect: `INSERT ... ON CONFLICT (event_id) DO NOTHING`.
- If the insert changes nothing, the event was already applied: the consumer skips it and commits the offset.
- **Payment callbacks** are deduplicated the same way, by `providerEventId` in `callback_inbox`.
- **An unknown event type** is skipped without an inbox row, so a later version can still process it.

## Consequences

- **Good:** redelivery, crash-after-commit and replay are all no-ops.
- **Cost:**
  - the inbox grows; it is pruned after at least twice the topic retention ([0014](0014-retention-and-replay-safety.md));
  - older replays are stopped by the status guards instead.

## Links

- **Code:**
  - [internal/store/inbox.go](../../services/order-orchestrator/internal/store/inbox.go) (`INSERT INTO processed_events ... ON CONFLICT`);
  - Inventory handlers in [services/inventory/src/main/java/com/orderflow/inventory/domain/](../../services/inventory/src/main/java/com/orderflow/inventory/domain/).
- **Tests:**
  - `TestCrashAfterDBCommitRedeliversAndTheInboxMakesItANoOp` and `TestDuplicateStaleAndOutOfOrderResultsChangeNothing` ([consumer_test.go](../../services/order-orchestrator/internal/consumer/consumer_test.go));
  - `TestSameProviderEventTwentyTimesTransitionsOnce` ([callback_test.go](../../services/order-orchestrator/internal/callback/callback_test.go));
  - `duplicateEventIdIsANoOp` ([HandlersTest.java](../../services/inventory/src/test/java/com/orderflow/inventory/domain/HandlersTest.java)).
