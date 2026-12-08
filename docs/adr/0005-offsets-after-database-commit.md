# 0005. Kafka offsets are committed only after the database commit

- **Status:** accepted
- **Decision log:** [ADR-030](../decisions.md) (Inventory consumer), [ADR-032](../decisions.md) (Orchestrator consumer), [ADR-045](../decisions.md) (failure classes); rule 4.

## Context

With auto-commit, the offset can move past a record whose effect was never committed, for example after a crash or a database outage. That record is then lost.

## Decision

- **Manual commits only.** A consumer commits a record's offset after its database transaction has committed: Inventory with `ack.acknowledge()` last, AckMode MANUAL_IMMEDIATE; the Orchestrator with `CommitRecords` after `ProcessEvent`.
- **A transient failure** (the database down) is retried forever with back-off, and its offset is never committed.
- **A permanent failure** is retried 5 times, then copied unchanged to `<topic>.dlq`. Only after the DLQ acks is the offset committed.

## Consequences

- **Good:** a record is never skipped. A crash between the database commit and the offset commit just redelivers the record, and the inbox drops it ([0004](0004-inbox-and-idempotent-consumers.md)).
- **Cost:** a partition stalls while its head record cannot be processed. The `ConsumerRetriesGrowing` alert covers that.

## Links

- **Code:**
  - [internal/consumer/consumer.go](../../services/order-orchestrator/internal/consumer/consumer.go);
  - [OrdersEventListener.java](../../services/inventory/src/main/java/com/orderflow/inventory/messaging/in/OrdersEventListener.java).
- **Tests:**
  - `TestCrashAfterDBCommitRedeliversAndTheInboxMakesItANoOp` and `TestDatabaseOutageRetriesWithoutCommittingAndLosesNothing` ([consumer_test.go](../../services/order-orchestrator/internal/consumer/consumer_test.go));
  - [FailAfterCommitTest.java](../../services/inventory/src/test/java/com/orderflow/inventory/messaging/FailAfterCommitTest.java);
  - [DatabaseOutageTest.java](../../services/inventory/src/test/java/com/orderflow/inventory/messaging/DatabaseOutageTest.java).
