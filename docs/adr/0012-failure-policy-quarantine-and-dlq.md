# 0012. Failure policy: transient retries forever, permanent goes aside

- **Status:** accepted
- **Decision log:** [ADR-012](../decisions.md), [ADR-045](../decisions.md), [ADR-046](../decisions.md), [ADR-047](../decisions.md), [ADR-050](../decisions.md); [docs/failure-policy.md](../failure-policy.md).

## Context

Retrying everything forever lets one bad record stop a whole partition, or one bad outbox row stop a whole relay. Giving up on everything loses events during an ordinary outage.

## Decision

- **Consumers classify each failure:**
  - **transient** (the database or the broker unavailable, a deadlock): retried forever, offset not committed;
  - **permanent** (bad data, a bug): 5 attempts, then the record is copied unchanged to `<topic>.dlq` with `x-dlq-*` headers, and the offset is committed.
- **Outbox relays quarantine** a row whose send keeps failing with a **permanent** Kafka error (record too large, invalid topic, authorization) while a broker answers:
  - after 10 counted failures the row is set aside, and its order's later rows are held back, so order is kept;
  - retriable errors, timeouts, network errors and anything unknown are **never** counted (ADR-050).
- **A human decides:**
  - `scripts/dlq.ps1` replays a DLQ record to its original topic and partition;
  - `scripts/outbox.ps1 release` releases a quarantined row.

## Consequences

- **Good:** an outage never sets anything aside; a truly bad record no longer blocks everyone else.
- **Cost:** a DLQ'd event leaves its order waiting until a human acts. Invariant I9 and the alerts list those orders.

## Links

- **Code:**
  - [internal/consumer/classify.go](../../services/order-orchestrator/internal/consumer/classify.go);
  - [internal/relay/classify.go](../../services/order-orchestrator/internal/relay/classify.go);
  - [SendFailureClassifier.java](../../services/inventory/src/main/java/com/orderflow/inventory/messaging/out/SendFailureClassifier.java);
  - [internal/dlqtool/dlqtool.go](../../services/order-orchestrator/internal/dlqtool/dlqtool.go).
- **Tests:**
  - `TestRetriableErrorsWithABrokerAnsweringAreNeverCountedTowardQuarantine` and `TestOversizedRecordIsQuarantinedByTheRealClientWhileOtherOrdersFlow` ([relay_quarantine_test.go](../../services/order-orchestrator/internal/relay/relay_quarantine_test.go));
  - [PermanentFailureTest.java](../../services/inventory/src/test/java/com/orderflow/inventory/messaging/PermanentFailureTest.java).
