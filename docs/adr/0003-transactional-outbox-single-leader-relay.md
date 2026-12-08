# 0003. Transactional outbox and a single-leader relay

- **Status:** accepted
- **Decision log:** [ADR-020](../decisions.md), [ADR-031](../decisions.md), [ADR-044](../decisions.md); rules 2 and 7.

## Context

"Update the database, then publish to Kafka" loses the event if the process dies between the two. "Publish, then update" announces something that may never be committed.

## Decision

- **The state change and the event that announces it are written in ONE database transaction:** the event goes to an `outbox` table.
- **A relay publishes outbox rows in `seq` order,** with a synchronous send (acks=all, idempotent producer), and marks `published_at` only after the broker ack.
- **Exactly one relay instance publishes:**
  - it holds `pg_try_advisory_lock` on a dedicated database session, and every outbox read and update runs on that session;
  - if the session dies, the lock is released and the next statement fails, so the instance steps down instead of publishing as a ghost leader.
- **Each send has a deadline** (30 s). A timeout leaves the row unpublished and it is sent again.

## Consequences

- **Good:** no event is lost and no event announces an uncommitted change. Per-order order holds: one relay, `seq` order, key = orderId.
- **Cost:** at-least-once delivery. A crash between the ack and the mark sends the row twice, so every consumer must deduplicate ([0004](0004-inbox-and-idempotent-consumers.md)).

## Links

- **Code:**
  - [internal/relay/relay.go](../../services/order-orchestrator/internal/relay/relay.go) (`pg_try_advisory_lock`);
  - [OutboxRelay.java](../../services/inventory/src/main/java/com/orderflow/inventory/messaging/out/OutboxRelay.java).
- **Tests:**
  - `TestOrderAndOutboxCommitTogether` ([outbox_test.go](../../services/order-orchestrator/internal/store/outbox_test.go));
  - `TestOnlyOneRelayPublishes` and `TestRelayCrashLosesNothingAndKeepsPerOrderOrder` ([relay_test.go](../../services/order-orchestrator/internal/relay/relay_test.go));
  - `TestTimedOutSendLeavesTheRowUnpublishedAndRetriesIt` ([relay_timeout_test.go](../../services/order-orchestrator/internal/relay/relay_timeout_test.go)).
