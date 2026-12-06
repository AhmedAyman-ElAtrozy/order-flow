# Kafka topics

Kafka carries **order and inventory events only**. Payment is HTTP plus a signed callback and never goes on Kafka. No other topics exist (rule 18). Topics are created by `scripts/create-topics.ps1`, and broker auto-create is off.

| Topic | Producer | Consumer (group id, env-overridable) | Events |
|---|---|---|---|
| `orderflow.orders.v1` | order-orchestrator (outbox relay) | inventory (`inventory-orders`) | OrderCreated, OrderConfirmed, OrderCancelled |
| `orderflow.inventory.v1` | inventory (outbox relay) | order-orchestrator (`orchestrator-inventory`) | InventoryReserved, InventoryRejected, InventoryReleased |
| `orderflow.orders.v1.dlq` | inventory (its consumer of `orderflow.orders.v1`) | none automated; read by ops | poison messages from `orderflow.orders.v1` |
| `orderflow.inventory.v1.dlq` | order-orchestrator (its consumer of `orderflow.inventory.v1`) | none automated; read by ops | poison messages from `orderflow.inventory.v1` |

The `.v1` in a topic name is the version of the **envelope**, not of an event. Event shapes are versioned inside the envelope (`version`), so they evolve without a new topic. Only an envelope change that every consumer would break on (e.g. renaming `eventId`) would need a `.v2` topic.

## Settings

| Setting | Value | Status |
|---|---|---|
| Partitions | 3 | proposed (ADR-007: never altered on an existing topic) |
| Replication factor | 1 | single dev broker (ADR-002) |
| Retention | broker default (7 days) | |
| Cleanup policy | `delete` | |

## Message format

| Part | Content |
|---|---|
| Key | `orderId` as a UTF-8 string (the canonical UUID). **Never another key** (rule 8): same key means same partition, so all events of one order are consumed in order |
| Value | UTF-8 JSON, one envelope (see [events.md](events.md)) |
| Headers | none required on the main topics. Consumers must not depend on headers for meaning: everything needed is in the envelope |

## Producing

- Only the outbox relay produces to `orderflow.orders.v1` and `orderflow.inventory.v1`: one leader, `seq` order, synchronous send, `published_at` set after the broker ack (rules 2 and 7).
- **Quarantine (both outboxes, ADR-046).** Two columns:
  - `failure_count int NOT NULL DEFAULT 0`: send failures counted while a broker answered a ping. An outage counts nothing.
  - `quarantined_at timestamptz NULL`: set when `failure_count` reaches `RELAY_QUARANTINE_AFTER` (Orchestrator) or `INVENTORY_RELAY_POISON_THRESHOLD` (Inventory), default 10.

  The relay does not send a quarantined row, nor any later row (`seq`) with the same key, until a human releases it with `scripts/outbox.ps1 release`, which clears both columns. Per-key order is therefore unchanged. A quarantined or unpublished row is never deleted by retention.
- Producer settings: `acks=all`, idempotent producer enabled, synchronous send (one in flight at a time).

## Consuming

1. Manual offset commit only, after the database transaction commits (rule 4).
2. Each handler runs in one transaction that first inserts `eventId` into `processed_events`. If that row already exists, the event is a duplicate: commit the offset and do nothing else (rule 3).
3. **Unknown `type`, or a known `type` with an unknown `version`:** skip. Commit the offset, write nothing, log at `warn` with `eventId`, `type`, `version`, `orderId`, `correlationId`. This is not an error and not a DLQ case. See [events.md](events.md#unknown-event-types).
4. Transient failures (database down, timeout) are **retried**, not dead-lettered. The offset is not committed, so the message is read again.

## Dead-letter topics (DLQ)

A message is **poison** when retrying can never make it succeed:

- the value is not valid JSON or not valid UTF-8,
- the envelope fails `envelope.schema.json`,
- the type and version are known but the event fails its schema,
- the handler fails with a permanent error (for example a domain invariant violation) after the retry limit: `CONSUMER_PERMANENT_MAX_ATTEMPTS` (Orchestrator) or `INVENTORY_PERMANENT_MAX_ATTEMPTS` (Inventory), default 5, back-off from 500 ms doubling. A **transient** infrastructure failure (database or Kafka unreachable, timeout, deadlock, serialization failure, exhausted pool) is never poison: it is retried forever and never committed (docs/failure-policy.md, ADR-045).

For a poison message the consumer:

1. produces it to `<source topic>.dlq` **synchronously**, with the **original key and the original value bytes unchanged**, plus these headers:

   | Header | Value |
   |---|---|
   | `x-dlq-reason` | short machine-readable reason, e.g. `ENVELOPE_INVALID`, `DATA_INVALID`, `NOT_JSON`, `HANDLER_FAILED` |
   | `x-dlq-error` | one-line error message (no stack trace, no secrets) |
   | `x-original-topic` | source topic |
   | `x-original-partition` | source partition (decimal string) |
   | `x-original-offset` | source offset (decimal string) |
   | `x-dlq-consumer` | consumer group that dead-lettered it |
   | `x-dlq-at` | UTC timestamp |
   | `x-dlq-attempts` | how many times the record was tried before it was dead-lettered (decimal string): `1` for an envelope or data problem (dead-lettered at once), the retry limit for `HANDLER_FAILED` |

2. waits for the broker ack, **then** commits the source offset. If the DLQ send fails, the offset is not committed and the message is read again.

This is the only direct Kafka publish allowed from a consumer handler (exception to rule 2): forwarding a poison message changes no state, so there is nothing for an outbox to keep consistent with.

A DLQ message is never consumed automatically. It is an exception for a human to inspect and replay with `scripts/dlq.ps1` (docs/runbook.md).
