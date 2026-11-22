# Events

Every message on `orderflow.orders.v1` and `orderflow.inventory.v1` is one JSON **envelope**. Schemas: [`schemas/envelope.schema.json`](schemas/envelope.schema.json), with one schema per event in [`schemas/events/`](schemas/events/).

## Envelope

| Field | Type | Rule |
|---|---|---|
| `eventId` | UUID | Unique per event. Consumers deduplicate on it (`processed_events`) |
| `type` | string | Event type, PascalCase past tense, e.g. `OrderCreated` |
| `version` | integer >= 1 | Version of this type's `data` shape. Starts at 1 |
| `occurredAt` | ISO-8601 UTC, must end in `Z` | When the state change committed, e.g. `2026-11-22T10:15:30.123Z` |
| `orderId` | UUID | The order the event is about. Also the Kafka key |
| `correlationId` | UUID | The business flow (see below) |
| `causationId` | UUID | The direct cause (see below) |
| `producer` | `order-orchestrator` \| `inventory` | Writer of the event. Order* events come only from `order-orchestrator` and Inventory* events only from `inventory`. The schemas enforce this |
| `data` | object | Event-specific payload, defined per event below |

All nine fields are required. In each event schema the top level is closed: an extra or misspelled field (`orderID`) is a contract violation.

## correlationId vs causationId

- **correlationId** answers "which flow is this part of?". The gateway generates it for each HTTP request (header `X-Correlation-Id`). It is copied **unchanged** onto every event and log line that follows from that request, across all services. To see a whole flow, filter on one correlationId.
- **causationId** answers "what directly caused this event?". It holds:
  - for an **HTTP-caused** event (OrderCreated from `POST /orders`, OrderCancelled from `POST /orders/{id}/cancel`): the **request's correlationId**.
  - for an **event-caused** event (InventoryReserved caused by OrderCreated): the **eventId of the causing event**.

  Two more cases follow the same idea, "the id of the message that caused it":
  - for an event caused by a **payment outcome** (OrderConfirmed, OrderCancelled with reason PAYMENT_FAILED): the callback's `providerEventId`. If the outcome was found by reconciliation (`GET /payments/{attemptId}`), it is the `attemptId`.
  - for an event caused by a **timer** (OrderCancelled with reason EXPIRED): the eventId of the event that started the timer, i.e. the order's OrderCreated.

  Events caused by a payment outcome or a timer keep the order's **original** correlationId, because they continue the flow `POST /orders` started. A cancel request is a new HTTP request, so it starts a new correlationId.

Together they form a tree: correlationId groups the flow, and causationId links each event to its parent. Example (happy path, one correlationId `c0a8f1e2-...`):

```
POST /orders                      correlationId = C
 └─ OrderCreated        E1        causationId = C   (HTTP-caused)
     └─ InventoryReserved  E2     causationId = E1  (event-caused)
         └─ (payment over HTTP; callback providerEventId = P)
             └─ OrderConfirmed  E3   causationId = P
```

## Versioning

- `version` is the version of one event type's `data` shape. Each (type, version) pair has its own schema file: `order-created.v1.schema.json`.
- **Compatible change** (keeps the version): adding an optional field. Producers and schemas change together. Consumers read tolerantly and ignore fields they do not know.
- **Breaking change** (new version): removing, renaming or retyping a field, making a field required, or changing what a value means. The producer publishes the new version alongside the old one until every consumer handles it, then drops the old one.
- The schemas are strict (closed objects) because they describe what a **producer** may emit, so a typo fails validation. Strict schemas and tolerant consumers do not conflict: the schema guards the writer and the reader stays lenient.

## Unknown event types

> **Contract rule.** A consumer that receives an event whose `type`, or whose (`type`, `version`) pair, it does not handle **must skip it**: commit the offset and write nothing. It does not write to `processed_events`, it does not change any state, and it does not send the event to the DLQ. It logs one `warn` line with `eventId`, `type`, `version`, `orderId` and `correlationId`.

The envelope must still be valid. An event that fails `envelope.schema.json` is poison and goes to the DLQ (see [topics.md](topics.md#dead-letter-topics-dlq)), even if its type is unknown.

Why: a producer can ship a new event type (or v2) before every consumer is upgraded. Without this rule, one deploy would block a partition or flood the DLQ. With it, deploy order does not matter.

## Processing rules (every consumer)

1. Validate the envelope. If it is invalid, send it to the DLQ.
2. Unknown (type, version): skip (rule above).
3. Begin a transaction, then `INSERT INTO processed_events (event_id, ...)`. On a unique violation it is a duplicate: roll back, commit the offset, done.
4. Apply the effect, and write any resulting event to the outbox, in the **same** transaction.
5. Commit the transaction, then commit the Kafka offset.

## Order events (`orderflow.orders.v1`, producer `order-orchestrator`)

### OrderCreated v1

Written in the same transaction that inserts the order with status `PENDING`. Inventory tries to reserve every line.

| `data` field | Type | Rule |
|---|---|---|
| `customerId` | UUID | Owner of the order: the JWT `sub` |
| `items` | array of `{ sku, quantity }`, 1 to 50 | SKU `^[A-Z0-9][A-Z0-9-]{1,63}$`, quantity integer 1 to 1000. SKUs are unique within an order |
| `totalMinor` | integer >= 1 | Sum of `quantity * unitPriceMinor`, computed by the Orchestrator. Integer minor units |
| `currency` | string | ISO-4217, `^[A-Z]{3}$`. One currency per order |

Unit prices are deliberately **not** in the event: inventory deals with quantities, not money. See docs/decisions.md (client-sent prices, simulation only).

### OrderConfirmed v1

Payment is CONFIRMED and the order is `CONFIRMED`. Inventory commits the reservation. `data` is `{}`.

### OrderCancelled v1

The order moved to `CANCELLED`. Inventory releases the reservation if one is RESERVED.

| `data` field | Type | Rule |
|---|---|---|
| `reason` | enum | `CUSTOMER` (owner cancelled), `EXPIRED` (PENDING with no inventory answer for 15 min), `PAYMENT_FAILED`, `OPS` (cancelled by `ops_admin`) |

There is no `OUT_OF_STOCK` reason. An out-of-stock order ends in `REJECTED_OUT_OF_STOCK` with nothing reserved, so there is nothing to release and no cancel event to send.

## Inventory events (`orderflow.inventory.v1`, producer `inventory`)

### InventoryReserved v1

Every line of the order was reserved. Reservation is all or nothing.

| `data` field | Type | Rule |
|---|---|---|
| `items` | array of `{ sku, quantity }` | The lines reserved. Same rules as OrderCreated |

### InventoryRejected v1

The order could not be reserved, and nothing stays reserved. The Orchestrator moves the order to `REJECTED_OUT_OF_STOCK` for **every** reason and keeps `reason` in the order history.

| `data` field | Type | Rule |
|---|---|---|
| `reason` | enum | `OUT_OF_STOCK`, `UNKNOWN_SKU`, `INVALID_QUANTITY` |
| `sku` | string | The first line that failed |

`INVALID_QUANTITY` is a defensive check. The gateway already rejects bad quantities with a 400.

### InventoryReleased v1

A RESERVED reservation was released after OrderCancelled. Emitted exactly once (the release runs `WHERE status='RESERVED' RETURNING`), and not at all if nothing was reserved. `data` is `{}`.

## Which event moves which state

| Event | From | To |
|---|---|---|
| OrderCreated | (new) | PENDING |
| InventoryReserved | PENDING | STOCK_RESERVED (then PAYMENT_PENDING when the payment call starts) |
| InventoryRejected | PENDING | REJECTED_OUT_OF_STOCK |
| payment outcome (HTTP) | PAYMENT_PENDING / PAYMENT_UNKNOWN | CONFIRMED (emits OrderConfirmed) or CANCELLED with PAYMENT_FAILED (emits OrderCancelled) |
| payment timeout (HTTP) | PAYMENT_PENDING | PAYMENT_UNKNOWN |
| expiry timer | PENDING | CANCELLED with EXPIRED (emits OrderCancelled) |
| InventoryReleased | CANCELLED | CANCELLED (history entry only) |

This table describes the contract. The table-driven tests of `order.Transition` are the full state x event matrix.
