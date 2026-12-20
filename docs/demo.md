# OrderFlow interview demo

**What the demo is:** eight scenes, about 12 minutes, against the running Docker stack. Every scene prints a one-line narration and its own PASS/FAIL checks, so the demo cannot silently lie.

- **The client is fictional, and payments are simulated** by the payment adapter: no real money, no real provider.
- **Script:** [scripts/demo-interview.ps1](../scripts/demo-interview.ps1). It pauses before each scene; `-NoPause` runs unattended.

## Checklist

**Before (10 minutes):**
1. Free about 4 GB of memory, then `docker compose up -d --wait --wait-timeout 300` ([README](../README.md#run-it-docker)).
2. **Dry run, 2 minutes:** `.\scripts\demo-interview.ps1 -NoPause`. It must end with `DEMO: PASS`. It uses fresh demo SKUs each time, so it can run again and again.
3. Open:
   - a terminal at the repository root (font large enough for the room);
   - the editor with the files listed under each scene below;
   - the README on GitHub, for the diagrams.

**What can go wrong, and the fix:**

| Symptom | Fix |
|---|---|
| `login alice failed: 0` | The stack is not up or not healthy: `docker compose ps`, then `docker compose up -d --wait` |
| `login ... failed: 401` | The gateway seeded the users with another `.env`: `docker compose restart api-identity` |
| Scene 4 never sees PAYMENT_UNKNOWN | The adapter's default timeout scenario changed: the price must end in 93 (TIMEOUT_CHARGED) |
| Scene 6 takes long | Inventory needs about 30 s to start; the scene waits up to 3 minutes |
| Scene 8: DLQ record not found | Kafka was restarted between scenes: run scene 8 again (the script is idempotent per run) |
| Low memory, containers restarting | `docker stats`; close other applications (`docs/operations/memory.md`) |

**Not shown live:** I9's DLQ cross-check. It needs the Kafka port on the host (dev overlay), so in the stack it reports "DLQ not readable" and is a warning only. The rest of I1-I9 is checked.

## Speaking script

### 1. Happy path (2 min)

- **Say:** "Alice orders one item. The gateway checks her token and forwards. The Orchestrator writes the order AND the OrderCreated event in one transaction. A relay publishes it, Inventory reserves stock and answers through its own outbox, the simulated payment succeeds, and the order is CONFIRMED. Here is the same order in all four services' logs, joined by orderId and correlationId."
- **Code-level talking points:**
  - [services/order-orchestrator/internal/store/orders.go](../services/order-orchestrator/internal/store/orders.go):
    - `CreateOrder()`: the order, its items, the idempotency row and the outbox row, all in one transaction (transactional outbox, rule 2);
    - `applyInTx()`: the guarded `UPDATE orders SET status = $new WHERE id = $id AND status = $expected`. Zero rows means someone else moved it (rule 5).
  - [services/order-orchestrator/internal/order/transition.go](../services/order-orchestrator/internal/order/transition.go), `Transition()`: a pure function with no I/O and no clock, so every state and event pair is table-tested.
  - [services/order-orchestrator/internal/relay/relay.go](../services/order-orchestrator/internal/relay/relay.go):
    - `lead()`: `pg_try_advisory_lock` makes exactly one relay the leader;
    - `publishBatch()`: rows in `seq` order, a synchronous send, `published_at` set only after the broker ack.
- **The guarantee:** no event is lost and none announces an uncommitted change.

### 2. Idempotent replay (1 min)

- **Say:** "The client timed out and does not know if the order exists. It retries with the same Idempotency-Key and gets the original order back, not a second one. Same key with a different body is 409."
- **Point at:** `CreateOrder()` in [orders.go](../services/order-orchestrator/internal/store/orders.go): `ON CONFLICT (customer_id, idem_key) DO NOTHING`, then `replay()` compares the request hash.
- **The guarantee:** never two orders for one intent (rule 10).

### 3. Out of stock (1 min)

- **Say:** "No stock: Inventory answers InventoryRejected, the order ends REJECTED_OUT_OF_STOCK, and stock never goes negative."
- **Point at:** `tryDecrement()` in [StockRepository.java](../services/inventory/src/main/java/com/orderflow/inventory/persistence/StockRepository.java). It is ONE statement, `UPDATE stock SET available = available - :qty WHERE sku = :sku AND available >= :qty`, never read-then-write. A test runs 50 concurrent reservations on 10 units.
- **The guarantee:** no oversell (rule 9).

### 4. The money story (2 min, the important one)

- **Say:** "The provider charges the card but the answer comes too late: our 3-second timeout fires. We do NOT mark it failed, because the money may have moved. The order goes PAYMENT_UNKNOWN. The reconciler asks the provider `GET /payments/{attemptId}`, which never charges, sees the charge and confirms. Exactly one charge, one attempt."
- **Code-level talking points:**
  - [services/order-orchestrator/internal/store/payments.go](../services/order-orchestrator/internal/store/payments.go), `InitiateNext()`: the INITIATING attempt row, with its stable `attemptId`, is committed BEFORE the HTTP call (rule 11).
  - [services/order-orchestrator/internal/workers/payment/initiator.go](../services/order-orchestrator/internal/workers/payment/initiator.go):
    - `callAndApply()`: the call;
    - `classify()`: a timeout, a 5xx or a 4xx becomes UNKNOWN, never FAILED.
  - [services/order-orchestrator/internal/workers/reconciler/reconciler.go](../services/order-orchestrator/internal/workers/reconciler/reconciler.go), `Check()`: GET only; NOT_FOUND posts again with the same `attemptId`.
- **The guarantee:** a lost answer never becomes a lost or a double charge.

### 5. Cancel while the payment is pending (1.5 min)

- **Say:** "Alice cancels while the charge is in flight. If we released the stock now and the charge succeeded, she would have paid for nothing. So the cancel is deferred (202): a flag, nothing released. The payment succeeds, the order is CONFIRMED and lands on the ops list as CANCEL_AFTER_CHARGE for a human."
- **Code-level talking points:**
  - `cancel()` in [transition.go](../services/order-orchestrator/internal/order/transition.go): PAYMENT_PENDING and PAYMENT_UNKNOWN only set `cancelRequested` (rule 13);
  - the guarded update in `applyInTx()` in [orders.go](../services/order-orchestrator/internal/store/orders.go) includes `cancel_requested`, so a racing payment outcome and a cancel cannot both win;
  - `ListExceptions()` in [services/order-orchestrator/internal/store/exceptions.go](../services/order-orchestrator/internal/store/exceptions.go).
- **The guarantee:** never cancel and release stock while a charge may have succeeded.

### 6. Kill a service mid-flow (2 min)

- **Say:** "I kill Inventory with SIGKILL while three orders are in flight. Nothing is lost: the Orchestrator's events wait in Kafka, and Inventory had committed no offset for anything it had not committed in its database. It comes back, resumes from its offsets, the inbox drops anything it had already applied, and the invariant checker confirms that stock, events, reservations and payments all agree."
- **Code-level talking points:**
  - `onMessage()` in [OrdersEventListener.java](../services/inventory/src/main/java/com/orderflow/inventory/messaging/in/OrdersEventListener.java): `ack.acknowledge()` is the LAST step, after the `@Transactional` handler committed (rule 4);
  - `ProcessEvent()` in [services/order-orchestrator/internal/store/inbox.go](../services/order-orchestrator/internal/store/inbox.go): `INSERT INTO processed_events ... ON CONFLICT DO NOTHING` first, in the same transaction (rule 3);
  - the invariants: [scripts/lib/invariants.ps1](../scripts/lib/invariants.ps1).
- **The guarantee:** exactly-once **effects** over at-least-once delivery.

### 7. The attacks that fail (1 min)

- **Say:** "Bob asks for Alice's order: 404, not 403, and no data. A forged payment callback: the gateway does not even route it (404), and at the Orchestrator it is 401. The HMAC is checked over the raw bytes BEFORE any JSON parsing, in constant time."
- **Code-level talking points:**
  - `GetOrder()` in [orders.go](../services/order-orchestrator/internal/store/orders.go): the query is scoped to the token's customer (rule 16);
  - `ServeHTTP()` in [services/order-orchestrator/internal/callback/callback.go](../services/order-orchestrator/internal/callback/callback.go): raw body, timestamp window, `hmac.Equal`, then `parse()`;
  - `ApplyCallback()` in [payments.go](../services/order-orchestrator/internal/store/payments.go): `callback_inbox` first (rule 12).
- **The guarantee:** no cross-customer data, and no free orders from forged callbacks.

### 8. Metrics and the DLQ (1.5 min)

- **Say:**
  - "Metrics live on internal listeners only; the public port has none."
  - "Now I put a record that is not even JSON on the orders topic. Inventory copies it unchanged to the dead-letter topic, with the reason in headers, and commits the offset, so the partition keeps moving."
  - "An operator replays a fixed record with `scripts/dlq.ps1`, and a quarantined outbox row with `scripts/outbox.ps1`."
- **Code-level talking points:**
  - `publish()` in [DeadLetterPublisher.java](../services/inventory/src/main/java/com/orderflow/inventory/messaging/in/DeadLetterPublisher.java): the original bytes and `x-dlq-*` headers;
  - `countFailure()` in [relay.go](../services/order-orchestrator/internal/relay/relay.go): only a PERMANENT Kafka error counts toward quarantine;
  - [ops/alerts.yml](../ops/alerts.yml): 13 alerts, each with a runbook section.
- **The guarantee:** one bad record never blocks everyone, and an outage never sets anything aside.

## Questions you may be asked

| Question | Short, honest answer |
|---|---|
| Why orchestration, not choreography? | One owner of order state means one place for the rules (the pure `Transition()` function) and one answer to "why is this order in this state". The cost is a central service; it recovers from outboxes, inboxes and offsets ([ADR 0001](adr/0001-orchestration-over-choreography.md)). |
| What does "exactly once" mean here? | Not exactly-once delivery. Delivery is at-least-once (outbox, retries). The **effects** are exactly once: the inbox `eventId`, guarded compare-and-set updates, `UNIQUE(order_id)` reservations, and payment attempts keyed by `attemptId`. |
| What happens when Kafka is down? | Orders are still accepted (201): the event waits in the outbox, and the relay retries with a 30 s deadline per send. Nothing is quarantined during an outage. When Kafka is back everything drains; F1 measured about 30 s from the restart to idle ([runbook](runbook.md#8-recovery-limits)). |
| What happens when the payment answer is lost? | The order goes PAYMENT_UNKNOWN, never FAILED. The reconciler asks GET (never charges) until it knows, and a cancel meanwhile is deferred. Scene 4 shows it. |
| What is simulated? | The client (synthetic users), the prices (sent by the client) and the payment provider (the adapter decides by scenario). No real money. |
| What is not production-ready? | One Kafka broker and one Postgres, no TLS inside, one JWT key without rotation, secrets in `.env`, no Maven vulnerability scanner. Performance was measured on one laptop shared with the load generator: 50 req/s clean, 100 req/s slow (p95 about 9.4 s), each level run once. That is not a production capacity ([docs/perf/capacity-2026-12-19.md](perf/capacity-2026-12-19.md), [docs/release/defects.md](release/defects.md)). |
| What would you do next? | Replicated Kafka and Postgres; TLS and Kafka ACLs; `kid`-based key rotation; event-driven relays (LISTEN/NOTIFY) to cut the remaining polling latency, the largest remaining wait after the measured fix; a load test that reaches saturation on real hardware. |
