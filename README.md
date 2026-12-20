# OrderFlow

[![ci](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/AhmedAyman-ElAtrozy/order-flow/actions/workflows/ci.yml)

## At a glance

**What it is:** an order-processing backend of four services (a NestJS gateway, a Go orchestrator, a Java Spring Boot inventory service and a Node.js payment simulator) on Kafka, PostgreSQL and Redis. The client is fictional and payments are simulated.

**The flow:**
1. A customer places an order through the gateway. Its idempotency key means a retried request never creates a second order.
2. The orchestrator stores the order and asks inventory, through Kafka, to reserve the stock.
3. Inventory reserves the stock with one conditional update, or rejects the order when it is out of stock.
4. The orchestrator charges the simulated payment provider.
5. The order ends CONFIRMED, or CANCELLED with its stock released.

**What is tested, and where the evidence is:**
- **Reliability:** a transactional outbox and inbox give exactly-once effects, not exactly-once delivery (delivery is at least once). There are 9 restart and replay failure scenarios (S1-S8, S3b), and 9 invariants (I1-I9) are checked after every run. All pass ([scorecard](docs/release/scorecard.md)).
- **Concurrency:** 50 concurrent reservations race for 10 units in stock. Exactly 10 win and stock is never oversold, in each of 10 repetitions ([ReservationConcurrencyTest.java](services/inventory/src/test/java/com/orderflow/inventory/domain/ReservationConcurrencyTest.java)).
- **Payments:** a timeout becomes UNKNOWN, never FAILED. A reconciler settles it by asking the provider for the payment's status, a lookup that never charges ([ADR 0008](docs/adr/0008-unknown-is-never-failed.md)).
- **Security:** 114 automated checks pass, 0 fail. 108 of them are attacks mapped to the OWASP API Security Top 10; the other 6 are secret, log and dependency scans. One more check is informational: there is no Maven vulnerability scanner ([results](docs/security/results.md), [checklist](docs/security-checklist.md)).
- **Performance on one laptop** ([load-test report](docs/perf/capacity-2026-12-19.md)):
  - At 50 req/s (about 35 orders/s end to end): 0% errors, end-to-end p95 about 0.5 s.
  - At 100 req/s latency degraded (p95 about 9.4 s). There were still 0 errors, every order reached a final state, and the invariants held, so no order was lost or duplicated. Levels between 50 and 100 req/s were not run.
  - A burst of 1000 orders was fully processed in about 13 s, with the invariants holding in 3 of 3 runs.
  - Conditions: one laptop shared with the load generator, one broker, one database, each level run once.

**Honest limits** (full list: [LIMITATIONS.md](docs/release/LIMITATIONS.md)):
- Payments and the client are simulated: no real money moves and no real provider is called.
- One Kafka broker and one Postgres, with no replicas, no TLS between services and no Kafka authentication.
- The performance figures describe this one laptop, with each level run once. They are not a production figure.

**More:** [docs/](docs/), [architecture decisions (ADRs)](docs/adr/README.md), [release scorecard](docs/release/scorecard.md).

**An order-processing backend built to show how money and stock stay correct when things fail:** crashes, broker and database outages, lost and forged payment answers.

> **The client is fictional and payments are simulated.** There is no real shop and no real customer: the users are synthetic seed accounts. The Payment Adapter simulates a payment provider by deterministic scenarios. **No real money moves and no real provider is called** ([ADR 0015](docs/adr/0015-simulated-payments-and-fictional-client.md)).

## The four services, and why each language

| Service | Language | Role |
|---|---|---|
| **api-identity** (gateway) | TypeScript, NestJS | the only public port: login (argon2id, RS256 JWT), validation, rate limiting (Redis, fail-open), forwarding |
| **order-orchestrator** | Go | **owns the order lifecycle:** idempotent intake, the pure state machine, outbox, inventory saga, payment calls, reconciliation, expiry |
| **inventory** | Java 21, Spring Boot | reserves, commits and releases stock from Kafka events, answers through its own outbox |
| **payment-adapter** | Node.js | the **simulated** payment provider: scenarios, a charges ledger, HMAC-signed callbacks |

**Why these languages** ([ADR 0002](docs/adr/0002-polyglot-services.md)):
- the same guarantees (outbox, inbox, manual offsets) are implemented on the stacks a backend team commonly meets;
- the services are kept honest by [contracts/](contracts/README.md), not by shared code.

**Topology:**
- Kafka carries order and inventory events only; payments use HTTP and signed callbacks.
- Postgres has one database with a schema and a role per service.

## Architecture

Source of the diagrams below: [docs/diagrams/](docs/diagrams/).

```mermaid
flowchart LR
    client["Client (fictional)"] -->|"HTTP 127.0.0.1:3000<br/>login, orders"| gw["api-identity<br/>gateway, NestJS"]
    gw -->|"JWT forwarded<br/>(re-verified)"| orch["order-orchestrator<br/>Go: owns order state"]
    gw -.->|"rate limit, 2 s cache"| redis[("Redis<br/>never authoritative")]
    orch -->|"outbox relay<br/>orderflow.orders.v1"| kafka{{"Kafka<br/>1 broker, KRaft"}}
    kafka -->|"orderflow.orders.v1"| inv["inventory<br/>Spring Boot"]
    inv -->|"outbox relay<br/>orderflow.inventory.v1"| kafka
    kafka -->|"orderflow.inventory.v1"| orch
    orch -->|"POST / GET /payments<br/>X-Service-Token"| pay["payment-adapter<br/>Node: SIMULATED payments"]
    pay -->|"HMAC-signed callback"| orch
    orch --- pg[("Postgres<br/>schema per service")]
    inv --- pg
    pay --- pg
    gw --- pg
```

### The order state machine

`order.Transition(order, event)` is a pure function: no I/O and no clock ([transition.go](services/order-orchestrator/internal/order/transition.go)). Every state and event pair is table-tested (`TestTransitionMatrix`).

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /orders (OrderCreated to the outbox)
    PENDING --> STOCK_RESERVED: InventoryReserved
    PENDING --> REJECTED_OUT_OF_STOCK: InventoryRejected
    PENDING --> CANCELLED: cancel (CUSTOMER / OPS) or expiry after 15 min (EXPIRED)
    STOCK_RESERVED --> PAYMENT_PENDING: PaymentInitiated (INITIATING row committed first)
    STOCK_RESERVED --> CANCELLED: cancel (stock released)
    PAYMENT_PENDING --> CONFIRMED: PaymentConfirmed
    PAYMENT_PENDING --> CANCELLED: PaymentFailed (PAYMENT_FAILED)
    PAYMENT_PENDING --> PAYMENT_UNKNOWN: timeout (never FAILED)
    PAYMENT_UNKNOWN --> CONFIRMED: PaymentConfirmed (reconciled or callback)
    PAYMENT_UNKNOWN --> CANCELLED: PaymentFailed (PAYMENT_FAILED)
    note right of PAYMENT_PENDING
        A cancel here is DEFERRED (rule 13):
        cancelRequested is set, nothing is released;
        the payment outcome decides.
    end note
    CONFIRMED --> [*]
    CANCELLED --> [*]
    REJECTED_OUT_OF_STOCK --> [*]
```

### Happy path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as api-identity
    participant O as order-orchestrator
    participant K as Kafka
    participant I as inventory
    participant P as payment-adapter
    C->>G: POST /orders (Idempotency-Key, JWT)
    G->>O: forward (same JWT, correlationId)
    O->>O: one transaction: order PENDING + idempotency row + OrderCreated in the outbox
    O-->>G: 201 PENDING
    G-->>C: 201 PENDING
    O->>K: relay (leader lock): OrderCreated, key = orderId
    K->>I: OrderCreated
    I->>I: one transaction: inbox row, conditional stock UPDATE, reservation, InventoryReserved in the outbox
    I->>I: then commit the offset
    I->>K: relay: InventoryReserved
    K->>O: InventoryReserved
    O->>O: inbox row + guarded UPDATE to STOCK_RESERVED, then commit the offset
    O->>O: payment initiator: INITIATING attempt committed BEFORE the call
    O->>P: POST /payments (attemptId)
    P-->>O: PENDING or CONFIRMED
    P->>O: callback, HMAC over timestamp.rawBody
    O->>O: verify, callback_inbox, CONFIRMED + OrderConfirmed in the outbox
    O->>K: relay: OrderConfirmed
    K->>I: OrderConfirmed: reservation COMMITTED
    C->>G: GET /orders/{id}
    G-->>C: 200 CONFIRMED
```

### When the payment answer is lost: timeout, UNKNOWN, reconcile

```mermaid
sequenceDiagram
    autonumber
    participant O as order-orchestrator
    participant DB as orders schema
    participant P as payment-adapter
    participant R as reconciler (in O)
    O->>DB: attempt INITIATING (stable attemptId), committed BEFORE the call
    O->>P: POST /payments (attemptId)
    Note over P: holds the answer longer than 3 s<br/>(simulated TIMEOUT scenario), may still charge
    O--xP: no answer within 3 s
    O->>DB: attempt UNKNOWN, order PAYMENT_UNKNOWN (never FAILED, rule 11)
    Note over O,DB: no expiry, a cancel is deferred (rules 13, 14),<br/>listed in /admin/exceptions
    R->>P: after 5 s: GET /payments/{attemptId} (never charges)
    P-->>R: CONFIRMED, FAILED, PENDING or NOT_FOUND
    alt CONFIRMED (the charge happened)
        R->>DB: order CONFIRMED + OrderConfirmed in the outbox (exactly one charge)
    else FAILED
        R->>DB: order CANCELLED (PAYMENT_FAILED) + OrderCancelled: stock released
    else NOT_FOUND (the adapter never got the request)
        R->>DB: attempt back to INITIATING, same attemptId
        O->>P: POST /payments again (idempotent by attemptId)
    end
    Note over R,P: back-off up to 5 min, at most 30 checks per hour,<br/>never given up, and ops_admin can POST /admin/orders/{id}/reconcile
```

## The guarantees, the code and the test that proves each

| Guarantee | Code | Test |
|---|---|---|
| **Idempotent intake:** the same `Idempotency-Key` returns the original order; a different payload is 409; never a second order ([ADR 0006](docs/adr/0006-idempotent-intake.md)) | [store/orders.go](services/order-orchestrator/internal/store/orders.go) (`ON CONFLICT (customer_id, idem_key)`) | `TestReplaySameKeySamePayloadReturnsOriginal`, `TestSameKeyDifferentPayloadIsConflict` ([orders_test.go](services/order-orchestrator/internal/store/orders_test.go)) |
| **Transactional outbox,** with one relay leader (`pg_try_advisory_lock`) publishing in order ([ADR 0003](docs/adr/0003-transactional-outbox-single-leader-relay.md)) | [relay/relay.go](services/order-orchestrator/internal/relay/relay.go), [OutboxRelay.java](services/inventory/src/main/java/com/orderflow/inventory/messaging/out/OutboxRelay.java) | `TestOrderAndOutboxCommitTogether` ([outbox_test.go](services/order-orchestrator/internal/store/outbox_test.go)), `TestOnlyOneRelayPublishes` ([relay_test.go](services/order-orchestrator/internal/relay/relay_test.go)) |
| **Inbox:** every consumer is idempotent by `eventId` ([ADR 0004](docs/adr/0004-inbox-and-idempotent-consumers.md)) | [store/inbox.go](services/order-orchestrator/internal/store/inbox.go) | `TestCrashAfterDBCommitRedeliversAndTheInboxMakesItANoOp` ([consumer_test.go](services/order-orchestrator/internal/consumer/consumer_test.go)) |
| **Offsets are committed after the database commit,** never auto-committed ([ADR 0005](docs/adr/0005-offsets-after-database-commit.md)) | [consumer/consumer.go](services/order-orchestrator/internal/consumer/consumer.go), [OrdersEventListener.java](services/inventory/src/main/java/com/orderflow/inventory/messaging/in/OrdersEventListener.java) | `TestDatabaseOutageRetriesWithoutCommittingAndLosesNothing` ([consumer_test.go](services/order-orchestrator/internal/consumer/consumer_test.go)), [FailAfterCommitTest.java](services/inventory/src/test/java/com/orderflow/inventory/messaging/FailAfterCommitTest.java) |
| **A payment timeout is UNKNOWN, never FAILED;** INITIATING is committed before the call ([ADR 0008](docs/adr/0008-unknown-is-never-failed.md)) | [workers/payment/](services/order-orchestrator/internal/workers/payment/), [workers/reconciler/](services/order-orchestrator/internal/workers/reconciler/) | `TestTimeoutsAreUnknownNeverFailed`, `TestInitiatingIsCommittedBeforeTheCall` ([initiator_test.go](services/order-orchestrator/internal/workers/payment/initiator_test.go)) |
| **Signed callbacks:** HMAC over the raw body, constant-time compare, before parsing ([ADR 0009](docs/adr/0009-hmac-over-the-raw-body.md)) | [callback/callback.go](services/order-orchestrator/internal/callback/callback.go) (`hmac.Equal`) | `TestSignatureIsCheckedBeforeParsing`, `TestUnverifiedCallbacksAre401AndChangeNothing` ([callback_test.go](services/order-orchestrator/internal/callback/callback_test.go)) |
| **Deferred cancel:** never cancel and release while a charge may succeed ([ADR 0010](docs/adr/0010-deferred-cancel.md)) | [order/transition.go](services/order-orchestrator/internal/order/transition.go) (`cancel`) | `TestDeferredCancelWhilePendingThenConfirmed` ([deferred_test.go](services/order-orchestrator/internal/workers/reconciler/deferred_test.go)) |
| **No oversell:** one conditional `UPDATE`, reservation answered once ([ADR 0011](docs/adr/0011-answer-once-reservation.md)) | [StockRepository.java](services/inventory/src/main/java/com/orderflow/inventory/persistence/StockRepository.java) | [ReservationConcurrencyTest.java](services/inventory/src/test/java/com/orderflow/inventory/domain/ReservationConcurrencyTest.java) (50 concurrent reservations on 10 units) |

All 15 curated decisions: [docs/adr/](docs/adr/README.md). The full working log: [docs/decisions.md](docs/decisions.md).

## Run it (Docker)

**Requirements:**
- Docker with Compose v2;
- Node.js 24, for two small helper scripts ([.nvmrc](.nvmrc));
- about 4 GB of free memory for the first build ([docs/operations/memory.md](docs/operations/memory.md)).

```powershell
git clone https://github.com/AhmedAyman-ElAtrozy/order-flow.git
cd order-flow
node scripts/init-env.mjs                        # .env with random dev secrets + dev JWT keys (git-ignored)
docker compose up -d --wait --wait-timeout 300   # builds four images the first time, waits until all are healthy
node scripts/smoke.mjs                           # login, order to CONFIRMED, idempotent replay, cancel, attacks
.\scripts\demo-interview.ps1 -NoPause            # the 8-scene demo with PASS/FAIL checks (Windows PowerShell)
docker compose down                              # stop (add -v to delete the data)
```

**The demo** ([docs/demo.md](docs/demo.md): checklist, speaking script, code-level talking points, likely questions):
1. happy path and a trace across the services;
2. idempotent replay;
3. out of stock;
4. payment timeout to UNKNOWN to reconciled, with exactly one charge;
5. cancel while the payment is pending;
6. kill a container mid-flow;
7. the attacks that fail;
8. metrics and the DLQ.

Without `-NoPause` it waits for Enter before each scene.

- **Only the gateway is published,** on `http://127.0.0.1:3000` (rule 17).
- **Login:** `POST /auth/login` with `alice` / `bob` (customers), `sam` (support) or `olga` (ops_admin), and the password from `IDENTITY_SEED_PASSWORD_<NAME>` in your `.env`.
- **The API:** [contracts/http.md](contracts/http.md).
- **Operating it** (health, troubleshooting by symptom, backup and restore, recovery limits): [docs/runbook.md](docs/runbook.md).

## Run the tests

**The suites run against real Postgres, Kafka and Redis.** On Windows, the dev overlay starts only those three, with loopback ports:

```powershell
.\scripts\dev.ps1 up                   # Postgres, Kafka, Redis on 127.0.0.1; creates the topics
.\scripts\dev.ps1 test                 # Orchestrator: gofmt, vet, go test (integration)
.\scripts\dev.ps1 test-gateway         # eslint, tsc strict, jest
.\scripts\dev.ps1 test-inventory       # ./mvnw verify on JDK 21
.\scripts\dev.ps1 test-payment-adapter # eslint, node --test
.\scripts\dev.ps1 contracts            # samples against the JSON Schemas
.\scripts\e2e.ps1                      # E1-E11 across the four services (host processes)
.\scripts\regression.ps1               # everything above plus security, faults, scenarios, invariants
```

**CI** ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs on every pull request:
- lint and unit;
- contracts;
- integration, on the dev overlay;
- security: npm audit, govulncheck, the secret scan;
- docs check;
- stack smoke: build the images, `compose up --wait`, `scripts/smoke.mjs`.

## Repository layout

```
services/
  api-identity/        gateway (NestJS)          services/order-orchestrator/  Go: cmd/, internal/{order,store,relay,consumer,...}
  inventory/           Spring Boot (Java 21)     services/payment-adapter/     Node.js (simulated provider)
contracts/             event envelope, topics, HTTP contracts and JSON Schemas: the source of truth
docs/                  runbook.md, adr/ (curated), decisions.md (log), diagrams/, failure-policy.md,
                       security-checklist.md, reviews/, release/ (regression, defects), perf/, faults/, observability/
ops/alerts.yml         13 Prometheus alert rules (each has a runbook section)
scripts/               dev.ps1, init-env.mjs, smoke.mjs, e2e.ps1, regression.ps1, check-invariants.ps1, ...
docker-compose.yml     the whole system; docker-compose.dev.yml adds loopback ports for Postgres, Kafka, Redis
```

## Evidence

Every number below is from a raw file produced by a run. `scripts/docs-check.ps1` checks each against those files.

<!-- evidence:start -->
| What | Result | Raw evidence |
|---|---|---|
| End-to-end scenarios E1-E11 (happy path, out of stock, payment fails, cancels, timeout then late success, forged/duplicate/stale callbacks, Orchestrator crash after INITIATING, adapter killed, broker restart) | 12 of 12 rows PASS (E1-E11 and the invariants row) | `docs/release/raw/e2e-results.md` |
| Fault injection F1-F7 (Kafka, Postgres, Redis stopped; adapter killed; duplicates; two instances; poison records) | 7 of 7 PASS, I1-I9 PASS each | `docs/release/raw/faults/` |
| Security tests (cross-user access, role escalation, token forgery, injection, callback forgery, SSRF, leakage, secret scans) | 114 PASS, 0 FAIL, 1 INFO | `docs/release/raw/security/results.md` |
| Go race detector, all Orchestrator packages | 16 packages ok, 0 DATA RACE reports | `docs/release/raw/go-race.txt` |
| Inventory suite (`mvnw verify`) | 132 tests, 0 failures | `docs/release/raw/v1.0.1/inventory.txt` |
| Backup, wipe and restore of the four schemas | 23 tables identical, invariants PASS before and after | `docs/release/raw/restore-drill/drill.log` |
<!-- evidence:end -->

**Performance: measured on one laptop, not a production capacity.**
- **Machine:** AMD Ryzen 7 5800H (8 cores, 16 threads), 16236 MB RAM, Docker VM limit 7866 MB. The four services, the containers and the k6 load generator all share it.
- **Load tested up to the knee (Task 38):**
  - At 50 req/s the run was clean (about 35 orders/s, end-to-end p95 about 0.5 s).
  - At 100 req/s it was slow (p95 about 9.4 s, 0 errors).
  - Nothing was run between the two, and each level ran once.
- **Earlier (2026-12-07):** at 5 to 25 orders per second, end-to-end p95 stayed flat, below saturation.
- **One measured fix** (waking the payment initiator, [ADR-049](docs/decisions.md)) cut idle waiting.
- Reports: [docs/perf/capacity-2026-12-19.md](docs/perf/capacity-2026-12-19.md), [docs/perf/baseline-2026-12-07.md](docs/perf/baseline-2026-12-07.md), [docs/perf/after-2026-12-07.md](docs/perf/after-2026-12-07.md).

<!-- perf:start -->
| Rate, orders/s | Baseline end-to-end p50 / p95, ms | After the fix p50 / p95, ms | Errors, % |
|---|---|---|---|
| 5 | 485.1 / 812.5 | 306.4 / 486.2 | 0 |
| 10 | 539.8 / 823.5 | 309.3 / 477.7 | 0 |
| 25 | 546.6 / 840.6 | 321 / 486.6 | 0 |
<!-- perf:end -->

**More reports:**
- Week 3 restart and replay scenarios S1-S8 and S3b: [docs/reviews/week-3.md](docs/reviews/week-3.md).
- The full regression and what was not run: [docs/release/regression-report.md](docs/release/regression-report.md).
- The defect register: [docs/release/defects.md](docs/release/defects.md).

## Known limitations

**Honest list**, with reasons: [docs/release/defects.md](docs/release/defects.md) and the runbook's [recovery limits](docs/runbook.md#8-recovery-limits). In short:
- simulated payments and a fictional client;
- one Kafka broker and one Postgres;
- no TLS between services;
- one JWT key with no rotation window;
- static shared payment secrets;
- dev-grade secret handling (`.env`);
- no Maven vulnerability scanner;
- performance numbers come from one laptop, with each level run once.

## License

[MIT](LICENSE).
