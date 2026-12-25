# Architecture Decision Records

> **The curated version** of the key decisions, one file each with links to code and tests, is in [docs/adr/](adr/README.md). This file stays the working log of every decision as it was made.

Short ADRs. Each: context, decision, consequences. Newest at the bottom.
Values CLAUDE.md marks "proposed" or "assumption" are recorded here when they are fixed or changed.

---

## ADR-001: PowerShell scripts instead of a Makefile

- **Date:** 2026-11-21 (Task 01)
- **Context:** The primary dev machine is Windows + PowerShell 5.1 + Docker Desktop. There is no `make`. CLAUDE.md's layout listed a `Makefile`.
- **Decision:** `scripts/dev.ps1` is the single entry point (`up`, `down`, `logs`, `reset`, `verify`). Helper scripts sit beside it: `create-topics.ps1`, `verify-platform.ps1`, and `gen-keys.mjs` (Node, cross-platform). Scripts target Windows PowerShell 5.1: ASCII only, no `&&`/`??`, and native exit codes checked through `$LASTEXITCODE`. CLAUDE.md's layout now says `scripts/ (dev.ps1)`.
- **Consequences:** No extra tool to install. If execution policy blocks scripts, run `powershell -ExecutionPolicy Bypass -File .\scripts\dev.ps1 up`. A POSIX user can run the same `docker compose` commands directly.

## ADR-002: Kafka in KRaft mode, single broker

- **Context:** We need Kafka locally with minimal moving parts.
- **Decision:** `apache/kafka:3.9.1`, one node acting as both broker and controller (KRaft). No ZooKeeper. A fixed `KAFKA_CLUSTER_ID` in `.env`, generated with `kafka-storage.sh random-uuid` (22 chars, base64url of a UUID). Internal topic replication factor 1. `auto.create.topics.enable=false`.
- **Why 3.9.1:** KRaft is production-ready there. It is the last 3.x release, which gives the widest client compatibility before 4.0 drops old protocol versions.
- **Listeners:**
  - `INTERNAL://kafka:19092` for containers on the compose network.
  - `EXTERNAL://localhost:9092` for processes on the host. It is reachable only when the dev override publishes it.
- **Consequences:** One container instead of two. A typo in a topic name fails instead of creating a stray topic. Changing `KAFKA_CLUSTER_ID` on an existing volume stops the broker from starting; run `dev.ps1 reset`.

## ADR-003: Pinned image versions

- **Decision:** `apache/kafka:3.9.1`, `postgres:16.10-alpine`, `redis:7.4.5-alpine`. Each tag was checked with `docker manifest inspect` before commit. No `latest`, no floating major tag.
- **Consequences:** Every machine runs identical versions. Upgrades are explicit commits.

## ADR-004: One database, one schema and one role per service

- **Context:** Each service must own its data. No service reads another service's tables.
- **Decision:**
  - One database, `orderflow`, with schemas `identity`, `orders`, `inventory`, `payments`.
  - Each schema is owned (`AUTHORIZATION`) by its role: `identity_svc`, `orders_svc`, `inventory_svc`, `payments_svc`.
  - `PUBLIC` loses CONNECT/TEMP on `orderflow` and `postgres`, and all rights on schema `public`.
  - Each role has `search_path` set to its own schema, and has no USAGE on any other schema.
- **Passwords:** read by `db/init.sql` through psql `\getenv` from env vars that compose passes in from `.env`. They are never in the repository. The script raises an error if one is missing.
- **Consequences:** The database enforces the ownership rule, not just convention. A cross-schema query fails with `permission denied for schema`. `init.sql` runs only on an empty volume, so a password change needs `dev.ps1 reset`.
- **Note:** The official postgres image trusts loopback connections *inside its own container*. A check run with `docker compose exec postgres psql -h 127.0.0.1` therefore accepts any password. `verify-platform.ps1` connects from a separate container on `orderflow-net`, as real services do, and also asserts that a wrong password is rejected.

## ADR-005: Dev ports on loopback only, through an opt-in override

- **Context:** Rule 17 says only the gateway port is published. During development, services run from the IDE on the host and need Kafka, Postgres and Redis.
- **Decision:** `docker-compose.yml` publishes no ports. When the gateway is added, its port will be the only one there. `docker-compose.dev.yml` publishes `127.0.0.1:9092` (Kafka), `127.0.0.1:${POSTGRES_HOST_PORT:-5433}` (Postgres) and `127.0.0.1:6379` (Redis). Only `dev.ps1 up` applies it.
- **Why loopback:** `"5432:5432"` binds `0.0.0.0`, which exposes dev databases with dev passwords to the whole LAN or Wi-Fi.
- **Why 5433:** A native Windows PostgreSQL install usually holds 5432, and on the first run the container bind failed for exactly that reason. Inside the network the address is always `postgres:5432`. Kafka stays on 9092 because its advertised EXTERNAL listener is `localhost:9092`.
- **Consequences:** Rule 17 holds for the base file. The dev exception is explicit, opt-in and local only.

## ADR-006: Platform round trip uses a temporary probe topic

- **Context:** We need proof that produce and consume work. Writing a test message to `orderflow.orders.v1` would put a non-contract message in front of every future consumer.
- **Decision:** `verify-platform.ps1` creates `orderflow.platform-probe-<random>`, produces one keyed message, consumes it back, compares key and payload, then deletes the topic. The consumer does not commit offsets. The four real topics are only checked for existence, 3 partitions and RF 1. The real round trip on `orderflow.orders.v1` is proven in Task 06 with `OrderCreated`.
- **Rule 18 ("no extra topics"):** The probe topic lives for seconds, is not part of `contracts/`, and no service ever uses it.

## ADR-007: Topic creation is idempotent and never alters partitions

- **Decision:** `create-topics.ps1` uses `--create --if-not-exists` and then checks each topic's partition count (3 is still the "proposed" value). If an existing topic has a different count, the script **fails and leaves it alone**.
- **Why:** Adding partitions changes `hash(orderId) % partitions`. In-flight orders would then move to a different partition, which breaks per-order ordering (rule 8). In dev, use `dev.ps1 reset` instead.

## ADR-008: Redis requires a password

- **Decision:** `redis-server --requirepass $REDIS_PASSWORD`. The value comes from `.env`. The healthcheck authenticates through `REDISCLI_AUTH`, so the password never appears in argv.
- **Consequences:** Defense in depth, even though Redis is only reachable on the compose network or loopback. Clients must send the password. Rule 15 still applies: Redis is for rate limiting and the status cache only.

## ADR-009: Money in integer minor units; the client sends unit prices (simulation only)

- **Date:** 2026-11-22 (Task 02)
- **Context:** Money crosses three services (gateway, Orchestrator, Payment Adapter) and three languages. Floating point cannot represent 0.10 exactly, and `0.1 + 0.2 != 0.3` in JS, Go and Java alike. There is no catalog or pricing service in scope (rule 18), so no service knows what a SKU costs.
- **Decision:** Every amount is an integer in minor units (`unitPriceMinor`, `totalMinor`, `amountMinor`) plus an ISO-4217 `currency`, one currency per order. The create-order request carries `items[].unitPriceMinor`, and the Orchestrator computes `totalMinor = sum(quantity * unitPriceMinor)`. Events carry `totalMinor` only. Item prices stay out of events because inventory does not need them.
- **Documented limitation:** Trusting a client-sent price is acceptable **only because this is a simulation**. A real system takes prices from a server-side catalog and ignores any price the client sends. Adding one would change only intake, not the event or payment contracts.
- **Consequences:** Exact arithmetic everywhere, with no rounding rules to agree on. The max value is 2^53 - 1, so amounts stay exact in JavaScript too.

## ADR-010: Event data fields fixed (v1); no OUT_OF_STOCK cancel reason

- **Date:** 2026-11-22 (Task 02)
- **Context:** CLAUDE.md listed event `data` as proposed, and included `OUT_OF_STOCK` as an OrderCancelled reason.
- **Decision:** The v1 `data` shapes are fixed in `contracts/events.md` and `contracts/schemas/events/`. `OrderCancelled.reason` is `CUSTOMER | EXPIRED | PAYMENT_FAILED | OPS`. An out-of-stock order ends in `REJECTED_OUT_OF_STOCK` with nothing reserved, so there is nothing to release and no cancel event. `InventoryRejected.reason` is `OUT_OF_STOCK | UNKNOWN_SKU | INVALID_QUANTITY`. All three move the order to `REJECTED_OUT_OF_STOCK`, and the reason is kept in history and in `statusReason`. The 7 order states stay unchanged.
- **Assumptions (may change):** SKU `^[A-Z0-9][A-Z0-9-]{1,63}$`, quantity 1 to 1000, 1 to 50 lines per order, SKUs unique per order (enforced at the gateway: JSON Schema cannot express unique-by-property).
- **Consequences:** Every rejection is handled by a single state transition. The trade-off is that the state name is slightly narrower than its meaning (`UNKNOWN_SKU` also lands there).

## ADR-011: Versioned envelope, strict schemas, unknown types are skipped

- **Date:** 2026-11-22 (Task 02)
- **Decision:**
  - The envelope carries `version` (integer, starts at 1) per event type. Each (type, version) pair has its own JSON Schema (draft 2020-12) that extends the envelope with `allOf` and closes the top level with `unevaluatedProperties: false`. Draft 2020-12 is what makes this work: `additionalProperties` cannot see properties declared inside `allOf`.
  - Adding an optional field keeps the version. A breaking change creates v2, published alongside v1 during migration.
  - Schemas are strict because they constrain **producers**. Consumers read tolerantly and ignore unknown fields.
  - **A consumer skips an unknown type or an unknown (type, version):** it commits the offset, writes nothing (not even `processed_events`), sends nothing to the DLQ, and logs a warning. An invalid envelope is still poison and goes to the DLQ.
  - `correlationId` is the flow id from the gateway. `causationId` is the request's correlationId for HTTP-caused events, and the causing `eventId` for event-caused events. For payment-outcome events it is the `providerEventId` (or `attemptId` when found by reconciliation). For timer events it is the OrderCreated `eventId`.
- **Consequences:** Producers can deploy new event types and versions before consumers, in any order, without blocking partitions. Contract typos fail in `dev.ps1 contracts`, not in production.

## ADR-012: DLQ forwarding is the one direct Kafka publish (exception to rule 2)

- **Date:** 2026-11-22 (Task 02)
- **Context:** Rule 2 forbids publishing to Kafka from a consumer handler. A consumer must still be able to move a poison message out of the way, or it blocks its partition forever.
- **Decision:** Forwarding a poison message to `<topic>.dlq` is allowed directly from the consumer, because it changes no state. The consumer sends the original key and value bytes unchanged, plus `x-dlq-*` / `x-original-*` headers, **synchronously**, then commits the source offset after the ack. Transient failures are retried, not dead-lettered. Unknown types are skipped, not dead-lettered. Rule 2 in CLAUDE.md now states the exception.
- **Consequences:** No poison message is lost (offset committed only after the DLQ ack), and none is processed twice (it never reaches the state-changing code). The worst case is a duplicate DLQ copy if the process crashes between the ack and the commit, which is harmless.

## ADR-013: Cancel is deferred in PAYMENT_PENDING and PAYMENT_UNKNOWN

- **Date:** 2026-11-22 (Task 02)
- **Context:** Rule 13 deferred a cancel only in PAYMENT_UNKNOWN. In PAYMENT_PENDING the adapter has the charge request, and a CONFIRMED callback can still arrive. Cancelling and releasing stock then would sell stock we no longer hold, to a customer who was charged.
- **Decision:** `POST /orders/{id}/cancel` in either payment state returns `202 { orderId, status, cancelRequested: true }` and sets a `cancelRequested` flag. It does not change the state or release stock. `PENDING` and `STOCK_RESERVED` cancel normally (`200`). End states return `409`. Rule 13 in CLAUDE.md now names both states.
- **Task 04:** adds the `cancel_requested` column on `orders` (default false).
- **Proposed resolution (confirmed in Task 04/05):** when the payment outcome becomes FAILED, the order becomes CANCELLED (`PAYMENT_FAILED`) and stock is released. When it becomes CONFIRMED, the order becomes CONFIRMED, the cancel is not executed, and the order is listed in `/admin/exceptions` as `CANCEL_AFTER_CHARGE` (refunds are out of scope).
- **Consequences:** We never release stock while money may have moved. The cost is that a customer's cancel is sometimes not honoured and needs a human.

## ADR-014: 500 for bugs, 503 for unavailable upstreams

- **Date:** 2026-11-22 (Task 02)
- **Context:** The original public error list had no 500, which would have forced bugs to be reported as 503.
- **Decision:** Public gateway codes are `400, 401, 403, 404, 409, 429, 500, 503`. `500 INTERNAL` means an unexpected internal error, with the generic message `internal error`. `503 UPSTREAM_UNAVAILABLE` means a dependency is down or timed out (including the 3 s gateway timeout). Neither leaks a stack trace or an upstream message. Details are only in the logs, under the correlationId.
- **Consequences:** Clients and alerts can tell "retry later" (503) from "this is a bug" (500).

## ADR-015: Contract validation with pinned ajv in scripts/

- **Date:** 2026-11-22 (Task 02)
- **Decision:** `scripts/validate-contracts.mjs` uses `ajv` **8.20.0** (`ajv/dist/2020` for draft 2020-12) and `ajv-formats` **3.0.1**, pinned exactly in `scripts/package.json` with a lockfile, and installed with `npm ci`. ajv-formats is required: without it, `format: uuid` and `format: date-time` are not checked. `pattern: "Z$"` additionally enforces UTC, because `date-time` accepts any offset. `.\scripts\dev.ps1 contracts` runs it.
- **Why scripts/ and not a root package.json:** dev tooling stays next to the other scripts, and no service inherits a root `node_modules`.
- **Consequences:** Same validator result on every machine. The script fails if a valid sample fails, an invalid sample passes (or is skipped), or an event schema has no valid sample.

## ADR-016: Order domain shape and Transition conventions

- **Date:** 2026-11-29 (Task 03)
- **Context:** Rule 6 requires `order.Transition` to be pure and table-testable. Task 03 fixes its signature: `Transition(Order, Event) (Outcome, error)`.
- **Decision:**
  - `order.Order` holds only what the lifecycle decision needs: `ID`, `CustomerID`, `Status`, `StatusReason`, `CancelRequested`, `Exception`. Items, money and timestamps live in the store. The struct must stay **comparable** (no slices, maps or pointers), so a copy is a full copy and the tests compare with `==`.
  - Events are a closed set (an unexported interface method). `CancelRequested.Reason` accepts only `CUSTOMER` or `OPS`; `InventoryRejected.Reason` accepts only the three contract reasons. Anything else, a nil event, or an order whose status is not one of the seven states returns an error (`ErrInvalidEvent`, `ErrInvalidOrder`). Those are caller bugs, not business outcomes.
  - The only business error is `ErrOrderFinal` (cancel in an end state, which HTTP maps to 409). A stale or duplicate event is `Applied=false` with no effects and no history, so a consumer can commit its offset and move on.
  - A deferred cancel (PAYMENT_PENDING or PAYMENT_UNKNOWN) is `Applied=true`, with the status unchanged, `CancelRequested=true` and a history entry whose `From` equals `To` (trigger `CancelRequested`). A **repeated** deferred cancel is `Applied=false`, and HTTP still answers 202 because the flag is already set.
  - The flag survives `PaymentTimedOut`. PaymentFailed then gives CANCELLED (`PAYMENT_FAILED`). PaymentConfirmed gives CONFIRMED with `Exception=CANCEL_AFTER_CHARGE` plus `PublishOrderConfirmed`.
  - `HistoryEntry` has no timestamp because Transition has no clock; the store stamps it. It also carries `Reason`, which the history contract exposes.
  - History triggers are the domain event names (`InventoryReserved` ... `ExpiryElapsed`, plus `OrderCreated` for the first entry). The user chose this; contracts/http.md is updated in Task 04.
  - The domain may import only `errors` and `fmt`, and a test enforces it. Another test fails if the states or reasons drift from `contracts/schemas`.
- **Consequences:** Every (state x event) pair is one explicit row in a 56-row table, and a completeness test fails if a state or event is added without a decision. The store must persist an applied Outcome with a compare-and-set that guards **both** `status` and `cancel_requested` (Task 04): a deferred cancel changes the flag but not the status.

## ADR-017: pgx v5, goose for migrations, google/uuid

- **Date:** 2026-11-29 (Task 04)
- **Decision:** three dependencies, each pinned exactly and released at least two weeks earlier:
  - `github.com/jackc/pgx/v5` **v5.13.0**: the standard Postgres driver for Go. Native protocol, a pool (`pgxpool`), batches, and typed errors.
  - `github.com/pressly/goose/v3` **v3.30.1**: the most widely used Go migration runner. It reads plain `.sql` files from an `embed.FS` through its `Provider` API (no global state), and `lock.NewPostgresSessionLocker` takes a Postgres advisory lock so two instances starting together cannot both migrate. v3.30.2 (2026-11-25) is newer than two weeks, so it was not used.
  - `github.com/google/uuid` **v1.6.0**: UUID generation and parsing (v4 order ids). It is small, has no dependencies, and is the de facto standard.
- **Migrations:** `internal/store/migrations/*.sql` are embedded in the binary and applied by `store.Migrate` at startup, as `orders_svc`, inside schema `orders`. The goose version table `goose_db_version` lives in `orders` too, through `search_path`. Down migrations exist for development only.
- **Consequences:** no external migration tool to install, the same SQL runs in tests and in production, and a migration is a code-reviewed file.

## ADR-018: Idempotent intake, replay and compare-and-set

- **Date:** 2026-11-29 (Task 04)
- **Request hash:** SHA-256 over compact JSON `{"currency","items":[{"quantity","sku","unitPriceMinor"}]}` with keys in alphabetical order and **items sorted by SKU**. The user chose sort-by-SKU over the earlier "items in the order sent"; contracts/http.md is updated in this PR. `customerId` is not in the hash, because the key is already scoped to the customer.
- **Race safety without SELECT-then-INSERT:** `CreateOrder` runs one transaction whose **first** statement is `INSERT INTO idempotency ... ON CONFLICT (customer_id, idem_key) DO NOTHING`. Postgres makes a concurrent insert of the same key wait for the first transaction:
  - if the first commits, the second sees 0 rows inserted, rolls back having written nothing, and reads the committed row;
  - if the first rolls back, the second's insert succeeds.
  The `order_id` foreign key is `DEFERRABLE INITIALLY DEFERRED`, so the key can be claimed before the order row exists. It is checked at COMMIT.
- **One transaction:** the idempotency claim, the order, its items (one batch) and the first `order_history` row (trigger `OrderCreated`). Task 06 adds the outbox row at the marked place in the same transaction.
- **Replay returns the original:** the original body is **rebuilt from immutable data**, not stored as a JSON copy. Id, customer, items, total, currency and `created_at` (the database clock, returned with `RETURNING`) never change, and the creation status is the first history row. `updatedAt` = `createdAt`, the flags are false, and the reason is null. A test moves the order to STOCK_RESERVED and checks that the replay is still deep-equal to the first response. Trade-off: if the Order JSON gains a field, its "as created" value must be defined. The alternative, a stored response blob, would put HTTP concerns in the store.
- **Compare-and-set guards status AND cancel_requested:** `UPDATE orders SET ... WHERE id=$1 AND status=$2 AND cancel_requested=$7`. Rule 5 asks for the status guard, and this is stricter. A deferred cancel changes only the flag, so a PaymentConfirmed computed from the old snapshot would otherwise still match and drop `CANCEL_AFTER_CHARGE`. Zero rows returns `ErrConcurrentUpdate`, and the caller re-reads.
- **Effects before Task 06:** `ApplyTransition` returns `ErrEffectsNotSupported` and writes nothing if an outcome asks for an event. Dropping an event silently would be worse. Task 06 replaces the guard with the outbox insert.
- **Schema additions beyond the task text:**
  - `order_history.reason`, because the history contract exposes `reason`.
  - `order_items.line_no`, to keep the order in which lines were sent.
  - `idempotency.created_at`.
  - CHECK constraints that mirror contracts/ (states, reasons, triggers, SKU, quantity, currency, positive amounts up to 2^53-1).
  - `order_history.at` uses `clock_timestamp()` so entries written in one transaction do not tie.
- **Integration tests:** they run against the real compose Postgres as `orders_svc`, through `internal/store/storetest`. Each test uses a fresh customer id and deletes its rows afterwards. `dev.ps1 test` passes `ORDERS_DB_PASSWORD` (and `POSTGRES_HOST_PORT`) from `.env` and sets `ORDERFLOW_INTEGRATION=require`, so a missing database fails the run. A bare `go test` without the password skips them with a message.

## ADR-019: Orchestrator HTTP API: stdlib server and JWT, error mapping

- **Date:** 2026-11-29 (Task 05)
- **Server:** `net/http` with Go 1.22+ method patterns (`POST /orders`, `GET /orders/{id}`, ...). No router library. Any unmatched route, **including a known path with the wrong method**, returns a contract-shaped `404 NOT_FOUND`, because 405 is not in the contract's status list.
- **JWT with the standard library, no dependency:** `crypto/rsa.VerifyPKCS1v15` over SHA-256 of the exact `header.payload` bytes received.
  - `alg` must be exactly `RS256`, which refuses `none` and HS256 "signed" with the public key (alg confusion; both are tested).
  - Claims are parsed only after the signature verifies.
  - `exp` is required; `nbf` and `iat` are checked when present, with **30 s leeway** (`JWT_LEEWAY`).
  - `iss` must equal `JWT_ISSUER` (default **`orderflow-api-identity`**), and `aud` (a string or an array) must contain `JWT_AUDIENCE` (default **`orderflow`**). These values are not in contracts/ yet; the gateway (Task 07) must sign with the same values.
  - `sub` must be a UUID and `role` one of `customer | support | ops_admin`. Every failure returns the same 401 body, and the reason goes only to the log.
  - The key is `keys/public.pem` (`JWT_PUBLIC_KEY_PATH`), SPKI, at least 2048 bits.
- **Roles:** `POST /orders` is for customers only (others get 403). Reads are owner-scoped for customers: another customer's order returns a 404 identical to a missing order. `support` and `ops_admin` can read any order. Cancel allows customer and ops_admin, and support gets 403.
- **Correlation id:** the Orchestrator reads `X-Correlation-Id` from the gateway, and **generates a UUID when it is missing or malformed**. It echoes the id on every response and in every error body, puts it in the request log line, the use-case log line and `order_history.correlation_id`. (Only the gateway ignores client-supplied values.)
- **Error mapping:**
  - intake `ValidationError` and bad JSON (unknown fields, wrong types, trailing data, more than 64 KiB, wrong Content-Type) → `400 VALIDATION_FAILED`;
  - a missing or malformed `Idempotency-Key` → `400 IDEMPOTENCY_KEY_MISSING`, checked before the body is read;
  - `ErrIdempotencyConflict` → `409 IDEMPOTENCY_KEY_REUSED`;
  - `store.IsUnavailable` (connect errors, network errors, deadline, SQLSTATE 08/53/57P0x) or the request's own 5 s timeout → `503 UPSTREAM_UNAVAILABLE`;
  - anything else → `500 INTERNAL` with the fixed message `internal error`.
  The real error is logged and never returned. A recover middleware turns a panic into the same 500.
- **Temporary 501:** `POST /orders/{id}/cancel` returns `501 NOT_IMPLEMENTED` (`TODO(Task 16)`) after authentication and the role check. The user approved this: it is an internal route, contracts/ is unchanged, and Task 16 removes it.
- **Timestamps:** UTC with millisecond precision and a `Z` suffix, so a replay serializes exactly like the first response.
- **Process:**
  - `cmd/orchestrator/main.go` only wires the parts together.
  - Migrations run at startup.
  - `/healthz` is liveness and checks nothing.
  - `/readyz` pings the database with a 2 s timeout.
  - JSON logs go to stdout through slog.
  - Server timeouts: ReadHeader 5 s, Read 10 s, Write 15 s, Idle 60 s.
  - SIGINT/SIGTERM triggers `Shutdown` with `ORCHESTRATOR_SHUTDOWN_TIMEOUT` (default 10 s).
  - The listen address defaults to `:8080` for the compose network; `dev.ps1 run-orchestrator` binds `127.0.0.1:8080`.
- **Dev tools:** `scripts/dev-token.mjs` signs DEV-ONLY tokens with `keys/private.pem` (Node crypto only, synthetic users alice, bob, sam (support) and olga (ops_admin)). `scripts/demo-orders.ps1` runs 8 PASS/FAIL steps against a running instance.

## ADR-020: Transactional outbox and a single-leader relay (franz-go)

- **Date:** 2026-11-29 (Task 06)
- **Kafka client:** `github.com/twmb/franz-go` **v1.22.3** (2026-11-09), the pure-Go client suggested in the task. It is widely used, has no cgo (unlike confluent-kafka-go, which needs librdkafka), and offers idempotent producing and synchronous `ProduceSync`.
- **Producer settings:**
  - `RequiredAcks(AllISRAcks())`, i.e. acks=all;
  - idempotent writes, which are franz-go's default and require acks=all;
  - `StickyKeyPartitioner(nil)`, the same murmur2 key hashing as the Java client;
  - `ProducerLinger(0)`;
  - delivery timeout 30 s.
  Auto topic creation stays off (franz-go's default; the broker also has it disabled).
- **Outbox table:** `orders.outbox(seq identity, event_id unique, topic, msg_key, event_type, payload json, created_at, published_at)`.
  - `payload` is `json`, not `jsonb`, so the bytes published are exactly the bytes serialized.
  - `msg_key` holds the orderId, so the relay never parses the payload.
  - A partial index on `seq WHERE published_at IS NULL` serves the relay's single query.
- **Same transaction:**
  - `CreateOrder` inserts OrderCreated after the history row, inside the transaction of Task 04.
  - `ApplyTransition` now writes one outbox row per Effect (OrderConfirmed / OrderCancelled). Task 04's `ErrEffectsNotSupported` guard is removed.
  - The envelope's `occurredAt` is the database clock of the change (`created_at`, or `RETURNING updated_at`).
  - `causationId` = `correlationId` for OrderCreated (HTTP-caused). For transitions, the caller passes a `store.Cause`.
- **Why seq order is safe per order:** identity values are taken at insert time, while transactions commit in their own order. Across *different* orders, seq order can differ from commit order, and that is harmless: only per-key order matters, and the relay always reads `WHERE published_at IS NULL`, never a "last seq" cursor, so a late-committing lower seq is still published. Within *one* order, every transaction that writes its event locks the order row first (the INSERT, or the compare-and-set UPDATE, which comes first in `ApplyTransition` for this reason). A second transaction for the same order therefore takes its seq only after the first commits.
- **Relay:**
  - **Leader:** `pg_try_advisory_lock(RELAY_LOCK_KEY)` on a **dedicated** `pgx.Conn`, not a pool connection: the lock belongs to that session. All outbox reads and updates run on that same connection, so if the session dies, the lock is released and the next query fails. The relay steps down instead of publishing as a "ghost leader". Followers retry the lock every 4 poll intervals.
  - **Publishing:** read up to `RELAY_BATCH_SIZE` rows `ORDER BY seq`, and for each row send synchronously, wait for the ack, then `UPDATE ... SET published_at = now() WHERE seq = $1 AND published_at IS NULL`.
  - **On a send error:** keep the lock and retry the **same** row after a backoff; never skip ahead. On a database error, step down.
  - **Guarantee:** at-least-once with per-order ordering. A crash between the ack and the UPDATE republishes one row, and consumers dedupe by `eventId` (rule 3).
- **Shutdown order:** HTTP drains first, then the relay context is cancelled, then the producer and pool close.
- **Config:** `KAFKA_BROKERS` (127.0.0.1:9092), `RELAY_ENABLED` (true), `RELAY_LOCK_KEY` (7351662140021), `RELAY_POLL_INTERVAL` (250ms), `RELAY_BATCH_SIZE` (100).
- **Packages added:**
  - `internal/events`: envelope builders, no I/O.
  - `internal/events/contracttest`: a test helper that runs `scripts/validate-contracts.mjs --event`.
  - `internal/relay` was already in the layout.
  - `validate-contracts.mjs` gained `--event <file>...`, where an event must PASS a known schema.
- **Tests and their limits:**
  - The crash test stops relay A through the `AfterPublish` hook **after the Kafka ack and before the UPDATE**. That is the only state a SIGKILL can leave that matters. It is an in-process simulation, not an OS-level kill.
  - The orchestrator's own `main_test` runs with `RELAY_ENABLED=false`, so no second relay competes with the relay tests running in parallel. The relay wiring in `main` is exercised by `scripts/demo-outbox.ps1`.
  - Do not run `dev.ps1 run-orchestrator` while `dev.ps1 test` runs, for the same reason.

## ADR-021: Gateway stack: NestJS 11, TypeScript 6, pinned dependencies

- **Date:** 2026-12-01 (Task 07)
- **Context:** `services/api-identity` is the NestJS gateway. Every dependency must be well known, pinned exactly, and released at least two weeks earlier (cutoff 2026-11-17).
- **Decision:** runtime dependencies, pinned in `package.json` (`save-exact`) with `package-lock.json` committed:
  - `@nestjs/common`, `@nestjs/core`, `@nestjs/platform-express` **11.2.10** (2026-11-12): the framework CLAUDE.md names. **Not 12.x:** NestJS 12 ships as ESM only, and Jest's CommonJS runtime (through ts-jest) cannot load it (`Must use import to load ES Module`). The 11.x line is still maintained (11.2.12 came out 2026-11-25) and is CommonJS.
  - `express` **5.2.1**: the exact version `@nestjs/platform-express` 11.2.10 depends on, so there is one copy. It is used directly for `express.json()`.
  - `class-validator` **0.15.1** and `class-transformer` **0.5.1**: the DTO validation CLAUDE.md requires.
  - `reflect-metadata` **0.2.2** and `rxjs` **7.8.2**: Nest peer dependencies.
  - `pino` **10.4.0**: JSON logs (CLAUDE.md style). It is used directly. nestjs-pino and pino-http were not needed (see ADR-024).
  - `argon2` **0.45.2**: argon2id hashing (node-argon2, with prebuilt binaries for Windows and Linux).
  - `pg` **8.23.1**: the standard Postgres driver.
- **Dev dependencies:** `typescript` **6.0.3**. **Not 7.x:** both typescript-eslint 8.73 (`<6.1`) and ts-jest 29.4 (`<7`) refuse it. Also `jest` 30.5.2, `ts-jest` 29.4.15, `supertest` 7.3.2, `eslint` 10.15.0, `@eslint/js` 10.0.1, `typescript-eslint` 8.73.0 (type-checked recommended rules), `@types/node` 24.19.2 (matches the Node 24 runtime), `@types/express` 5.0.6, `@types/jest` 30.0.0, `@types/pg` 8.23.1, `@types/supertest` 7.2.1.
- **No JWT library:** see ADR-022.
- **tsconfig:** `strict`, `noImplicitOverride`, `noImplicitReturns`, `noUnusedLocals/Parameters`, CommonJS output, decorators with metadata (Nest DI).
- **Known noise:** `npm install` warns that `glob@10` is deprecated. It is a transitive dev dependency of Jest, never shipped.
- **Consequences:** `.\scripts\dev.ps1 test-gateway` runs eslint, `tsc --noEmit` and jest, and runs `npm ci` when the lockfile is newer than `node_modules`. Moving to Nest 12 later means switching the test runner to native ESM. That is a separate change.

## ADR-022: Gateway JWTs with node:crypto; iss and aud fixed in contracts/

- **Date:** 2026-12-01 (Task 07)
- **Decision:** `TokenService` signs and verifies RS256 with `crypto.sign/verify('sha256', ..., rsaKey)` and no JWT library. This mirrors the Orchestrator's stdlib verifier (ADR-019), so both sides apply the same checks:
  - shape: 3 base64url segments;
  - `alg` is exactly `RS256`, so `none` and HS256-with-the-public-key (alg confusion) are refused; a `crit` header is refused;
  - the signature is checked over the exact bytes received, and the claims are parsed only afterwards;
  - `iss`, then `aud` (a string or an array), then `exp` (required), `nbf` and `iat` with 30 s leeway, `sub` a UUID, `role` in the three roles.
  The reason for a rejection goes to the log only. The client always gets the same `401 UNAUTHENTICATED` body.
- **Keys:** `JWT_PRIVATE_KEY_PATH` (default `keys/private.pem`; `dev.ps1` passes an absolute path). The public key is derived from the private key, so the gateway reads one file. The key must be RSA with at least 2048 bits.
- **iss/aud:** `orderflow-api-identity` and `orderflow` are now written into contracts/http.md. They match the Orchestrator defaults (`JWT_ISSUER`, `JWT_AUDIENCE`) exactly, so no Go change was needed. `test/interop.e2e.spec.ts` proves it against the running Orchestrator: a gateway token on `GET /orders/{random uuid}` returns 404, and the same request without a token returns 401.
- **Guards are global** (`APP_GUARD`: JwtAuthGuard, then RolesGuard). `@Public()` opens a route (only login). A non-public route without `@Roles` is denied with 403, so a forgotten decorator fails closed.
- **The gateway does not check order ownership.** The Orchestrator does (rule 16). The gateway forwards the `Authorization` header unchanged (Task 08).

## ADR-023: Login, users table, argon2id parameters, seed users

- **Date:** 2026-12-01 (Task 07)
- **Users table:** `identity.users(id uuid PK default gen_random_uuid(), username text UNIQUE, password_hash text, role text, created_at timestamptz)`, with CHECKs on the role set, the username pattern, and `password_hash LIKE '$argon2id$%'` (a plaintext or bcrypt value cannot be stored by mistake).
- **Migrations:** a small in-code runner (`src/users/migrations.ts`) applied at startup by the gateway itself, as `identity_svc`. It takes a session advisory lock, then applies each migration in its own transaction together with its `identity.schema_migrations` row. That is the same shape as goose in the Orchestrator, without adding a dependency for one table.
- **argon2id:** m=19456 KiB, t=2, p=1 (the OWASP minimum), about 30 ms per verify on the dev machine.
- **Same answer, same time:** login always runs exactly one argon2 verify. For an unknown username it verifies against a **dummy hash** of a random secret, made at startup with the same parameters. Both failures throw the same `401 INVALID_CREDENTIALS` body (only `correlationId` differs). Measured: wrong password median 33.7 ms, unknown user 33.8 ms (ratio 1.00). Without the dummy hash an unknown user answers about 50 times faster.
- **Seed users:** alice and bob (customer), sam (support), olga (ops_admin), with the **same UUIDs as `scripts/dev-token.mjs`**, so earlier dev tokens and orders still belong to the same people. Passwords come from `IDENTITY_SEED_PASSWORD_{ALICE,BOB,SAM,OLGA}` (at least 12 characters). Dev defaults are in `.env.example`, and `dev.ps1` falls back to `.env.example` for keys an older `.env` lacks. The seed is idempotent: a row whose hash already matches is left alone, and a changed password is re-hashed. It runs from `node dist/users/seed.cli.js` (dev only; `run-gateway` and the tests call it), never at login time.

## ADR-024: Gateway correlation id, request context and logging

- **Date:** 2026-12-01 (Task 07)
- **Middleware order** (`src/app.factory.ts`, shared by `main.ts` and the tests):
  1. `assignCorrelationId`: a new UUID per request, with any client value ignored. It is set on the response header immediately, so even a 400 for bad JSON carries it.
  2. `express.json` (64 KiB, strict).
  3. A body-parser error handler that returns the contract 400 instead of Express's HTML page.
  4. `bindRequestContext` enters an `AsyncLocalStorage` scope.
  5. The request log.
  6. Nest: guards, the `StrictValidationPipe`, the handler, and `AllExceptionsFilter`.
- **Why the context is bound after body parsing:** body-parser resumes on socket events, which run outside the request's async context. A scope entered before parsing would be lost.
- **Logging:** a single pino logger writes JSON to stdout. A `mixin` adds `correlationId` (and `orderId` once a handler sets it) to every line written inside a request, and Nest's own logger is routed through pino. Headers and bodies are **never** logged. Redaction of `password`, `token`, `accessToken`, `authorization` and `cookie` paths is a second line of defence. A test captures stdout during successful logins, failed logins and token rejections, and asserts that no password, token, signature, argon2 hash, `Bearer ` or DB password appears.
- **Validation:** `StrictValidationPipe` is `ValidationPipe` with `whitelist`, `forbidNonWhitelisted` and `forbidUnknownValues`. A body that is not a JSON object (array, string) is rejected first. Every failure is `400 VALIDATION_FAILED` with the first constraint message and its field path.

## ADR-025: Gateway forwarding, retry policy, error relay and rate limiting

- **Date:** 2026-12-01 (Task 08)
- **New dependencies** (pinned, at least two weeks old):
  - `undici` **7.30.2** (2026-11-05): the HTTP client CLAUDE.md names. Not 8.x, which is newer than the cutoff. It gives a dedicated `Agent` (connection pool) with connect, headers and body timeouts, and an `AbortSignal`.
  - `ioredis` **6.0.0** (2026-07-31): the most widely used Node Redis client. It is CommonJS and supports `defineCommand` for Lua scripts (EVALSHA with a fallback). 6.1.0 is newer than the cutoff.
- **One 3 s deadline per call, retry included** (`ORCHESTRATOR_TIMEOUT_MS`). `AbortSignal.timeout(3000)` is shared by both attempts, so a client never waits longer than 3 s, and a timeout returns `503 UPSTREAM_UNAVAILABLE`. A timeout is **never** retried, because the Orchestrator may still be working on the request.
- **Retry (at most one):** only on `ECONNREFUSED`, `ECONNRESET`, `UND_ERR_SOCKET` or `EPIPE` raised by `request()` itself. undici resolves `request()` when the response headers arrive, so such an error always means no response was received. Retry is allowed only for **GET** (reads) and **POST /orders**: the same `Idempotency-Key` makes a repeated create return the original order (rule 10). **Cancel and reconcile are never retried**, because they change state and have no idempotency key. The retry reuses the same `X-Correlation-Id`.
- **Forwarded headers:** `Authorization` unchanged (the Orchestrator re-verifies it, rule 16), `Idempotency-Key` unchanged, and the gateway's own `X-Correlation-Id`. No other client header is forwarded.
- **Relay rules** (`clients/order-service/relay.ts`):
  - 2xx: the status, `Location` and the **body bytes** pass through unchanged, so an idempotent replay is byte-identical to the first response.
  - 4xx with a public status: the Orchestrator's `error` and `message` pass through (it is our own service and its bodies are contract-shaped), rebuilt as exactly `{error, message, correlationId}` with the gateway's id. Any other field is dropped.
  - 4xx outside the public list: 405 becomes 404, anything else becomes 400, each with that status's default body.
  - 5xx: never passed through. 502, 503 and 504 become `503 UPSTREAM_UNAVAILABLE`; anything else becomes `500 INTERNAL "internal error"`.
  - Connection or timeout failures become 503.
- **Temporary 501 (cancel only):** `POST /orders/{id}/cancel` passes the Orchestrator's `501 NOT_IMPLEMENTED` through unchanged, as Task 08 requires. This is a deliberate, temporary exception to the public status list. It mirrors ADR-019, and Task 16 removes both. No other route can return 501.
- **Validation at the gateway (no upstream call):**
  - DTOs as in contracts/http.md, with whitelisting applied to nested items too;
  - duplicate SKUs are a 400 (JSON Schema cannot express this, ADR-010);
  - `Idempotency-Key` is checked by a route guard, which runs before body validation as in the Orchestrator;
  - a non-UUID order id is a 404, because the read endpoints have no 400;
  - `limit` is 1 to 100.
  The roles in the contract table are enforced at the gateway as well as in the Orchestrator.
- **Rate limit:**
  - A Lua token bucket runs atomically in Redis and uses Redis `TIME`, so there is no read-then-write race between instances and no clock skew.
  - Keys: `rl:user:<sub>` for authenticated routes (30 burst, 5/s), and `rl:login:<socket IP>` for login (10 burst, one every 5 s). `X-Forwarded-For` is ignored, because the gateway is the edge.
  - When the bucket is empty: `429 RATE_LIMITED` with `Retry-After` (whole seconds, at least 1).
  - The guard runs after JwtAuthGuard, so the user bucket is keyed by a verified `sub`.
  - **Fail open:** the client has no offline queue, no command retries and a 250 ms command timeout. When Redis is down, a call fails within milliseconds, the request is allowed, and a `rate_limit_fail_open` warning is logged (at most one every 10 s, with a count of the ones suppressed).
  - Redis is used for nothing else, so the optional 2-second status cache from rule 15 is not built.
- **Logging:** `upstream_call` and `upstream_error` lines carry the method, path, status, attempt and duration. The request line carries `orderId` from the path, or from the created order's body.

## ADR-026: Inventory stack: Spring Boot 4.1.2, Maven 3.9.16 wrapper, JDK 21 enforced

- **Date:** 2026-12-01 (Task 09)
- **Versions** (each at least two weeks old):
  - Spring Boot **4.1.2** (2026-10-22). Not 4.1.3 or 4.2.0, which came out 2026-11-19.
  - Starters: `webmvc`, `jdbc`, `actuator`, `flyway`, plus `flyway-database-postgresql` and the `postgresql` driver, all versions managed by the Boot BOM. Tests use only `spring-boot-starter-test` (JUnit, AssertJ) and the JDK `HttpClient`, so no MockMvc or RestTestClient module is needed.
  - Maven wrapper 3.3.4 (`only-script`) pinned to **Maven 3.9.16** (2026-05-13) with `distributionSha256Sum`, so the wrapper refuses a tampered download. The SHA-256 was computed from a download whose SHA-512 matched Maven Central's published one. Not 3.10.2 (2026-11-18, too new).
  - The wrapper scripts came from start.spring.io (Apache Maven Wrapper 3.3.4). `.gitattributes` keeps `mvnw` LF and `*.cmd` CRLF.
- **JDK 21 only:**
  - `maven-enforcer-plugin` `requireJavaVersion [21,22)` fails at `validate` with a message naming the JVM it found. Proven: with the global JAVA_HOME (`jdk-24`), `mvnw validate` fails with "inventory must be built with JDK 21, but Maven is running on C:\Program Files\Java\jdk-24".
  - `dev.ps1 test-inventory` and `run-inventory` find a `jdk-21*` folder under `C:\Program Files\Eclipse Adoptium` or `C:\Program Files\Java` (or use `INVENTORY_JAVA_HOME`). They set `JAVA_HOME` and `PATH` **for their own process only** and restore them afterwards. The user's global JAVA_HOME is never changed.
- **Data access:** plain SQL through `JdbcClient` (no JPA), with constructor injection. There is one repository per table group: `StockRepository`, `ReservationRepository`, `InboxRepository`, `OutboxRepository`.
- **Flyway:** runs at startup as `inventory_svc` with `schemas`/`default-schema` = `inventory` and `create-schemas: false`, because `db/init.sql` owns schema creation. `flyway_schema_history` lives in `inventory`.
- **Schema beyond the task text:**
  - `stock.sku` has a CHECK with the contract's SKU pattern;
  - `updated_at` and `created_at` are `NOT NULL DEFAULT now()`;
  - partial index `outbox_unpublished_seq_idx ON outbox(seq) WHERE published_at IS NULL`;
  - `payload json`, not `jsonb`, so the exact serialized bytes are what gets published (a test stores odd spacing and reads it back byte for byte).
- **Test-only seed endpoint:** `web.StockAdminController` is `@Profile("test")`, offering `PUT /test/stock/{sku}` and `GET /test/stock/{sku}`. `DefaultProfileTest` proves that with no active profile the bean is absent and both routes return 404. The live `run-inventory` also gives 404. Actuator exposes `health` only.
- **Config:** `INVENTORY_DB_HOST/PORT/NAME/USER/PASSWORD` (no password default), `INVENTORY_DB_MAX_CONNS`, `INVENTORY_HTTP_ADDRESS` (0.0.0.0; `run-inventory` uses 127.0.0.1) and `INVENTORY_HTTP_PORT` (8081).
- **Windows note:** the first `mvnw` runs can fail with "The process cannot access the file because it is being used by another process" while Maven renames a freshly downloaded jar, because antivirus is scanning it. Re-running continues where it stopped. Once `~/.m2` is filled it does not recur.
- **Not yet:** the Kafka listener (`messaging.in`) and the relay (`messaging.out`) come in Tasks 13 and 14.

## ADR-027: Atomic reservation: conditional UPDATE, SKU lock order, savepoint on rejection

- **Date:** 2026-12-01 (Task 10)
- **Context:** A reservation is all or nothing across up to 50 lines. A rejected order must leave stock unchanged, yet Task 11 must still record the rejection (the inbox row plus an InventoryRejected outbox row) atomically with "nothing changed".
- **Decision: a savepoint, not two transactions.** `ReservationService.reserve` runs its writes in a `TransactionTemplate` with `PROPAGATION_NESTED`:
  - Inside a handler's `@Transactional` method (Task 11), Spring's `DataSourceTransactionManager` turns this into a **JDBC SAVEPOINT**.
  - On the first failing line, the service calls `setRollbackOnly()` on the nested status and returns `Rejected`. Spring rolls back **to the savepoint only**: the reservation row and the decrements of earlier lines disappear, while the outer transaction (with the inbox row written before it) continues and later commits together with the InventoryRejected outbox row.
  - Called on its own (as in Task 10's tests), NESTED just starts and ends its own transaction.
- **Why not "roll back, then a second short transaction":**
  - Two transactions leave a window. A crash between the rolled-back attempt and the second transaction loses the rejection, and the Kafka offset handling would then have to cover two commits.
  - With one transaction there is one commit, so either the rejection and the inbox row exist, or neither does and the event is re-read.
  - The savepoint costs one extra round trip on the reject path only.
- **Order of operations in `reserve`:**
  1. Validate: duplicate SKUs are a caller error (`IllegalArgumentException`, a permanent failure for Task 13). A quantity outside 1 to 1000 is `Rejected(INVALID_QUANTITY)` before any write. Then sort the lines by SKU.
  2. `INSERT INTO reservations ... ON CONFLICT (order_id) DO NOTHING`. Zero rows means the order already has a reservation, and the service returns `AlreadyExists` with its status and lines **without touching stock** (idempotent per order). A concurrent attempt for the same order blocks on the unique index until the first one ends.
  3. For each line in SKU order, run ONE statement: `UPDATE stock SET available = available - ?, updated_at = now() WHERE sku = ? AND available >= ?`, then check the rows affected. If it is 0, `SELECT EXISTS(...)` only **labels** the failure (`UNKNOWN_SKU` or `OUT_OF_STOCK`); it decides nothing about stock.
  4. Insert the `reservation_items` rows.
- **Deadlocks:** every transaction locks stock rows in ascending SKU order, so two orders over {A, B} queue on A instead of each holding one row and waiting for the other (Postgres would abort one with 40P01).
- **Rejection reasons:** `OUT_OF_STOCK`, `UNKNOWN_SKU`, `INVALID_QUANTITY` (defensive). The rejected `sku` is the first failing line **in SKU order**.
- **Result type:** the sealed `ReserveResult` = `Reserved(reservationId, items)` | `Rejected(reason, sku)` | `AlreadyExists(reservationId, status, items)`.
- **Evidence:**
  - 50 concurrent 1-unit reservations on 10 units, repeated 10 times: always 10 Reserved, 40 Rejected, final stock 0, and reserved total = initial - final.
  - 5 rounds of 40 concurrent orders with opposite SKU order: no deadlock.
  - 8 concurrent reserves of one order: 1 Reserved, 7 AlreadyExists, one decrement.
  - Partial-failure tests and the savepoint-inside-an-outer-transaction test.
- **Mutation test:** in a scratch copy, `tryDecrement` was replaced by SELECT available, a check in Java, then `UPDATE ... SET available = <absolute value>`. The concurrency test then failed **10 of 10** repetitions (`[Reserved] expected: 10L but was: 50L`): every buyer read the same stock and the updates overwrote each other. The real code was not changed.

## ADR-028: Inventory handlers, inbox, "answer once" and envelope validation

- **Date:** 2026-12-01 (Task 11)
- **Handlers** (`domain/`), each **one `@Transactional` method**, called directly by tests (Kafka comes in Task 13):
  - `ReserveStockHandler.handle(EventMeta, items)` handles OrderCreated. It inserts the inbox row, reserves (or rejects), then writes InventoryReserved or InventoryRejected to the outbox.
  - `ReleaseReservationHandler.handle(EventMeta)` handles OrderCancelled. It inserts the inbox row, runs `UPDATE reservations SET status='RELEASED' WHERE order_id=? AND status='RESERVED' RETURNING id`, and **only if a row comes back** adds the quantities back (lines in SKU order, the same lock order as reserve) and writes InventoryReleased.
  - `CommitReservationHandler.handle(EventMeta)` handles OrderConfirmed. It inserts the inbox row and moves RESERVED to COMMITTED. No event, because the contract has no InventoryCommitted.
  - `EventMeta(eventId, orderId, correlationId)` is all a handler needs from the incoming envelope. Task 13's listener builds it after validation.
- **Inbox first** (rule 3): `INSERT INTO processed_events ... ON CONFLICT DO NOTHING`. Zero rows means a duplicate, so the handler returns `DUPLICATE_EVENT` having changed nothing. `ON CONFLICT` is used instead of catching the unique violation because in Postgres a caught error still aborts the transaction.
- **Release with no reservation** publishes nothing. contracts/events.md is explicit: InventoryReleased is "not emitted if there was nothing to release". The inbox row is still written, so a redelivery is a duplicate.
- **Answer once** (the user chose this in Task 11): **Inventory answers each order at most once.** A later OrderCreated for an order it already answered (RESERVED, COMMITTED, RELEASED or REJECTED), even one with a **new eventId**, is recorded in the inbox, changes no stock, emits no event, and logs `warn` with eventId, orderId, correlationId and the existing status (`ALREADY_ANSWERED`).
  - **Why:** the Orchestrator writes OrderCreated once, and the relay republishes the same eventId, so a new eventId is a producer anomaly (a bug or a manual replay). Re-reserving after a release would silently hold stock for a cancelled order. Re-reserving after a rejection would hold stock for an order already ended as `REJECTED_OUT_OF_STOCK` that nobody would ever release.
  - **How:** migration **V2** adds `REJECTED` to `reservations.status`. A rejected order keeps its row (with no lines) as a **tombstone**, so `UNIQUE(order_id)` now covers every answered order.
- **Amends ADR-027:** `reserve()` now claims the order's row in the **outer** transaction *before* the savepoint. Only the decrements and lines run under the savepoint. On rejection it rolls back to the savepoint, then runs `UPDATE ... SET status='REJECTED'` on the same row. The order's slot is never free between the attempt and the tombstone, so even a concurrent duplicate cannot slip in. An INVALID_QUANTITY rejection also leaves a tombstone. Rejecting still changes no stock.
- **Envelopes** (`InventoryEventWriter`):
  - `producer: "inventory"`, `version: 1`, a fresh eventId;
  - `msg_key` = orderId;
  - `correlationId` copied from the incoming event; `causationId` = the incoming eventId;
  - `occurredAt` = the database clock of the transaction (`now()`, UTC, milliseconds, `Z`), the same choice as the Orchestrator (ADR-020);
  - serialized with a plain Jackson 3 `JsonMapper` (from the Boot BOM, no new dependency) from string, number, list and map values only.
- **Contract validation in Java tests:** **call the Node validator** (`node scripts/validate-contracts.mjs --event <files>`), the same validator as `dev.ps1 contracts` and the Go contracttest (ADR-020), instead of adding a Java JSON Schema library.
  - **Why:** one validator means one interpretation of the draft 2020-12 schemas (`unevaluatedProperties`, formats) across all languages, and no new pinned dependency.
  - **Cost:** the tests need node plus `scripts/node_modules`. `dev.ps1 test-inventory` now runs `Ensure-ValidatorDeps`, and the tests **fail** (they do not skip) when the validator is missing.
  - `ContractValidatorTest` is a negative control: a wrong `producer` and an extra top-level field are both rejected.
- **Failure injection:** `HandlerFailureTest` uses `@MockitoSpyBean` to make the outbox insert (the **last** write) throw. After a failed reserve, rejection or release there is no stock change, no reservation or tombstone, no inbox row and no outbox row, and the redelivered event then succeeds.

## ADR-029: Vertical-slice demo: own its processes, never kill others

- **Date:** 2026-12-01 (Task 12)
- **Decision:** `scripts/demo-vertical-slice.ps1` is the one command for the Week 2 slice.
  - It builds the Orchestrator to a temporary `.exe` and runs the gateway's compiled `dist/`, each started with `Start-Process -PassThru`. Env vars are set for that child only and restored at once. Logs go to a temporary folder, which the script prints.
  - It **refuses to start** if 8080 or 3000 is already in use. It never kills a process it did not start.
  - In `finally` it stops exactly the processes it started and checks that both ports are free. If the containers were **not** running before, it runs `docker compose stop` (data kept); `-KeepPlatform` skips that.
  - It reuses existing pieces instead of new code: `dev.ps1 up`, the gateway seed CLI, `validate-contracts.mjs --event`, the console consumer (as in `demo-outbox.ps1`), and `dev.ps1 test-inventory` for the inventory step (`-SkipInventoryTests` to skip it).
- **Why build binaries instead of `dev.ps1 run-*`:** `go run` and `npm` start child processes, and stopping the parent can leave the real server orphaned on its port. A built `.exe` and `node dist/main.js` are each a single process whose PID is the server.
- **PS 5.1 note:** `Start-Process -PassThru` reports `ExitCode` only if `.Handle` was read while the process ran. `Start-Tracked` reads it.
- **Evidence:** both paths pass. With the platform already up it is left running. Starting from stopped containers, the demo starts them and stops them again (all three `exited` afterwards).

## ADR-030: Inventory Kafka consumer: manual ack after commit, DLQ, endless back-off

- **Date:** 2026-12-02 (Task 13)
- **Dependency:** `spring-boot-starter-kafka`, with versions managed by the Spring Boot 4.1.2 BOM: **spring-kafka 4.1.2**, **kafka-clients 4.2.2**. These clients support brokers 2.1 and later, so they work with our 3.9.1 broker. No version is pinned by hand.
- **Consumer** (`messaging.in.KafkaConsumerConfig`):
  - `enable.auto.commit=false`, `auto.offset.reset=earliest`, AckMode **MANUAL_IMMEDIATE** with sync commits;
  - raw `byte[]` key and value, so a poison record is forwarded byte for byte;
  - `max.poll.records=50`;
  - **concurrency 3**, one thread per partition. One key always maps to one partition and so to one thread, which keeps per-order order (rule 8).
  - Group id defaults to `inventory-orders` (`INVENTORY_KAFKA_GROUP_ID`). contracts/topics.md was updated to this name with the user's approval. Topic and DLQ names come from config, so tests can use temporary topics.
- **The ack is the last step** (`OrdersEventListener`, rule 4). `ack.acknowledge()` runs only after one of:
  - (a) the handler returned, which means its `@Transactional` method committed;
  - (b) a poison record was produced to the DLQ and the broker acknowledged it (`send().get()`);
  - (c) an unknown or not-yet-routed type was skipped.

  An exception anywhere else means no ack.
- **Validation in Java** (`EnvelopeParser`), mirroring contracts/schemas:
  - `NOT_JSON`: not one JSON object. This includes invalid UTF-8, duplicate keys and trailing tokens.
  - `ENVELOPE_INVALID`: the nine fields and their formats. This is checked even for unknown types: an invalid envelope is poison, an unknown type is not.
  - `KEY_MISMATCH`: the record key differs from the envelope `orderId`.
  - `DATA_INVALID`: a known (type, version) whose `data` breaks its schema, including a quantity outside 1 to 1000 or the wrong producer. So `INVALID_QUANTITY` stays only a defensive branch in the domain.
  - **Tolerant reader:** unknown extra fields are ignored (contracts/events.md, "Versioning"). An optional field added by a producer never sends records to the DLQ. This is a deliberate difference from the closed producer-side schemas.
- **DLQ** (`DeadLetterPublisher`):
  - The original key and value go to `orderflow.orders.v1.dlq` with the **contract headers** (the user chose them over the task's names): `x-dlq-reason`, `x-dlq-error` (one line, at most 300 characters, no stack trace), `x-original-topic`, `x-original-partition`, `x-original-offset`, `x-dlq-consumer`, `x-dlq-at`.
  - The producer uses acks=all and idempotence, and the send is synchronous. If the DLQ send fails, the exception propagates with no ack, so the record is retried.
  - Duplicate SKUs (`IllegalArgumentException` from the handler, whose transaction has rolled back) go out as `HANDLER_FAILED`.
- **Transient failures** (`KafkaErrorConfig`):
  - A `DefaultErrorHandler` uses `ExponentialBackOff`: 500 ms, x2, capped at 30 s, with unlimited attempts and elapsed time. It seeks back the failed record and everything after it, which keeps the order.
  - `setClassifications(Map.of(), true)` makes **every** exception retryable, removing the built-in fatal list.
  - **Bug found and fixed during the task:** the first version called `defaultFalse(true)`, which made every exception *not* retryable. The recoverer ran each time, there was no back-off, and the attempt counter stayed at 1. The outage test now asserts attempts 1, 2, 3, 4 with gaps of about 0.5, 1 and 2 s.
  - The recoverer throws ("refusing to skip"), so even a STOP could never skip a record.
  - One WARN line per attempt with orderId, correlationId, topic, partition, offset and the root cause. The handler's own stack-trace logging is set to DEBUG.
- **Unknown (type, version):** a WARN line and an ack, with **no** `processed_events` row (contract rule).
- **Not routed yet (risk):** OrderCancelled and OrderConfirmed are validated, logged at WARN "not routed yet (Task 17)" and acknowledged with no inbox row. **Risk:** anything consumed in this window is not released or committed by Inventory once Task 17 ships, because its offset is already committed. Task 17 must either ship before real cancels happen, or reset `inventory-orders` to earliest. A replay is safe: handled OrderCreated events are inbox duplicates, and these events have no inbox row, so they would be processed.
- **Logging:** `logging.pattern.level` adds `[orderId=… correlationId=…]` from MDC to every line written while handling a record. `org.apache.kafka` logs at WARN, because the client dumps its whole config at INFO.
- **Test hook** (Task 18): `FailAfterCommitHook` is `@Profile("test")` **and** requires `inventory.test.fail-after-commit=true`.
  - Mode `throw` (default) fails the first N deliveries of each eventId after the commit, with N set by `inventory.test.fail-after-commit-times`.
  - Mode `halt` runs `Runtime.halt(99)`.
  - `HookAbsentInDefaultProfileTest` sets the property in the default profile and proves that no hook bean exists.
- **Tests on the real broker:**
  - Each Kafka test class creates temporary topics `test.<name>.<id>` and `.dlq` (3 partitions) and a unique group, then deletes them. This is the same reasoning as the probe topic (ADR-006): they exist for seconds and are not part of the contract.
  - `src/test/resources/application.properties` sets `inventory.kafka.consumer-enabled=false`, so tests that don't need Kafka never consume the real topic.
  - The database outage is simulated by wrapping the **real** Hikari DataSource so `getConnection()` throws while "down". The real database is untouched for other tests.
- **Live evidence:** `run-inventory` consumed the real `orderflow.orders.v1` from earliest: 338 records with lag 0 on all 3 partitions. The 246 demo orders were answered `InventoryRejected`, because no stock rows existed for the demo SKUs.

## ADR-031: Inventory outbox relay (Java mirror of the Go relay) and poison-row handling

- **Date:** 2026-12-02 (Task 14)
- **Same guarantees as ADR-020.** `messaging.out.OutboxRelay`:
  - **One leader:** `pg_try_advisory_lock(7351662140022)`; the Orchestrator's relay uses `…021`.
  - **A dedicated connection:** opened with `DriverManager`, **outside the Hikari pool**, so the pool can never hand the lock-holding session to anyone or recycle it. All outbox reads and updates run on it. When the session dies, the lock is released **and** the next statement fails, so the relay steps down instead of publishing as a ghost leader. At most the one row already sent can go out twice.
  - The connection has a 15 s network timeout, so a half-open TCP connection can't hang the leader.
  - Followers retry the lock every 4 poll intervals. Measured takeover after `pg_terminate_backend` of the leader's session: **210 ms**.
  - `SELECT ... WHERE published_at IS NULL ORDER BY seq LIMIT batch`, then for each row a **synchronous** send (acks=all, idempotence, `max.in.flight=1`, `linger.ms=0`, key = `msg_key`, topic = the row's topic), then `UPDATE ... SET published_at=now() WHERE seq=? AND published_at IS NULL`.
  - Timeouts are bounded (`max.block.ms`, `request.timeout.ms`, `delivery.timeout.ms` derived from `send-timeout-ms`), so a stopped broker makes sends fail instead of hanging.
- **Differences from the Go relay:**
  - **Back-off:** after a send failure the Go relay waits a fixed 1 s. The Java relay doubles from `retry-backoff-ms` up to `max-backoff-ms` (default 1 s to 30 s) per consecutive failure **of the same row**, and resets once that row goes out.
  - **Poison reporting** (the Gate #1 carry-over):
    - When one row fails `poison-threshold` times in a row (default 10), the relay logs **ERROR** with `seq`, `event_id` and the attempt count, and increments `inventory.outbox.poison_total` once per crossing.
    - The gauge `inventory.outbox.oldest_unpublished_age_seconds` (from `min(created_at)` of unpublished rows; NaN if the database is unreachable) shows the stall.
    - Both are visible at `/actuator/metrics`; actuator now exposes `health,metrics`.
    - **The row is never skipped:** skipping would publish later events of the same order before an earlier one. The relay keeps retrying with the capped back-off, so a fixed cause recovers on its own.
- **Configuration:** `INVENTORY_RELAY_ENABLED` (true), `INVENTORY_RELAY_LOCK_KEY`, `_POLL_INTERVAL_MS` (250), `_BATCH_SIZE` (100), `_RETRY_BACKOFF_MS` (1000), `_MAX_BACKOFF_MS` (30000), `_POISON_THRESHOLD` (10), `_SEND_TIMEOUT_MS` (30000).
- **Graceful shutdown:** `OutboxRelayRunner` is a `SmartLifecycle` with a late phase. `stop()` ends the loop (sleeps are interruptible), and that closes the dedicated connection, which **releases the lock**. The Kafka producer bean closes afterwards.
- **Test hook:** `FailBetweenSendAndMarkHook` is `@Profile("test")` **and** requires `inventory.test.fail-between-send-and-mark=true`. Modes are `throw` (fail the first N times per row; the relay steps down, resends and marks) and `halt`.
  - It targets only rows with `seq` greater than the maximum when the hook was created. In the first version, a backlog left over from the Task 13 live run (about 246 rows) made every old row pay the step-down cost, and the test timed out.
  - `HookAbsentInDefaultProfileTest` proves the hook is absent in the default profile even with the property set.
- **Relay tests use the real `orderflow.inventory.v1`**, because the outbox CHECK pins the topic. A test-only topic override would risk marking real rows "published" onto a test topic.
  - A reader captures the end offsets **before** each test and matches only that test's eventIds.
  - Test events are contract-valid InventoryReleased envelopes for random orderIds. The Orchestrator's consumer (Task 15) logs and commits unknown orders.
  - `src/test/resources` disables the relay by default, and relay test contexts use `@DirtiesContext`, so no cached relay publishes other tests' rows.
- **Broker outage test:** `RelayBrokerOutageTest` really runs `docker compose stop kafka`. With rows waiting, nothing is marked. After `start kafka`, all rows are published in seq order. The test always restarts the broker in `@AfterEach`.
- **Go carry-over:** the `OccurredAt` comment in `internal/events/envelope.go`, and the variable in `store.ApplyTransition` (`committedAt` became `txStartedAt`), now say what it is: `now()`, the **transaction start** time, not the commit time.

## ADR-032: Orchestrator inventory consumer and the inventory saga

- **Date:** 2026-12-02 (Task 15)
- **Consumer** (`internal/consumer`, franz-go v1.22.3, already used by the relay):
  - group `orchestrator-inventory`, topic `orderflow.inventory.v1`, DLQ `orderflow.inventory.v1.dlq`;
  - `DisableAutoCommit`, reset to the start, `BlockRebalanceOnPoll` (no partition is taken away mid-record; `AllowRebalance` runs after each polled batch), read_committed.
  - **One goroutine handles records strictly in order** and never moves to the next record until the current one succeeded. This keeps per-partition order and never skips.
- **Per record:**
  1. `Parse` validates structure in Go, mirroring `contracts/schemas`, and ignores unknown fields (tolerant reader). An invalid or unparsable record, `key != orderId`, or invalid data for a known type is sent to the DLQ: original key and value, the contract headers `x-dlq-reason` / `x-dlq-error` / `x-original-*` / `x-dlq-consumer` / `x-dlq-at`, acks=all, synchronous. Only then is the offset committed. If the DLQ send fails, the offset is not committed and the record is retried.
  2. An unknown (type, version) is logged and committed, with **no inbox row**.
  3. Otherwise `store.ProcessEvent` runs **one transaction**:
     - `INSERT INTO processed_events ... ON CONFLICT DO NOTHING` first; a conflict means a duplicate, which ends there.
     - `SELECT ... FROM orders WHERE id=$1 FOR UPDATE`.
     - The pure saga decision.
     - The existing guarded compare-and-set (`status` **and** `cancel_requested`), history and outbox (`applyInTx`, extracted from `ApplyTransition`).
     - `COMMIT`.
  4. **Only after `ProcessEvent` returns** does `CommitRecords` commit that record's offset, synchronously (rule 4). A failed offset commit is only logged: the record will be redelivered and the inbox makes it a no-op.
- **Why `FOR UPDATE` on top of the compare-and-set:** the decision is then made on the state that will actually be updated, so a cancel racing the result (Task 16) can't turn the event into a retry loop. The compare-and-set stays as the rule-5 guard.
- **Saga** (`internal/saga`, pure): `OnInventoryReserved` and `OnInventoryRejected(reason)` translate a fact into an `order.Event` and call `order.Transition`, which stays the single decider.
  - PENDING → STOCK_RESERVED, or PENDING → REJECTED_OUT_OF_STOCK for all three reasons. The reason goes into `statusReason` and the history row (ADR-010).
  - Any other state is `Applied=false`: logged as "late or stale result ignored", with only the inbox row written. That covers CANCELLED: Inventory handles OrderCreated before OrderCancelled on the same partition, so it releases the stock itself.
  - STOCK_RESERVED does **not** start payment (Week 4).
- **Unknown orderId:** the inbox row is written, a WARN line is logged, and the record is committed, never retried forever.
- **Transient errors** (database down, anything not poison): retried with back-off from 500 ms doubling to a 30 s cap (`CONSUMER_RETRY_INITIAL` / `CONSUMER_RETRY_MAX`), forever, no commit. Each attempt logs orderId, correlationId, partition and offset.
- **InventoryReleased** is recognized but **not routed yet** (Task 17): it is committed with no inbox row, so a later replay can still process it. This carries the same risk as ADR-030.
- **Inbox table:** `orders.processed_events(event_id uuid PK, processed_at)`, migration `00003`.
- **Crash hook without touching the production path:**
  - `consumer.Config.AfterDBCommit` is nil in production.
  - Tests set it to return `ErrSimulatedCrash`, which makes `Run` stop immediately without committing.
  - `main` wires `consumer.BuildTagHook()`, which is a no-op in a normal build. Only a binary built with `-tags testhooks` (Task 18) can be told to `os.Exit(99)` between the DB commit and the offset commit, via `ORCHESTRATOR_TEST_HALT_AFTER_DB_COMMIT=1`.
- **Config:** `CONSUMER_ENABLED` (true), `CONSUMER_GROUP`, `INVENTORY_TOPIC`, `INVENTORY_DLQ_TOPIC`, `CONSUMER_RETRY_INITIAL`, `CONSUMER_RETRY_MAX`. `cmd/orchestrator`'s own test sets `CONSUMER_ENABLED=false`. Shutdown order: HTTP drains, then the consumer stops after its current record, then the relay stops.
- **New test dependency:** `github.com/twmb/franz-go/pkg/kadm` **v1.20.0** (2026-11-09). It is franz-go's own admin package, and requires exactly our franz-go v1.22.3 and kmsg v1.15.1. Tests use it to create and delete temporary topics (`test.inventory.<id>` + `.dlq`, 3 partitions) and to read committed offsets.
- **End-to-end:**
  - `scripts/demo-saga-inventory.ps1` (`.\scripts\dev.ps1 demo-saga`) runs against `run-inventory -Profile test`, `run-orchestrator` and `run-gateway`. Orders reach STOCK_RESERVED, or REJECTED_OUT_OF_STOCK with OUT_OF_STOCK or UNKNOWN_SKU, in **0.4 s**.
  - `run-inventory` gained `-Profile <name>` (it sets `SPRING_PROFILES_ACTIVE` for that run), because seeding stock needs the test-profile endpoint.

## ADR-033: Order expiry and customer cancel (supersedes the temporary 501 of ADR-019 and ADR-025)

- **Date:** 2026-12-02 (Task 16)
- **The temporary 501 is gone everywhere:**
  - The Orchestrator handler, `codeNotImplemented` and its test are removed.
  - The gateway's `passThrough501` option and its test are removed.
  - `relay()` has no exceptions left: any upstream 5xx, a 501 included, becomes 500 INTERNAL, and a gateway test proves it.
  - **This supersedes** the "Temporary 501" parts of ADR-019 and ADR-025. Public status codes are back to 400/401/403/404/409/429/500/503 only.
- **Cancel use case** (`internal/cancel`, `store.Mutate`): one transaction.
  - `SELECT ... FOR UPDATE`, owner-scoped for customers (another customer's order is 404, rule 16), then the pure `order.Transition(order, CancelRequested{reason})`, then `applyInTx` (guarded compare-and-set on `status` **and** `cancel_requested`, history, outbox).
  - The reason comes from the role, never from a body: customer gives `CUSTOMER`, ops_admin gives `OPS`, support gets 403. These are the exact contract names; the task text's "CUSTOMER_REQUEST" does not exist in contracts/events.md.
  - PENDING or STOCK_RESERVED: **200**, the order CANCELLED, and an OrderCancelled outbox row (causationId = the request's correlationId).
  - PAYMENT_PENDING or PAYMENT_UNKNOWN: **202** `{orderId, status, cancelRequested:true}`, deferred (rule 13), with a `CancelRequested` history row (from = to) and no event. A repeat returns 202 again and writes nothing.
  - CONFIRMED, CANCELLED or REJECTED_OUT_OF_STOCK: **409 INVALID_STATE**.
  - **"Idempotent" means no second effect.** A second cancel of an order cancelled by the first returns 409, exactly as contracts/http.md says for CANCELLED. It never writes a second event.
- **Expiry worker** (`internal/workers/expiry`, `store.ExpireNext`):
  - Each tick expires up to `ORDER_EXPIRY_BATCH` orders, **one transaction each**: `SELECT ... WHERE status='PENDING' AND created_at < now() - $after ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED`, then the pure `Transition(order, ExpiryElapsed)`, then `applyInTx` (CANCELLED/EXPIRED, an `ExpiryElapsed` history row, OrderCancelled in the outbox).
  - The **age is judged by the database clock**, so `Transition` stays clock-free (rule 6).
  - The loop is bounded by attempts, not by expirations, so a selected-but-not-applied row can never make it spin.
  - **Only PENDING is ever selected.** PAYMENT_PENDING and PAYMENT_UNKNOWN never expire (rule 14). STOCK_RESERVED does not expire either: **the user's decision** for Week 3, also the existing Transition table. Week 4's payment initiator moves those orders on.
  - **The timer event keeps the flow:** OrderCancelled(EXPIRED) has the order's **original** correlationId (from the `OrderCreated` history row) and `causationId` = the order's OrderCreated eventId (contracts/events.md, timer-caused events).
  - **Several workers are safe:** `SKIP LOCKED` means two workers never take the same row, and a row held by a cancel or by the consumer is skipped this tick. The compare-and-set decides any remaining race.
  - Migration `00004` adds the partial index `orders (created_at) WHERE status='PENDING'`.
  - Config: `EXPIRY_ENABLED` (true), `ORDER_EXPIRY_AFTER` (15m), `ORDER_EXPIRY_INTERVAL` (30s), `ORDER_EXPIRY_BATCH` (100). `cmd/orchestrator`'s own test disables it.
- **Races** (tests, 50 runs each, with 0–2 ms jitter so both orders really happen):
  - **cancel vs the InventoryReserved consumer:** always CANCELLED(CUSTOMER) with exactly one OrderCancelled and a history matching the path taken (observed 6 result-first, 44 cancel-first).
  - **cancel vs expiry:** always CANCELLED with exactly one OrderCancelled. When expiry wins, the cancel gets `ErrOrderFinal`, which is 409 (observed 35 CUSTOMER and 15 EXPIRED wins).
  - Why it holds: `store.Mutate`, `ProcessEvent` and `ExpireNext` all take the order row lock (`FOR UPDATE` / `SKIP LOCKED`) before deciding, and all write through the same guarded compare-and-set.

## ADR-034: Confirm and release through Kafka; InventoryReleased as a history entry

- **Date:** 2026-12-02 (Task 17)
- **Inventory routing** (`EventRouter`): `OrderCancelled` goes to `ReleaseReservationHandler`, and `OrderConfirmed` goes to `CommitReservationHandler`. Validation, DLQ and ack rules are the same as for OrderCreated (ADR-030). The "not routed yet" branch and its enum value are gone, which closes the risk window noted in ADR-030.
- **Orchestrator side** (the user's choice, following contracts/events.md "CANCELLED → CANCELLED (history entry only)"):
  - New domain event `order.InventoryReleased`. For a CANCELLED order, `Transition` returns `Applied=true` with the **order unchanged**, no effects, and a history entry `CANCELLED → CANCELLED`, trigger `InventoryReleased`, keeping the cancel reason. Any other state ignores it.
  - The 7 × 9 = 63-row matrix test and the end-state test were extended. "End states never change" still holds: the order value is identical.
  - `saga.OnInventoryReleased` is routed by the consumer, so the inbox makes a redelivery a no-op. Inventory emits InventoryReleased **once per order** (`UPDATE ... WHERE status='RESERVED' RETURNING`), so there is exactly one such history row.
  - **Contract change (approved):** `InventoryReleased` was added to the history trigger list in contracts/http.md. Migration `00005` widens `order_history_trigger_check`.
- **No producer for OrderConfirmed yet (Week 4):**
  - Inventory tests build envelopes with `Envelopes` and **validate each one** with the shared Node validator before sending, on temporary topics.
  - The demo uses `scripts/publish-order-event.ps1`. It builds the envelope from the contract, **refuses to send it unless `validate-contracts.mjs --event` passes**, and produces with key = orderId and acks=all through the broker's console producer. With `-RawFile` it re-publishes exact bytes, to demonstrate a redelivery.
  - This is a deliberate **test and demo exception** to "only the outbox relay produces to orderflow.orders.v1" (contracts/topics.md).
  - Side effect in the demo: the Orchestrator's order stays STOCK_RESERVED while Inventory has COMMITTED, because no payment happened. That only affects the demo's own fresh SKUs and orders; Task 18's invariants are computed per scenario SKU and order.
- **Demo support:** a test-profile, read-only `GET /test/reservations/{orderId}` (`ReservationAdminController`), absent in the default profile; `DefaultProfileTest` checks it.
- **Evidence:**
  - `ConfirmReleaseFlowTest` (real broker): cancel after reserve releases exactly once, including a same-eventId redelivery and a new-eventId cancel. Confirm gives COMMITTED, and a later cancel is a no-op. Commit after release is a no-op. **An expired PENDING order that got a reservation** (OrderCreated then OrderCancelled(EXPIRED) on the same key) ends RELEASED with the stock back.
  - Go `TestInventoryReleasedIsAHistoryEntryOnlyOnce`.
  - `scripts/demo-confirm-release.ps1` (`dev.ps1 demo-confirm-release`) against the running services prints stock after each step: 10 → 7 → 10 (cancel) → 10 (redeliveries) → 6 (reserve) → 6 (confirm) → 6 (cancel after commit) → 4 → 6 (release) → 6 (confirm after release).

## ADR-035: Restart and replay testing: PID-file process control, scoped invariants

- **Date:** 2026-12-02 (Task 18)
- **Process control** (`scripts/lib/services.ps1`, `scripts/kill-restart.ps1`):
  - Every service runs as **one process whose PID is the server**: `java -jar` for the Inventory jar (test profile, so its seed endpoints exist), `.run\orchestrator.exe`, and `node dist/main.js` for the gateway.
  - Each PID goes to `.run\<name>.pid` and each log to `.run\<name>.log`; `.run/` is gitignored.
  - A kill is `Stop-Process -Force` on **exactly that PID** (TerminateProcess, the Windows kill -9), and only after checking that the process name still matches. A recycled PID is never killed, and nothing ever kills "all java/node/go".
- **Hooks in real processes:**
  - Inventory gets them as `-D` system properties, with the test profile already active.
  - The Orchestrator binary for these scenarios is built with **`-tags testhooks`**. Its crash hook is compiled in but **off** unless `ORCHESTRATOR_TEST_HALT_AFTER_DB_COMMIT=1` is set for that start. The production build has no hook at all (ADR-032).
- **Invariants** (`scripts/lib/invariants.ps1`, `scripts/check-invariants.ps1`):
  - They are SQL run as the Postgres **admin** user through the container, because they read both service schemas. This is a dev and test tool, never a service; the "no service reads another service's tables" rule still holds for services.
  - Each scenario run seeds **fresh SKUs with a run prefix**. Its orders are the orders containing those SKUs, and initial stock is recorded in `.run\initial-<prefix>.json`. So the invariants are exact per run and unaffected by older demo data (for example the simulated confirms of ADR-034). Scoping is not weakening: within a run every rule is checked on every row.
  - I3's "no unpublished rows" check is global, across both outboxes.
- **Idle** means no PENDING order in the run, both outboxes drained, and both consumer groups at lag 0, observed **twice in a row** 1 s apart. A message in flight always shows up as either an unpublished row or a lag.
- **Replay (S6):**
  - Inventory and the Orchestrator are stopped, both groups reset to earliest (`kafka-consumer-groups --reset-offsets --to-earliest --execute`, which needs inactive groups), and the services restarted.
  - The run waits for idle, then compares a digest of all scenario data (orders, history count, reservations, stock, outbox counts) and re-checks the invariants of every earlier run.
  - Expected side effect: poison records already on the topics are dead-lettered **again** on a replay. This is a harmless duplicate DLQ copy (ADR-012).
- **Windows note:** processes started with `Start-Process` inherit the caller's stdout. Running the scripts from another shell **with a pipe** (`| tail`) blocks until the services exit, so redirect to a file instead.

### ADR-035 addendum: Gate #2 scenarios S3b and S8, I3 topic check (2026-12-03)

- **S3b, Orchestrator relay between send and mark.** A second build-tag hook (`internal/relay/testhook_on.go`, `-tags testhooks` only) exits the process right after the broker acked an outbox row and before `published_at` is set. It is **off** unless `ORCHESTRATOR_TEST_HALT_BETWEEN_SEND_AND_MARK=1`, and it only fires for rows with `seq` greater than the outbox's `max(seq)` at startup, so a backlog can't trigger it early.
  - A normal build contains no hook: `testhook_off.go` returns nil without touching the database, `TestNormalBuildHasNoCrashHooks` sets both env vars and checks that, and the normal binary doesn't even contain the env var names (a `grep -c` on the binary gives 0, against 1 for the testhooks build).
  - The scenario requires the window to be hit (`halted=True`), the OrderCreated to be on `orderflow.orders.v1` twice, and Inventory to log the second copy as a skipped duplicate; otherwise the run FAILs even if the invariants pass.
- **S8, Postgres restart.** Done as `docker compose stop postgres` at order 25 and `docker compose start postgres` at order 30 (what `restart` does, split in two): a single `restart` was over too fast for any record to be in flight, so it proved no consumer retry. While the database is down, the script re-sends one real event of the run per topic, byte for byte from the outbox (a legal at-least-once duplicate, no ghost), so each consumer receives a record with no database. The script restarts no service. A run FAILs unless all three service PIDs are unchanged, both relays logged stepping down **and** becoming leader again (the advisory lock dies with its session), both consumers logged a retry without committing the offset, and both skipped the re-sent copy as an inbox duplicate.
- **S8 found a real defect (2026-12-03):** the gateway's `pg` Pool had no `'error'` listener, so Postgres terminating its idle connections raised an unhandled `'error'` event and the gateway process exited. `createPool` now logs `db_idle_client_error` and keeps running; `test/database-resilience.e2e.spec.ts` terminates an idle backend on the real Postgres and fails without the fix.
- **Scenario runner guards (2026-12-05):** a hook that does not halt its service within the wait kills that service by its PID file and FAILs the run ("hook did not fire within N s") instead of starting a second copy; `Start-Svc` refuses only after checking the PID file against a live process with the right name and names that PID; S3 and S4 cannot pass without their `halted=True` evidence; each run keeps every process's log under `.run/logs/<scenario>-run<N>/`; no run starts below 2.5 GB of free memory; and before any burst `Ensure-Up` waits until every partition of both consumer groups has a live owner, because after a kill -9 the group waits out the dead member's session (up to 45 s) and a fault injected in that window reaches no consumer (S8 run 1 of the final matrix, 2026-12-05). `scripts/test-scenario-runner.ps1` checks the guards against a real gateway process.
- **I3 now compares the topics with the outboxes** for the run's orders (key = orderId, both topics read from the beginning):
  - (a) every outbox `event_id` is on its topic;
  - (b) every `event_id` on the topics under those keys exists in an outbox (no ghosts);
  - (c) `event_id`s on a topic more than once are counted. That's allowed (at-least-once) and reported only.
  - It replaces the old "duplicate `event_id` in an outbox" counter, which could never fail because `outbox.event_id` is UNIQUE.
- **Constraint-guaranteed counters are labelled "sanity", not evidence:** I2 `multiReservation` (`reservations.order_id` UNIQUE) and I5 duplicate inbox ids (`processed_events.event_id` PRIMARY KEY). Every other check can actually fail.
- **The self-test** (`check-invariants.ps1 -SelfTest`) now also renames one published outbox `event_id` and requires I3 to FAIL, then restores it.

## ADR-036: Payment Adapter: plain JavaScript on Express, deterministic scenarios, charges ledger

- **Date:** 2026-12-05 (Task 19)
- **Stack:** plain JavaScript (CommonJS, `'use strict'`), not TypeScript. CLAUDE.md's layout names `src/paymentService.js`, and the adapter is a small simulator, so a build step adds nothing. The dependencies are the ones the gateway already pins and vetted in ADR-021 (released before the 2026-11-17 cutoff): `express` **5.2.1**, `pg` **8.23.1**, `pino` **10.4.0**; dev: `eslint` **10.15.0**, `@eslint/js` **10.0.1**. Tests use Node's built-in `node:test` and `fetch`, so there is no test framework dependency. The lockfile is committed, and `dev.ps1` runs `npm ci` when the lockfile is newer than `node_modules`.
- **Express, not Fastify:** the gateway already runs Express 5.2.1, so it is the one HTTP stack the repository knows, and no new dependency is pinned. The adapter needs nothing Fastify adds; its validation is a dozen explicit checks.
- **Layout:** `src/routes` (payments, admin), `src/middleware` (correlation, serviceAuth, errors), `src/paymentService.js`, `src/scenarios` (`scenarioEngine.js`, `delayedOutcomeWorker.js`). `src/webhooks` comes in Task 21.
- **Port:** `PAYMENT_HTTP_PORT` defaults to **8080**, the contract's proposed base URL `http://payment-adapter:8080` on the compose network. On the host the Orchestrator already holds 8080, so `dev.ps1 run-payment-adapter` binds **127.0.0.1:8083**.
- **Migrations:** the gateway's approach (ADR-023). An in-code list is applied at startup as `payments_svc` under a session advisory lock (`7351662140041`), one transaction per migration together with its `payments.schema_migrations` row.
- **Schema:** `payments.payments` as specified, plus:
  - CHECKs that mirror the contract (currency, positive amount up to 2^53-1, the seven scenario names);
  - two constraints for the durable timer: `due_at` and `due_status` are both set or both null, and only while `PENDING`.

  `payments.charges(attempt_id PK REFERENCES payments)` is the money ledger:
  - at most one row per attempt **by construction**;
  - inserted only in the transaction that sets the payment CONFIRMED (POST for SUCCESS and TIMEOUT_CHARGED, the worker for DELAYED_SUCCESS).

  Two extra tables: `scenario_overrides(order_id PK)` for the test API, and `first_try_faults(attempt_id PK)` (see below).
- **Idempotency:** `POST /payments` inserts with `INSERT ... ON CONFLICT (attempt_id) DO NOTHING RETURNING`.
  - A concurrent request for the same attemptId waits on the primary key until the first transaction ends, then inserts nothing and reads the committed row.
  - Only the transaction whose INSERT returned a row writes the charge.
  - `request_hash` is SHA-256 of `{amountMinor, currency, orderId}` with a fixed key order. Those are exactly the fields whose change makes a repeat a `409 ATTEMPT_CONFLICT` (contracts/http.md). A different `callbackUrl` is not a conflict and is ignored.
- **Scenarios** are now in contracts/http.md (the allowed contract edit): override first, then the amount's last two digits, then `PAYMENT_DEFAULT_SCENARIO`. Only a new attemptId runs a scenario. Overrides are read only when `PAYMENT_ENABLE_TEST_API=true`, so a row left by a test cannot steer a normal run.
- **First-try faults** (`ERROR_THEN_SUCCESS`, `TIMEOUT_NOT_CHARGED`):
  - The first POST for an attemptId inserts a `first_try_faults` marker and returns 500 (or hangs `PAYMENT_TIMEOUT_DELAY_MS`, then answers 503) **without creating a payment**. So `GET` is 404, and the Orchestrator may re-POST the same attemptId (contracts/http.md). Later POSTs succeed.
  - The marker is durable, so the "first" try stays first across restarts and across instances.
  - Trade-off: two **concurrent** first tries of such a scenario let one fail and the other succeed. That is valid provider behaviour.
- **Durable delayed outcomes:** `DELAYED_*` rows carry `due_at` and `due_status`.
  - The worker takes one due row at a time with `FOR UPDATE SKIP LOCKED`, applies it with `UPDATE ... WHERE status='PENDING'`, and writes the charge in the same transaction.
  - Several instances are safe, and a restart loses nothing (tested by killing the process before the outcome is due).
  - Database errors back off exponentially up to `PAYMENT_WORKER_MAX_BACKOFF_MS` (30 s); nothing is skipped.
- **Service token:** `X-Service-Token` is required on every route, the test API and unknown paths included (401 comes before 404).
  - Both sides are SHA-256 hashed and compared with `crypto.timingSafeEqual`, so the time depends neither on where the values differ nor on their length.
  - `PAYMENT_SERVICE_TOKEN` is required, at least 16 characters; `.env.example` has a synthetic dev value.
- **Test API:** `PUT/DELETE /admin/scenarios/{orderId}`, mounted only with `PAYMENT_ENABLE_TEST_API=true` (default false). `dev.ps1 run-payment-adapter -TestApi` turns it on for demos and the end-to-end suite.
- **Week 3 carry-overs:**
  - The pg Pool has an `'error'` listener. A regression test terminates the adapter's idle backends on the real Postgres; with the listener removed it fails with "the adapter must still run".
  - Logs are pino JSON. Every payment line carries `correlationId` (the Orchestrator's `X-Correlation-Id`, or a new UUID) plus `orderId` and `attemptId`.
  - Headers, bodies, tokens and the callback URL are never logged; a test greps the process output.
- **Validation:** exactly the five request fields; UUID ids (lower-cased); `amountMinor` a positive safe integer; `currency` `EGP` only (the one currency of the system); `callbackUrl` http(s), at most 2048 characters; a JSON body of at most 64 KiB. Anything else is `400 VALIDATION_FAILED` and creates nothing.

## ADR-037: Payment initiation: INITIATING before the call, one attempt per order, resume with the same attemptId

- **Date:** 2026-12-05 (Task 20)
- **One attempt per order:** `payment_attempts(order_id UNIQUE)`. An order is paid with one attemptId for its whole life. Every call for it (the first POST, a resume, and in Task 22 a re-POST after a 404) reuses that id, so the adapter's idempotency covers every retry. A second attempt for the same order would need a new id and could charge twice.
- **Ordering (rule 11), three steps, no transaction open during HTTP:**
  1. `InitiateNext` takes one STOCK_RESERVED order without an attempt (`FOR UPDATE OF o SKIP LOCKED`).
     - It inserts `INITIATING` with `ON CONFLICT (order_id) DO NOTHING`.
     - It applies `PaymentInitiated` through the existing guarded compare-and-set (STOCK_RESERVED → PAYMENT_PENDING plus a history row; no event), and commits.
  2. The adapter is called with a 3 s deadline (`PAYMENT_TIMEOUT`).
  3. `ApplyPaymentAnswer` locks the attempt, then the order, and stores the answer in a new transaction:
     - CONFIRMED → `PaymentConfirmed` (OrderConfirmed in the outbox);
     - FAILED → `PaymentFailed` (CANCELLED/PAYMENT_FAILED, OrderCancelled);
     - PENDING → attempt PENDING, order unchanged;
     - anything without a clear answer → `PaymentTimedOut` (PAYMENT_UNKNOWN).
- **No new transition:** the existing table already has every pair used here.
- **What is UNKNOWN, never FAILED:**
  - a timeout, a connection error, a 5xx, or a 200 whose body does not match;
  - **any 4xx** (400/401/409). That is our bug or misconfiguration, not a decline, so it also sets `alert = 'ADAPTER_REJECTED'` for the exceptions list (Task 23) and logs at ERROR with the status.
  - Only a 200 with `FAILED` is a decline.
- **Crash recovery:** the INITIATING row gets `next_check_at = now() + PAYMENT_RESUME_AFTER` (20 s).
  - `ClaimResume` takes a due INITIATING attempt (`SKIP LOCKED`), bumps `tries` and `next_check_at` (back-off ResumeAfter·2^(tries-1), cap 5 min) and commits **before** the call, so no second worker resumes it at the same time. Then it calls with the same attemptId.
  - After `PAYMENT_RESUME_MAX_TRIES` (5) calls without a stored answer, it gives up: UNKNOWN, and reconciliation (Task 22) owns it.
  - If the worker's own shutdown cancels a call, the result is ignored and the attempt stays INITIATING, because our cancellation says nothing about the payment.
- **Causation of payment events:** OrderConfirmed / OrderCancelled(PAYMENT_FAILED) caused by the synchronous answer carry the order's **original** correlationId and `causationId = attemptId`. contracts/events.md names the attemptId for outcomes found by asking the adapter (reconciliation); the synchronous answer is the same kind of fact. Callback-caused events (Task 21) will use the `providerEventId`.
- **Concurrency:** `PAYMENT_INITIATOR_CONCURRENCY` (4) goroutines per instance, each doing one order at a time. Instances and goroutines are equally safe: SKIP LOCKED, UNIQUE(order_id), and the claim-before-call for resumes.
- **Config:**
  - `PAYMENT_INITIATOR_ENABLED` (true);
  - `PAYMENT_ADAPTER_URL` (`http://payment-adapter:8080`; dev `http://127.0.0.1:8083`);
  - `PAYMENT_SERVICE_TOKEN` (required when the initiator is on, ≥ 16 chars);
  - `PAYMENT_CALLBACK_URL` (`http://order-orchestrator:8080/internal/payment-callbacks`);
  - `PAYMENT_TIMEOUT` 3s, `PAYMENT_INITIATOR_INTERVAL` 500ms, `PAYMENT_RESUME_AFTER` 20s, `PAYMENT_RESUME_MAX_TRIES` 5;
  - `PAYMENT_PENDING_CHECK_AFTER` 2m and `PAYMENT_UNKNOWN_CHECK_AFTER` 5s (written into `next_check_at` now, read by the reconciler in Task 22).
- **Crash hooks:** two, in the Week 3 style.
  - In-process: `Config.AfterInitiateCommit` returns `ErrSimulatedCrash` in the Go tests.
  - Real process: `-tags testhooks` with `ORCHESTRATOR_TEST_HALT_AFTER_INITIATING_COMMIT=1` exits with 97 right after the INITIATING commit. A normal build has no hook (`TestNormalBuildHasNoInitiatingCrashHook`).
- **Tests use the real adapter:** `internal/paymentclient/adaptertest` runs `node services/payment-adapter/src/main.js` as a child process (test API on) and puts a recording reverse proxy in front of it, so tests assert the exact JSON and headers the Orchestrator sent and every attemptId per order. `dev.ps1 test` now installs the adapter's dependencies and passes `PAYMENTS_DB_*` for the child. Tests scope the worker to a fresh customer (`Config.Scope`, empty in production), so leftover orders in the dev database are never touched by a test.
- **Harnesses:**
  - The Week 2 vertical-slice demo and the Week 3 restart/replay scenarios start the Orchestrator with `PAYMENT_INITIATOR_ENABLED=false`. They run without an adapter, and their invariants expect STOCK_RESERVED to stay put. Task 24 brings payments into the process harness.
  - `kill-restart.ps1` knows a fifth service, `payment` (`node src/main.js`, 127.0.0.1:8083).
- **The faked OrderConfirmed is gone:**
  - `demo-confirm-release.ps1` now uses real payments: a total ending in 90 fails and releases; a SUCCESS total confirms and commits. Redeliveries re-publish the **real** bytes read from the topic.
  - Inventory's `ConfirmReleaseFlowTest` still builds its own input envelopes, because it tests the consumer in isolation on temporary topics. That is a fixture, not a stand-in for a missing producer, and its comment now says so.
- **Rollout effect seen in dev:** the first run of the initiator paid the 1,877 STOCK_RESERVED orders left from the Week 3 scenario runs (all SUCCESS amounts, all CONFIRMED, Inventory committed them). That is the intended behaviour for orders that were waiting for payment, but those Week 3 runs' data changed, so their old invariant numbers no longer describe the current rows.

## ADR-038: Signed payment callbacks: verify raw bytes first, inbox first, one outcome path

- **Date:** 2026-12-05 (Task 21)
- **Orchestrator** (`internal/callback`, mounted at `POST /internal/payment-callbacks` by `httpapi`, **without** the JWT check: the HMAC is its authentication). It checks in exactly the contract's order:
  1. raw body bytes through `http.MaxBytesReader` (64 KiB; larger is `400`), not parsed;
  2. `X-OF-Timestamp` must match `^[0-9]{1,12}$` and lie within 5 minutes of server time **in both directions**;
  3. `hmac.Equal` (constant time) between HMAC-SHA256(secret, ts + "." + raw) and the hex-decoded signature; wrong length or bad hex is `401`;
  4. then strict JSON: the five fields only, lowercase UUIDs, `CONFIRMED|FAILED`, `occurredAt` in UTC ending in `Z`, no trailing data;
  5. `store.ApplyCallback` runs one transaction:
     - `INSERT callback_inbox ... ON CONFLICT DO NOTHING` **first** (a duplicate stops here; 20 concurrent copies wait on the primary key);
     - lock the attempt; an unknown attempt or a mismatched orderId rolls back, inbox row included, and the answer is `400` with an ERROR log;
     - `settleInTx`;
     - the result recorded on the inbox row.

  Status codes and bodies are in contracts/http.md (`{providerEventId, result}`, result `APPLIED|DUPLICATE|IGNORED`). The callback is caused by the provider: OrderConfirmed / OrderCancelled get `causationId = providerEventId` and the order's original correlationId.
- **One outcome path:** `store.settleInTx` applies every final outcome: the POST answer (Task 20 now goes through it), the callback, and reconciliation (Task 22). It runs on a **locked** attempt row:
  - an attempt that is already final with the **same** outcome is `STALE` (200, recorded, WARN);
  - the **opposite** outcome is a `CONTRADICTION`: nothing is flipped, `payment_attempts.alert = 'CALLBACK_CONTRADICTION'` (migration `00007` widens the CHECK), and an ERROR log carries both outcomes;
  - otherwise the attempt takes the outcome and the order moves through `Transition` and the guarded compare-and-set. An order that already left the payment states is not changed (Transition `Applied=false`).
- **Never logged:** the signature, the secret, or the body of any request. A rejection logs only the reason and the correlationId; tests grep the logs for a forged signature, the valid signature, the secret, and a marker from a rejected body.
- **Config:** `PAYMENT_CALLBACK_SECRET` is **required** (at least 32 characters) for the Orchestrator and the adapter. `.env.example` has a synthetic dev value, and dev.ps1, the PID-file harness and the vertical-slice demo pass it.
- **Adapter** (`src/webhooks`):
  - migration 2 creates `payments.callbacks(provider_event_id PK, attempt_id UNIQUE, callback_url, correlation_id, body, status PENDING|DELIVERED|DEAD, tries, next_try_at, last_status, last_error, ...)`;
  - the delayed-outcome worker inserts the row in the **same transaction** that makes a PENDING payment final, with the exact body string in the contract's field order;
  - immediate answers (SUCCESS, FAIL, TIMEOUT_*) need no callback: the POST answer, or reconciliation, carries them.
- **Dispatcher:**
  - It **claims** one due row (`UPDATE ... WHERE provider_event_id = (SELECT ... FOR UPDATE SKIP LOCKED)`, bumping tries and pushing `next_try_at` out by a 30 s lease). It commits, then POSTs the stored bytes with a **fresh** `X-OF-Timestamp`, the signature over exactly those bytes, and `X-Correlation-Id`.
  - `200` → DELIVERED.
  - `400`/`401` → DEAD, logged at ERROR, never retried.
  - Anything else → back-off `PAYMENT_CALLBACK_RETRY_BASE_MS`·2^(tries-1), capped at 60 s, **forever**. At try 10 an ERROR line with a counter field (`undeliveredAlerts`) is logged once, and the row stays visible.
  - A sender that dies mid-send leaves the row to be retried after the lease; the receiver deduplicates by providerEventId.
- **Test API:**
  - `GET /admin/callbacks?attemptId=` and `POST /admin/callbacks/{id}/send` (`duplicate` / `forged` / `stale`), so the Go tests and the end-to-end suite can show forged and stale callbacks being refused by the real route;
  - `PAYMENT_CALLBACK_DISPATCH_ENABLED=false` stores callbacks without sending them (lost-callback tests, Task 22).
- **Gateway:** it has no such route; `test/internal-routes.e2e.spec.ts` proves `POST`/`GET /internal/payment-callbacks` are a plain 404 with or without a token or signature headers.

## ADR-039: Unknown-payment reconciliation: GET only, shared outcome path, bounded back-off

- **Date:** 2026-12-05 (Task 22)
- **What is checked:** attempts `UNKNOWN`, and attempts `PENDING` whose `next_check_at` is due. A PENDING answer schedules the first check at `PAYMENT_PENDING_CHECK_AFTER` (2 min) because a callback can be lost; an UNKNOWN one at `PAYMENT_UNKNOWN_CHECK_AFTER` (5 s). INITIATING attempts belong to the initiator's resume (ADR-037), not to the reconciler.
- **GET only, by construction:** `workers/reconciler.Adapter` has a single method, `Get`. The package cannot POST without changing that interface. The tests also put a recording proxy in front of the reconciler's client and fail on any request that is not a body-less GET.
- **Claim before the call:** `store.ClaimCheck` takes one due attempt `FOR UPDATE OF p SKIP LOCKED`, bumps `checks` and `next_check_at = now() + FirstCheck·2^(checks-1)` (capped at `PAYMENT_RECONCILE_MAX_BACKOFF`, 5 min), and commits before the GET.
- **Hourly bound, never given up:** at most `PAYMENT_RECONCILE_MAX_PER_HOUR` (30) checks per attempt per hour (`checks_window_start` / `checks_in_window`, migration `00008`). An over-budget attempt is moved to the end of its window, not dropped.
  - **Bug found by its test and fixed:** the first version returned "no work" from inside the transaction after deferring an over-budget attempt, which rolled the deferral back. The attempt would have been picked on every tick and never checked.
- **Mapping:**
  - `CONFIRMED`/`FAILED` → `store.ApplyReconcile` → `settleInTx`, the **same** code path as the POST answer and the callback. `causationId = attemptId` and the original correlationId.
  - `PENDING` → nothing (the next check is already scheduled).
  - `404` → `store.RequeueAttempt`: the attempt goes back to `INITIATING` with the **same** attemptId, due now, with its POST counter reset, while the order stays PAYMENT_UNKNOWN. The initiator's resume POSTs it again, which is safe because nothing exists at the adapter (contracts/http.md).
  - 5xx, timeout or 4xx → keep the attempt, rely on the back-off. A 4xx logs at ERROR.
  - A payment whose orderId, amount or currency does not match the attempt is never applied (ERROR).
- **Race with a callback:** both paths lock the attempt row first and re-read its status, so the second one is `STALE`. Over 50 real races (the adapter sending a correctly signed callback to the real route while the reconciler GETs), every order had exactly one PaymentConfirmed and one OrderConfirmed. The first writer was the callback 4 times and the reconciler 46 times.
- **`POST /admin/orders/{id}/reconcile`** (`httpapi/admin.go`): ops_admin only (customer and support get 403). It returns `404` for an unknown order, `409 INVALID_STATE` unless the order is PAYMENT_PENDING or PAYMENT_UNKNOWN, `503 UPSTREAM_UNAVAILABLE` when the adapter gives no usable answer, and otherwise `200 { orderId, status, paymentStatus }` with `paymentStatus` `PENDING|CONFIRMED|FAILED|NOT_FOUND` (contracts/http.md, unchanged). It runs the same `Reconciler.Check` as the worker.
- **One adapter client** in `main` serves the initiator (POST) and the reconciler (GET). The reconciler only sees it through its GET-only interface.
- **Rule 14:** `TestPaymentOrdersNeverExpireWithTheWorkerRunning` runs the expiry worker for about 15 ticks next to 6-hour-old PAYMENT_UNKNOWN and PAYMENT_PENDING orders that have payment attempts; neither is touched.
- **Config:** `PAYMENT_RECONCILER_ENABLED` (true), `PAYMENT_RECONCILER_INTERVAL` (1s), `PAYMENT_RECONCILE_MAX_BACKOFF` (5m), `PAYMENT_RECONCILE_MAX_PER_HOUR` (30).
- **Adapter test API:** `GET /admin/charges?attemptId=` returns `{payments, charges}`, so Go tests and the end-to-end suite can assert "exactly one charge" without reading the payments schema.

## ADR-040: Deferred cancel resolution, the exceptions list, and the no-release-after-charge proof

- **Date:** 2026-12-05 (Task 23)
- **No domain change was needed.** `order.Transition` already resolves a deferred cancel:
  - `PaymentFailed` → CANCELLED with reason `PAYMENT_FAILED` and OrderCancelled (Inventory releases);
  - `PaymentConfirmed` → CONFIRMED with `exception = CANCEL_AFTER_CHARGE`, OrderConfirmed, and **no** OrderCancelled.

  Every outcome source goes through `settleInTx`, so the callback, the reconciler and the POST answer resolve deferred cancels identically.
- **Exhaustive model test** (`internal/order/model_test.go`): all 299,592 sequences of 1–6 events from {InventoryReserved, PaymentInitiated, CancelRequested(CUSTOMER), PaymentTimedOut, PaymentConfirmed, PaymentFailed, ExpiryElapsed, InventoryRejected} starting from PENDING, played through `Transition` as the system would. It checks after every step:
  - OrderCancelled only if no payment was initiated, or the causing event is PaymentFailed;
  - a CANCELLED order after a payment always has reason PAYMENT_FAILED;
  - a CONFIRMED order is never later CANCELLED;
  - end states never change;
  - at most one OrderCancelled and one OrderConfirmed, never both;
  - a confirm after a deferred cancel carries CANCEL_AFTER_CHARGE.

  **No sequence breaks a property.** Three mutated domains are caught by the same explorer, which shows it can fail: a cancel executed in PAYMENT_PENDING, a CANCELLED order confirmed by a late payment, and a confirm that drops CANCEL_AFTER_CHARGE.
- **`GET /admin/exceptions`** (support and ops_admin; `limit` 1–100, default 50, anything else `400`): one item per (order, kind), **newest first**.
  - Kinds: `PAYMENT_UNKNOWN`, `CANCEL_DEFERRED`, `CANCEL_AFTER_CHARGE`, plus two new, clearly named kinds added to contracts/http.md (the allowed edit): `ADAPTER_REJECTED` (an adapter 4xx, listed while the payment is still open) and `CALLBACK_CONTRADICTION` (always listed).
  - `since` is the history entry that started the condition (or the alert's time).
  - Newest first because an admin list is read top-down, and so a fresh problem is never pushed past the limit by old ones.
  - Migration `00009` adds a partial index for attempts with an alert.
- **New adapter scenario `TIMEOUT_FAILED`** (override only, no amount rule; adapter migration 3 widens the scenario CHECKs): the payment is created FAILED, but the answer is held past the 3 s timeout. This is the only way to reach "cancel while PAYMENT_UNKNOWN, then reconciliation finds FAILED", which the task and E6 need. contracts/http.md lists it (the scenario section is an allowed edit). With `PAYMENT_DEFAULT_SCENARIO=TIMEOUT_FAILED`, totals ending 96–99 select it without the race of setting an override after the order exists.
- **Bug found and fixed (adapter, Task 19 code):** a pooled `pg` client **checked out** by `inTx` had no `'error'` listener. The pool's listener covers only idle clients.
  - A connection terminated between two statements of a transaction therefore raised an unhandled `'error'` and killed the process.
  - `db.withClient` now attaches a listener for as long as the client is held and discards a lost client on release. `migrate()` uses it too.
  - The existing resilience test caught the crash only sometimes. The new `test/db.test.js` terminates the backend while a transaction holds the client idle between statements: it fails without the listener (`Connection terminated unexpectedly`, an uncaught exception) and passes with it.
- **Test isolation finding:** all test adapters share the `payments` schema, and `go test ./...` runs packages in parallel, so any adapter's delayed worker and dispatcher may process another test's rows. Tests that need a callback to stay **lost** now put the callback route behind a gate they close (every delivery gets 503), instead of relying on their own adapter's `PAYMENT_CALLBACK_DISPATCH_ENABLED=false`.

## ADR-041: Security tests against the running system; callbackUrl allowlist; one 401 body; canonical paths

- **Date:** 2026-12-06 (Task 25)
- **Attacks run against the real processes, not handlers in memory.** `scripts/security/attacks.mjs` sends every attack to the host-run gateway, Orchestrator and adapter, and proves "no state change" with admin SQL afterwards. `scripts/security.ps1` (`dev.ps1 security`) restarts services between four phases:
  - `main`: payment initiator off, so the victim's order stays `STOCK_RESERVED` and a cancel would really change it;
  - `payments`: callbacks and adapter routes;
  - `down`: Orchestrator stopped, to check the 503 body;
  - `limits`: gateway restarted with the **default** rate limits and a fresh Redis key prefix.

  Each attack against an order is also sent directly to the Orchestrator port (names ending in `d`): the gateway is not the only line of defence (rule 16).
- **Raw results are committed** in `docs/security/raw/`: statuses, counts and short evidence, never a token or a secret. `docs/security/results.md` is generated from them by `report.mjs`. `check-checklist.mjs` refuses a "tested" claim in `docs/security-checklist.md` without a test that exists and passed. The first run, before the fixes, is kept in `docs/security/before-fixes/` as the evidence for the findings.
- **Finding 1, callbackUrl (SSRF):** the adapter accepted any http(s) `callbackUrl`. Anyone with the service token could make it connect to any host, including a cloud metadata address. It then handed that host a correctly signed callback.
  - Before the fix, `D4` saw `200` for `http://evil.example:9/hook`, and the payment existed.
  - Now `PAYMENT_CALLBACK_ALLOWED_ORIGINS` (default `http://order-orchestrator:8080`; the host harness uses `http://127.0.0.1:8080`; tests use `http://127.0.0.1:*`) lists `scheme://host:port` origins. A URL is allowed only when scheme, host and port all match and it has no `user:password`; otherwise `400 VALIDATION_FAILED`, nothing is created.
  - A malformed or empty list fails startup. Port `*` exists for tests whose receivers listen on random ports.
  - contracts/http.md records the 400 (allowed edit: an unspecified error detail).
- **Finding 2, two 401 bodies on the Orchestrator:** a missing header or another scheme said `missing bearer token`; a bad token said `invalid or expired token`. Both now say `missing or invalid token`, the gateway's text. The reason is logged only. Regression test: `TestEvery401BodyIsIdentical`.
- **Finding 3, 307 redirects before authentication:** Go's `ServeMux` cleans paths and answers `307` with a `Location` header and an HTML body. This happened for `//`, `/./`, `/../` and for `POST /orders/{id}//cancel`. `/orders/x/../../admin/exceptions` became a redirect to an admin route. 307 is not a contract status.
  - `canonicalPathsOnly` now answers the contract's `404` for any path that is not already clean, before routing.
  - No data leaked (the redirect target still needed a valid token), but the answer broke the contract and pointed clients at other routes.
  - Regression test: `TestNonCanonicalPathsAre404NotRedirects`.
- **Finding 4, Go standard library:** `govulncheck` reported 17 reachable advisories in go1.26.5 (net/http, crypto/x509, crypto/tls, net/url, encoding/asn1 and others). The Orchestrator's `go.mod` now pins `toolchain go1.26.11`.
  - It is a patch release, published 2026-11-02, more than two weeks before this change, and the newest 1.26.x.
  - With it, `govulncheck` reports `No vulnerabilities found` (`G5`). The go command downloads that toolchain automatically (`GOTOOLCHAIN=auto`).
- **Accepted, not fixed:** no Maven vulnerability scanner was run for Inventory (the NVD download does not fit in minutes); the dependency tree is listed (`G6`). Other gaps (no Kafka auth, no TLS, one JWT key, published dev ports) are in docs/security-checklist.md, "Not covered".

## ADR-042: Fault injection with payments on: one scenario per run, nothing stuck, raw results

- **Date:** 2026-12-06 (Task 26)
- **A new runner, `scripts/faults.ps1`** (`dev.ps1 faults F1`), instead of more scenarios in `scenarios.ps1`. The Week 3 runner keeps the payment initiator off and its S1-S8 expectations depend on that; F1-F7 need all four services with payments on. Both share `scripts/lib/services.ps1` (PID files, logs) and `scripts/lib/invariants.ps1` (I1-I8).
- **One scenario per invocation, services started fresh and stopped after it**, and refused below the 2.5 GB free-memory floor. On this machine a whole batch did not fit in memory.
- **"Without data loss"**: I1-I8 PASS for the run's SKUs, plus **nothing stuck**. When idle, no order of the run is PENDING, STOCK_RESERVED, PAYMENT_PENDING or PAYMENT_UNKNOWN unless `/admin/exceptions` lists it. Idle also requires no adapter callback of the run still PENDING.
- **F5 is scoped to the run's orders:** `published_at = NULL` on the outbox rows whose `msg_key` is one of the run's orders, in both services, as the DB admin. Resetting all rows would replay every earlier test's events without proving more. The number republished is read from the broker's end offsets (`kafka-get-offsets.sh`) before and after, and must equal the rows reset.
- **F6 runs a second Inventory only with at least 6 GB free.** Otherwise only the two Orchestrators run, and the raw file says so with the measured free memory. The second instances are `orchestrator2` (127.0.0.1:8090) and `inventory2` (8091) in the PID-file harness: the same programs, the same database and consumer groups.
- **The harness lowers `PAYMENT_RECONCILE_MAX_BACKOFF` to 60 s** (default 5 min), so attempts left UNKNOWN by an outage are re-checked within a minute of the recovery. This changes when a check happens, not what is checked.
- **Raw results are committed** (`docs/faults/raw/<scenario>-run<N>.json`: evidence numbers, statuses, invariant numbers). `docs/reviews/week-5-faults.md` is generated from them by `scripts/faults-report.mjs`.

## ADR-043: Observability: common JSON log fields, Prometheus on internal listeners, low-cardinality labels

- **Date:** 2026-12-06 (Task 27)
- **One log shape in all four services**, JSON on stdout. The fields `timestamp` (ISO-8601 UTC), `level`, `service`, `message`, plus `correlationId` and `orderId` when known.
  - Go: `slog.JSONHandler` with a `ReplaceAttr` that renames `time` and `msg` and lowercases the level.
  - Gateway and adapter: pino with `messageKey: 'message'` and a `timestamp` function.
  - Inventory: Spring Boot's **built-in structured logging** (`logging.structured.format.console: logstash`), no extra encoder dependency. `@timestamp` is renamed to `timestamp`, `@version` and `level_value` are excluded, and `service: inventory` is added. `orderId` and `correlationId` come from the MDC the listener already sets. The startup banner is off so stdout is JSON only.
  - Inventory's level stays upper case (`INFO`, the logstash layout); the other three write lower case. `scripts/trace-order.ps1` lowercases it for display.
- **Harness:** service stdout goes to `.run/logs/<service>.log`. `scripts/trace-order.ps1 <orderId|correlationId>` merges the four files by time. For an orderId it also follows every correlationId that appeared with it.
- **Metrics on a separate listener, never the public port (rule 17)**, bound to `127.0.0.1` by default:

  | Service | Endpoint | Library |
  |---|---|---|
  | gateway | `127.0.0.1:9101/metrics` | `prom-client` 15.1.3 |
  | orchestrator | `127.0.0.1:9102/metrics` | `prometheus/client_golang` v1.25.0, own registry |
  | inventory | management port `127.0.0.1:9103`, path `/actuator/prometheus` | Micrometer, `micrometer-registry-prometheus` from the Boot BOM |
  | adapter | `127.0.0.1:9104/metrics` | `prom-client` 15.1.3 |

  - The Java path stays `/actuator/prometheus` because remapping it to `/metrics` would collide with the actuator's own `metrics` endpoint.
  - Moving the actuator to the management port moved Inventory's `/actuator/health` too. The API port (8081) has no actuator any more, and the harness's readiness URL changed.
  - `METRICS_PORT=0` turns a Node or Go listener off; the tests that start many adapters at once use it.
- **Labels are low-cardinality only:** route **template** (Go `ServeMux` pattern, Express `req.route.path`), method (unknown methods become `OTHER`), status class, outcome, status, scenario, bucket. Never an id, user, path or SKU. The test scrapes after 51 orders and fails on any UUID-shaped label value or on series growth.
- **Database-shaped gauges are read at scrape time:** outbox backlog and oldest age, open payment attempts by status, stuck-UNKNOWN count and age, adapter callbacks by status. They are exact and cost one indexed query per scrape. A failed query drops the sample and sets `*_metrics_db_up 0` instead of serving a stale value.
- **Where counters are counted:**
  - Outcome counters (`payment_outcomes`, adapter `charges`) are counted **after** the transaction commits, so a rollback never counts.
  - `orchestrator_order_transitions_total` is counted where the history row is written, inside the transaction. It can over-count if that transaction later rolls back, which needs a database error after the insert. This is stated in its help text.
  - Inventory's Spring meters keep their standard names (`http_server_requests_seconds`, `hikaricp_*`, `jvm_*`) with a `service="inventory"` tag; our own meters are prefixed `inventory_`.
- **New knobs**, all documented env vars:
  - `METRICS_STUCK_UNKNOWN_AFTER` (Orchestrator, 5m);
  - `PAYMENT_CALLBACK_ALERT_AFTER_TRIES` (adapter, 10; it was a hard-coded 10).
- **New metric `orchestrator_adapter_rejected_total`** for the ADAPTER_REJECTED alert (an adapter 4xx on a POST or a GET). Reconciler errors alone could not tell a misconfiguration from an outage.
- **Alerts** are in `ops/alerts.yml`; the runbook (`docs/runbook.md`) explains each one. The optional `docker-compose.observability.yml` (Prometheus, profile `observability`) is not started by default.

## ADR-044: Each outbox relay send has its own deadline; a timeout retries the same row

- **Date:** 2026-12-06 (Task 27 finding)
- **Problem:** the Orchestrator's relay called franz-go's `ProduceSync` with the relay's long-lived context. With every broker down, franz-go neither enforced `RecordDeliveryTimeout` nor failed the buffered record when a context deadline passed. The send blocked for the whole outage: no log line, `orchestrator_relay_publish_errors_total` never moved, and the `RelayPublishErrors` alert could never fire.
  - The live observability run showed it with a 30 s context deadline already in place: the row created during the Kafka outage waited 52 s, and the log had no `publish failed` line (`docs/observability/runs/2026-12-06-run3/outbox-kafka-down-order.txt`).
  - Inventory already bounded its send (`INVENTORY_RELAY_SEND_TIMEOUT_MS`).
- **Decision:** `KafkaPublisher.Publish` hands the record to the client asynchronously and waits for the ack **or** a 30 s deadline (`DefaultSendTimeout`, the same as `RecordDeliveryTimeout`). At the deadline it returns `context.DeadlineExceeded`.
- **What a timeout does to the row:** nothing.
  - The row keeps `published_at NULL`. It is not skipped, not marked and not set aside.
  - The relay logs `publish failed, will retry the same row`, counts the error, waits `RetryBackoff` and sends the **same** row again. Rows behind it wait (rule 7).
  - Test: `TestTimedOutSendLeavesTheRowUnpublishedAndRetriesIt` (`internal/relay/relay_timeout_test.go`), against the dev Postgres and Kafka.
- **Trade-off, accepted:** the abandoned record may still reach the broker after the deadline, so Kafka can hold that event twice. Both copies are in the same partition and in the original order, ahead of the next row. Consumers drop the second copy by `eventId` (rule 3). The relay was already at-least-once (ADR-020).
- **Not in this change:** a row that times out forever still blocks the rows behind it. Quarantine is Task 28.

## ADR-045: Consumers classify failures: transient retries forever, permanent goes to the DLQ after bounded retries

- **Date:** 2026-12-07 (Task 28)
- **Before:** every handler exception was retried forever (ADR-030, ADR-032). One record that could never succeed blocked its whole partition.
- **Classification:** `consumer.Transient` (Go) and `FailureClassifier.isTransient` (Java) inspect the whole cause chain.
  - **Transient** (infrastructure):
    - connection refused, reset or closed, and timeouts;
    - Postgres classes 08 and 53, 57P0x, 40001, 40P01, 55P03, 58000, 58030;
    - Spring's transient and resource-failure data-access exceptions, `CannotCreateTransactionException`, `SQLTransientException` (including the Hikari pool timeout);
    - Kafka client errors.

    These keep the old behaviour: retry forever with capped back-off, never skip, never commit.
  - **Permanent:** everything else, i.e. a constraint violation that is not the inbox duplicate (23xxx), a data exception (22xxx), a bug (42xxx, a NullPointerException, an `IllegalStateException`).
    - The record is tried `CONSUMER_PERMANENT_MAX_ATTEMPTS` / `INVENTORY_PERMANENT_MAX_ATTEMPTS` times (default 5), back-off from 500 ms doubling.
    - Then it goes to `<topic>.dlq` unchanged with `x-dlq-reason HANDLER_FAILED`, and only after the DLQ ack is the offset committed. The partition keeps moving.
  - **When unsure about an infrastructure error, the answer is "transient".** A wrongly stalled partition is visible (`ConsumerRetriesGrowing`); a good record wrongly dead-lettered during an outage is not.
  - **Flip-flops:** an infrastructure error in between restarts the permanent count. In Java, `resetStateOnExceptionChange` does the same.
- **Envelope problems** (`NOT_JSON`, `ENVELOPE_INVALID`, `DATA_INVALID`, `KEY_MISMATCH`, and Inventory's duplicate-SKU `HANDLER_FAILED`) are still dead-lettered at once: parsing the same bytes again cannot change the answer.
- **A dead-lettered record writes nothing, not even its inbox row.** So after the cause is fixed, a replay of the same bytes is applied (Task 28 replay test).
- **Headers:** the Week 3 decision stands. The contract names are kept, not the task text's (`x-error-class` / `x-error-message`):
  - `x-dlq-reason` carries the class (`HANDLER_FAILED`);
  - `x-dlq-error` carries `<ExceptionType>: <one-line message>`, at most 300 characters, no stack trace.
  - One header is added, the allowed contract edit: **`x-dlq-attempts`** (`1` for an envelope problem, the retry limit for `HANDLER_FAILED`).
- **Test hooks**, never in production:
  - Orchestrator: `ORCHESTRATOR_TEST_FAIL_EVENT_IDS`, `-tags testhooks` builds only;
  - Inventory: `inventory.test.fail-event-ids`, test profile only (`HookAbsentInDefaultProfileTest`).
- **Tests (real Kafka):**
  - `TestPermanentFailureGoesToTheDLQAfterBoundedRetriesWithoutBlockingThePartition`;
  - `TestTransientFailuresAreRetriedForeverAndNeverDeadLettered`;
  - `PermanentFailureTest`;
  - the existing outage tests (`TestDatabaseOutageRetriesWithoutCommittingAndLosesNothing`, `DatabaseOutageTest`), unchanged.

## ADR-046: Relay quarantine: a row that can never be sent is set aside, its order's later rows are held

- **Date:** 2026-12-07 (Task 28)
- **Amended by ADR-050 (Gate #3):** only a PERMANENT send error is counted; retriable, timeout, network and unknown errors never are.
- **Before:** a row whose send always failed stopped the relay for **every** order. ADR-031 only logged it and counted it as poison.
- **Decision**, the same in both relays:
  - **Counting:** a failed send is counted in the row (`failure_count`) **only if a broker answers a ping right after the failure**:
    - Go: `kgo.Client.Ping`;
    - Java: `Admin.describeCluster`, 5 s.

    During an outage every row fails and none is at fault, so nothing is counted and nothing is quarantined. Without this, a long outage would quarantine every row one after another.
  - **Quarantine:** at `RELAY_QUARANTINE_AFTER` / `INVENTORY_RELAY_POISON_THRESHOLD` counted failures (default 10), `quarantined_at` is set in the same `UPDATE`. The relay then:
    - logs ERROR with `seq`, `eventId` and `orderId`;
    - counts it in `orchestrator_relay_quarantined_total` / `inventory_relay_quarantined_total`;
    - goes on at once with other rows.
  - The gauges `*_outbox_quarantined` show what is set aside. The oldest-unpublished age keeps growing, so `OutboxOldestUnpublishedOver60s` also fires.
  - **Ordering:** the batch query skips a quarantined row and every row with the same `msg_key` and a higher `seq` (`NOT EXISTS`, served by the partial index `outbox_quarantined_key_idx`). Per-order ordering (rule 8) is never broken; other orders are unaffected.
  - **Release** is a human step: `scripts/outbox.ps1 release <seq>` clears `quarantined_at` and `failure_count`. The row is then first in `seq` order again for its key, followed by the held rows.
  - **The count is in the row,** not in memory, so it survives a leader change.
- **Inventory's metric `inventory.outbox.poison_total` is replaced** by `inventory.relay.quarantined` and `inventory.outbox.quarantined`.
- **Tests:**
  - `TestPoisonRowIsQuarantinedOtherOrdersFlowAndReleaseResumesInOrder`, `TestFailuresWhileNoBrokerAnswersAreNotCountedTowardQuarantine` (Go, real Kafka);
  - `RelayPoisonRowTest`, rewritten from the Task 14 "never skip" test (Java, real Kafka);
  - `RelayBrokerOutageTest`, which now also asserts that nothing is counted during a real broker stop.

## ADR-047: DLQ review and replay with a small Go operator tool

- **Date:** 2026-12-07 (Task 28)
- **Decision:** `scripts/dlq.ps1` wraps `services/order-orchestrator/cmd/dlq` (package `internal/dlqtool`, franz-go). It is built to `.run\dlq.exe` on first use.
  - It is an operator CLI, **not a service**: no port, no database, no new topic.
  - It lives in the Orchestrator's module only to reuse its Kafka client; the Kafka console tools cannot reproduce arbitrary bytes and headers exactly.
- **Commands:**
  - `list`: counts per partition and the latest records with headers;
  - `show <p> <o>`: one record with its bytes;
  - `replay <p> <o> [-Force]`;
  - `unreplayed`: JSON, used by invariant I9.
- **Replay** produces the **original key and value bytes unchanged** to `x-original-topic`, partition `x-original-partition`, so the record lands behind its own key's history whoever produced it. It adds one header, `x-replayed-from: <dlq topic>/<partition>/<offset>`, which is also how "replayed" is known: no new table, no new topic.
- **Refused without `-Force`:** `x-dlq-reason` `NOT_JSON`, `ENVELOPE_INVALID`, `DATA_INVALID` and `KEY_MISMATCH`. Those describe the bytes themselves, so a replay would fail the same way.
- **Why a replay is safe:** a dead-lettered record wrote nothing, not even its inbox row, so a replay after the fix is applied normally. A second replay, or a replay of something that was applied meanwhile, is dropped by the inbox (rule 3) or by the status guards (ADR-048).
  - > Correction (2026-12-25): "applied normally" was not safe for an **OrderCreated whose order had been cancelled meanwhile**: it reserved stock for a CANCELLED order and nothing released it (D-82). Since the D-82 fix the cancel leaves a tombstone row and such a replay is "already answered". The fix is not retroactive: do not replay the OrderCreated of an order whose cancel was handled by an Inventory without it. See the correction in ADR-048.
- **I9** (`scripts/lib/invariants.ps1`) is a **listed warning, never a failure**. It lists final orders whose reservation is still RESERVED while an unreplayed DLQ record exists for the order, which is what a DLQ'd OrderCancelled or OrderConfirmed leaves.
- **Tests:**
  - `TestDLQReplayIsAppliedExactlyOnceAfterTheCauseIsRemoved` (Go, real Kafka): applied once, the second replay is a duplicate, `NOT_JSON` refused, `unreplayed` lists only the refused one;
  - `PermanentFailureTest` (Java): a replay after `heal` is applied once, and a second one changes nothing.

## ADR-048: Retention: topics 7 days, inboxes at least twice that, only published outbox rows pruned; the replay-safety rule

- **Date:** 2026-12-07 (Task 28)
- **Topics:** an explicit `retention.ms` of 7 days on all four topics. `create-topics.ps1` sets it on create, re-applies it to existing topics and verifies it.
- **ONE rule for database retention:**
  - **published** outbox rows are deleted when older than 7 days (`OUTBOX_RETENTION`, `INVENTORY_OUTBOX_RETENTION_HOURS`);
  - inbox rows (`processed_events` in both services, `callback_inbox`) are deleted when older than 14 days (`INBOX_RETENTION`, `INVENTORY_INBOX_RETENTION_HOURS`), which must be **at least twice the topic retention**: startup fails otherwise;
  - **an unpublished or quarantined outbox row is never deleted:** the `WHERE` clause cannot select it.
- **How it runs:** hourly, in batches of 500 rows, each batch one short `DELETE ... WHERE key IN (SELECT ... ORDER BY time LIMIT n)`, with new indexes on the time columns (Orchestrator 00011, Inventory V4).
- **Why 2x:** any record still on a topic (redelivered after a rebalance, or a consumer reset to the earliest offset) then still finds its inbox row, so it remains a plain duplicate.
- **The replay-safety rule.** Some replays arrive after the inbox row was pruned: a DLQ replay weeks later, or a manual reset. Such a replay must still change nothing, through each handler's own guard:
  - **Inventory:**
    - OrderCreated: `reservations UNIQUE(order_id)` gives "already answered", nothing emitted;
    - OrderCancelled: `UPDATE ... WHERE status='RESERVED' RETURNING` gives "nothing to release", no second InventoryReleased;
    - OrderConfirmed: `WHERE status='RESERVED'` gives "nothing to commit".
  - **Orchestrator:** an inventory result for an order that has moved on is ignored by the guarded transition (rule 5). Payment callbacks for a final attempt are `STALE` / `CONTRADICTION`, never a second outcome.
  - Proven for Inventory by `ReplayAfterPruneTest`: process the three, prune their inbox rows with the real job, replay the same bytes. Stock, reservation statuses and the outbox are unchanged, and nothing is dead-lettered.
  - **Any new handler must keep a guard that does not depend on the inbox.**
  - > Correction (2026-12-24), two cases the rule above missed:
    > - **OrderCreated replayed after the order's cancel (D-82, fixed).** `UNIQUE(order_id)` only helps if a `reservations` row exists. An OrderCreated that went to the DLQ left none, and OrderCancelled found nothing to release and left none either, so a later replay reserved stock that nobody released. Now `ReleaseReservationHandler` first inserts a REJECTED row (`ON CONFLICT (order_id) DO NOTHING`), in the same transaction as the inbox row; if it inserts, there was nothing to release and the row is a tombstone (ADR-028); if not, the guarded release runs as before. A later OrderCreated is `ALREADY_ANSWERED`: no stock taken and **no event emitted**, so no reject reason reaches the Orchestrator and no contract changes. No migration: `REJECTED` exists since V2. Orders cancelled before the fix have no tombstone.
    > - **InventoryReleased replayed to the Orchestrator (D-83, open).** The transition CANCELLED -> CANCELLED is always applied, so once the inbox row is pruned a replay adds a duplicate history row. No effect on state or stock.
- **Tests:**
  - `TestRetentionDeletesOnlyOldPublishedOutboxRowsAndOldInboxRows`, `TestRetentionConfigKeepsTheInboxTwiceTheTopicRetention`, `TestInboxRetentionMustBeAtLeastTwiceTheTopicRetention` (Go);
  - `RetentionTest`, `ReplayAfterPruneTest` (Java).
  - The test rows are backdated 400 days and pruned with a 399-day horizon, so real dev rows are never touched.

## ADR-049: Wake the payment initiator when an order becomes STOCK_RESERVED (Task 30, measured)

- **Date:** 2026-12-07 (Task 30)
- **Scope of the claim (Gate #3):** this decision reduces **LATENCY** (idle waiting), not a capacity or throughput limit. The test did **not reach saturation**: baseline end-to-end p95 was flat at 812.5 / 823.5 / 840.6 ms across 5 / 10 / 25 req/s (`docs/perf/raw/baseline/L*.json`). **Each level ran once.** It is not a capacity claim.
- **Evidence:** `docs/perf/bottleneck-analysis.md`, written before the change; `docs/perf/raw/analysis/stages-baseline.json`.
  - Nothing was saturated at 5, 10 or 25 req/s.
  - About 95% of the time from order to confirmation was idle polling. The largest single wait was the payment initiator's 500 ms idle poll: STOCK_RESERVED → PAYMENT_PENDING averaged 218.5 / 235.8 / 235.8 ms, with a maximum of 493.1 / 499.4 / 503.2 ms (the interval).
- **Decision:** after the consumer COMMITS an InventoryReserved that moved an order to STOCK_RESERVED, it calls `AfterReserved`. `main` wires that to a non-blocking send on a one-slot channel, and one idle initiator loop wakes at once.
  - **The poll stays as the fallback** (other instances, a missed signal, resumes).
  - **Error back-off is never cut short** by a wake-up.
  - **The order is still claimed by the same `InitiateNext` query.** Nothing about rule 11 changes: INITIATING is committed before the call, and `attemptId` is stable.
- **Rejected:**
  - a lower `PAYMENT_INITIATOR_INTERVAL` (5x more idle database polling, still a wait);
  - Postgres `LISTEN/NOTIFY` (a listener connection and reconnect logic for the same effect);
  - shortening the relay polls: two components in two services, the next candidate, not done here (one fix per task).
- **Measured** (same k6 script, levels and method; `docs/perf/after-2026-12-07.md`, values in `docs/perf/raw/analysis/compare.json`):

  | Level | STOCK_RESERVED → PAYMENT_PENDING avg, ms | End-to-end p50, ms | End-to-end p95, ms |
  |---|---|---|---|
  | 5 req/s | 218.5 → 8.1 | 485.1 → 306.4 | 812.5 → 486.2 |
  | 10 req/s | 235.8 → 8.4 | 539.8 → 309.3 | 823.5 → 477.7 |
  | 25 req/s | 235.8 → 8.8 | 546.6 → 321 | 840.6 → 486.6 |

  - Request latency, CPU and error rate were unchanged: `POST /orders` p95 +0.6 to +1.0 ms, CPU average within 1.3 points, 0% errors.
  - The stages the fix did not touch moved 0-7.5%, a rough noise band.
- **Memory state differed:** the after run started each level with 3650 / 3969 / 3603 MB free, against 4080 / 4259 / 4237 MB for the baseline. Both stayed above the 2.5 GB floor throughout; minimum during the after run was 3119 MB.
- **Tests:**
  - `TestWakeEndsTheIdleWaitAtOnce`: 1 h interval; the order is not picked up without a wake and is CONFIRMED within 2 s of one.
  - `TestAfterReservedFiresOnlyForAnAppliedReservation`: fires once, never for a duplicate, a rejection or a stale result, and only after the commit is visible.

## ADR-050: Relay quarantine counts only PERMANENT send errors (Gate #3)

- **Date:** 2026-12-07 (Gate #3 fix of ADR-046)
- **Finding (Gate #3):** both relays counted ANY failed send toward quarantine whenever a broker answered a ping. A transient Kafka error with a reachable broker (LEADER_NOT_AVAILABLE, NOT_ENOUGH_REPLICAS, REQUEST_TIMED_OUT, the 30 s no-ack deadline, a network error) could therefore quarantine a good row after 10 tries, holding its order's later events until a human released it.
- **Reproduced before the fix** (tests written first, run on the old code; raw output `docs/release/raw/gate3/`):
  - Go `TestRetriableErrorsWithABrokerAnsweringAreNeverCountedTowardQuarantine`: `{failures:3 quarantined:true}` with threshold 3;
  - Java `RelayTransientErrorTest.retriableErrors...`: "retriable errors must never quarantine a row", expected false but was true.
- **Decision**, the same in both relays: a failure counts only if (1) its error is **permanent** and (2) a broker answers the ping.
  - **Permanent** (an allowlist): record too large (including the client's own pre-send size check), record batch/list too large, invalid record, invalid topic, serialization (Java), topic / cluster / transactional-id authorization, policy violation, unsupported message format, invalid required acks.
    - Go: `relay.IsPermanent`, on the `*kerr.Error` in the chain: not `Retriable` AND in the allowlist of codes.
    - Java: `SendFailureClassifier.isPermanent`, on the cause chain of the `ExecutionException`: a listed type and no `RetriableException` in the chain.
  - **Everything else is never counted**: retriable errors, `TimeoutException`s, the relay's deadline, network and I/O errors, **producer-session errors** (out-of-order sequence, invalid producer epoch, unknown producer id, fenced), **UNKNOWN_SERVER_ERROR**, a bare `KafkaException`, and anything unrecognised. The same row is retried forever, as during an outage; the outbox-age alert still fires.
- **Default chosen unattended (assumption to confirm):** the Gate #3 text says "kerr non-retriable errors" (Go) and "other non-retriable KafkaExceptions" (Java). I used an **allowlist** of non-retriable errors about the record, topic or permission instead of "every non-retriable error", because several non-retriable codes describe the producer session or are simply unknown (UNKNOWN_SERVER_ERROR), and the same Gate #3 text says anything unknown must never count. **Rejected:** counting every non-retriable code (would quarantine good rows on a producer-session reset).
- **Consequence:** a missing ACL is permanent for every row: rows are quarantined one per threshold until it is fixed (runbook). A poison row whose error is unknown is retried forever instead of being set aside; it shows as a growing outbox age with WARN lines, not as a quarantine.
- **Tests:**
  - classifier unit tests with real client error values: `TestIsPermanentOnlyForRecordTopicAndAuthorizationErrors` (Go), `SendFailureClassifierTest` (Java);
  - a relay with every send failing with retriable, timeout, network and unknown errors while the ping succeeds, for 3x the threshold: the row stays unquarantined, `failure_count` 0, and it is published when the errors stop (Go `TestRetriableErrorsWithABrokerAnsweringAreNeverCountedTowardQuarantine`, Java `RelayTransientErrorTest`);
  - the poison tests now fail with a real permanent error type (`kerr.MessageTooLarge`, `RecordTooLargeException`);
  - **real broker, real client, no fake:** a 1.1 MB record is quarantined while another order flows (Go `TestOversizedRecordIsQuarantinedByTheRealClientWhileOtherOrdersFlow`, Java `RelayTransientErrorTest.aRecordTooLargeForTheBrokerIsQuarantinedByTheRealClientWhileOtherOrdersFlow`). Both clients reject it before sending, at their own size limits (franz-go 1000012-byte batch, Java `max.request.size` 1048576), which sit below the broker's `max.message.bytes` default; a broker-side rejection was not produced, because that needs a topic config change.

## ADR-051: Dev secrets are generated, never committed; .env.example lists names only (Task 32)

- **Date:** 2026-12-08 (Task 32)
- **Decision:**
  - `scripts/init-env.mjs` (also `dev.ps1 init`, and the first step of `dev.ps1 up`) writes a complete `.env` with **random** values for every name in `.env.example`, and creates the dev JWT key pair with `scripts/gen-keys.mjs`.
  - An existing `.env` is never overwritten: its values are kept and only missing names are added. That way the database passwords keep matching the Postgres volume they were created with.
  - `.env.example` now holds names and meaning only; no value, secret or not.
  - CI runs the same script inside the job and masks every secret (`scripts/ci-env.mjs --mask`); the workflow file holds no secret.
- **Keys and non-root containers:** compose bind-mounts `keys/*.pem` as secrets, and a bind mount keeps the host owner. On Linux and macOS, `init-env.mjs` therefore sets both dev PEM files to mode 0644, so the containers' non-root users can read them. These are dev keys; a real deployment uses a secret store.
- **Default chosen unattended (assumption to confirm):** the 0644 mode on the dev private key. **Rejected:** running the gateway as the host user's uid (non-portable), or baking keys into images (a secret in an image layer).
- **Local consequence:** six local passwords still equal the old public `.env.example` defaults, which the secret scan now flags as values found in git history. They were rotated in place (`ALTER ROLE`, then a Redis restart), with no data wiped.

## ADR-052: Compose hardening, and the exceptions (Task 32)

- **Date:** 2026-12-08 (Task 32)
- **Every long-running service has:**
  - `restart: unless-stopped`;
  - `security_opt: no-new-privileges:true`;
  - a memory limit;
  - a healthcheck: in compose for the infrastructure, in the image (`HEALTHCHECK`) for the four apps;
  - `depends_on: condition: service_healthy`, or `service_completed_successfully` for the topic init.
- **The four app containers also have** `cap_drop: [ALL]`, a read-only root filesystem and a 64 MB tmpfs `/tmp`.
- **Exceptions:**
  - **postgres** keeps `CHOWN, DAC_OVERRIDE, FOWNER, SETGID, SETUID`. Its entrypoint fixes the data directory's ownership and switches from root to the postgres user. Its root filesystem stays writable (sockets, run directory).
  - **redis** runs as the image's `redis` user from the start (the custom command bypasses the entrypoint's own privilege drop), with no capabilities. It has **no persistence and no volume**: Redis is a rate limiter and a 2 s cache, never authoritative (rule 15), so a restart simply starts empty. An old root-owned `dump.rdb` in the previous volume made the non-root Redis fail to start; that is how this was found.
  - **kafka** runs as the image's non-root `appuser` with no capabilities. Its root filesystem stays writable (the image writes its config at start).
  - **kafka-init** is a one-shot that creates exactly the four contract topics (rule 18), the same settings as `scripts/create-topics.ps1`. It has no healthcheck or restart policy.
- **Named volumes:** `pg-data` and `kafka-data` (the stateful services).
- **Images are pinned by digest**, the readable tag in a comment: postgres 16.10-alpine, apache/kafka 3.9.1, redis 7.4.5-alpine, golang 1.26 (Go 1.26.11), distroless static-debian12 nonroot, node 24.12.0-bookworm-slim, eclipse-temurin 21 JDK and JRE (noble).
- **Ports:** only the gateway publishes one, on `127.0.0.1` (rule 17). Inside the containers the metrics listeners bind `0.0.0.0` (`METRICS_HOST`), because the default `127.0.0.1` would be unreachable from other containers; the ports are not published. `scripts/compose-check.mjs` checks all of this from the resolved compose model.
- **Stock in the Docker stack:** Inventory runs its default profile, so the test-only stock endpoint does not exist. `scripts/smoke.mjs` puts stock in with admin SQL through `docker compose exec postgres`, as setup; the tested path is HTTP through the gateway only.

## ADR-053: Container images and the CI pipeline (Task 32)

- **Date:** 2026-12-08 (Task 32)
- **Images**, all multi-stage, non-root, with no dev dependencies in the final stage:
  - **Orchestrator:** a static Go build (no test hooks) on distroless as uid 65532. The image has no shell, so a tiny `cmd/healthcheck` binary does the HTTP check.
  - **Inventory:** built with the Maven wrapper on JDK 21, run on JRE 21 as uid 10001. **Amended by ADR-054:** the image and the CI integration job now build with the pinned Maven image instead of the wrapper; the wrapper stays for local development.
  - **Gateway:** built with dev dependencies, then `npm prune --omit=dev`; runs as `node`.
  - **Adapter:** `npm ci --omit=dev`; runs as `node`.
- **Pinning:**
  - committed lockfiles, used with `npm ci`;
  - `go.sum` and `toolchain go1.26.11`, `GOTOOLCHAIN=local` in the image build;
  - `.nvmrc` 24.12.0 and `.java-version` 21;
  - the Maven wrapper with `distributionSha256Sum`;
  - `.gitattributes` forces LF for everything that runs in Linux containers or CI;
  - Dependabot weekly for npm, gomod, maven, docker and github-actions, with a 7-day cooldown.
- **Maven wrapper (assumption to confirm):** the wrapper is `distributionType=only-script`, which downloads and checks the Maven distribution by `distributionSha256Sum`. There is no `maven-wrapper.jar`, so there is nothing for `wrapperSha256Sum` to verify; it is not set. Dependency versions are exact through the Spring Boot parent BOM 4.1.2.
- **CI (`.github/workflows/ci.yml`):**
  - `permissions: contents: read`, a concurrency group, a timeout per job, actions pinned to full SHAs.
  - Jobs:
    1. lint and unit;
    2. contracts;
    3. integration: the real Postgres, Kafka and Redis of the dev overlay on the runner, with the Go, gateway, adapter and Inventory suites;
    4. security: npm audit of production dependencies, govulncheck, and the secret scan over the tree and history;
    5. stack-smoke: build the four images, run the compose check, `up --wait`, `scripts/smoke.mjs`, dump logs on failure, `down -v`.
- **Why smoke, not the full e2e, on the runner:** `scripts/e2e.ps1` drives host processes through Windows PID files and the adapter's test API, which the hardened stack turns off. The smoke covers the same main path through the gateway (order to CONFIRMED, idempotent replay, cancel, 401, cross-customer 404, the callback route not exposed). The full e2e keeps running locally (Task 31).
- **Not changed:** repository settings. The branch-protection command is in the PR body for the owner to run.
- **Amends ADR-052 (found by the Task 32 CI smoke):** Inventory's `/tmp` tmpfs is mounted `exec`. The Kafka client unpacks its native snappy library there, and the Orchestrator's producer compresses with snappy. With the default `noexec`, every fetch of `orderflow.orders.v1` failed (`UnsatisfiedLinkError: failed to map segment`), so orders stayed PENDING; the CI smoke found it. The root filesystem stays read-only.

## ADR-054: CI stops failing on Maven Central downloads (after v1.0.0)

- **Date:** 2026-12-08 (after the v1.0.0 release; PR "CI: stop failing on Maven Central downloads")
- **Why:** two `ci` runs on main failed at stack-smoke, "Build the four images" (47967732419, 47976549306), and two Dependabot runs failed in the integration job (47956847147, 47956723161). In each, the Maven wrapper could not fetch the Maven distribution from `repo.maven.apache.org` (`wget: Failed to fetch ...apache-maven-3.9.16-bin.zip` three times in about 40 s). Every other download in those jobs worked, and the same files built green in later runs. The cause was outside the code, but it failed the pipeline. The run ids and log lines are in `docs/release/ci-reliability.md`.
- **Decision:**
  1. **No Maven download in CI or in the image build.** The Inventory image's build stage is `maven:3.9.16-eclipse-temurin-21`, pinned by digest (`maven@sha256:99e61abc...`, the readable tag in a comment). 3.9.16 is the version of `distributionUrl` in `.mvn/wrapper/maven-wrapper.properties`, so CI, the image and `./mvnw` use the same Maven. The CI integration job copies Maven (`/usr/share/maven`) out of that same image, read from the Dockerfile's `FROM` line so the digest has one source, and runs the Inventory suite on the runner with JDK 21 from `setup-java`. The suite cannot run inside the image: its handler tests call `node` (the contract validator), and `RelayBrokerOutageTest` stops and starts the broker with `docker compose`. Both were found by this PR's first CI runs. The wrapper stays in the repository for local development (`dev.ps1 test-inventory`).
  2. **Downloads retried, and only downloads.** `services/inventory/.mvn/ci/mvn-retry.sh` runs one Maven command:
     - at most 5 tries, with waits of 5, 15, 30 and 60 s (110 s of waiting at most);
     - it retries only when the output shows a download failure (`Could not transfer`, `Failed to fetch`, a 5xx or 429, a timeout, an unknown host...). A compile or test failure fails at once.
     - It is used only for steps that download: `dependency:go-offline` and `package -DskipTests` in the image, and in CI a dependency step that runs one pure unit test (`UtcLogTimestampsTest`) so the test runner's own plugins are fetched too.
     - The real Inventory suite then runs **offline (`-o`) and is never retried**, so a flaky test still fails the build.
  3. **A fallback mirror.** Tries 2, 4 and 5 use `.mvn/ci/mirror-settings.xml`, which sends requests for Maven Central to Google's mirror, `https://maven-central.storage-download.googleapis.com/maven2/`. The settings file is used only inside the image build and the CI dependency step. The mirror's id is `central`, the id of the repository it mirrors. Maven records each downloaded file's source id, and a file recorded under another id counts as missing in a later build without that file (also offline). With the same id, the local repository is identical whichever source served it.
  4. **Caches.**
     - **Image build:** a BuildKit cache mount keeps `~/.m2` between local builds. The dependency layer copies the repository into `/deps`, so the layer itself holds the dependencies.
     - **stack-smoke:** `docker/setup-buildx-action` (pinned SHA) plus `actions/cache` keep that layer between runs, through `.github/compose.ci-cache.yml` (`cache_from` and `cache_to` of type `local`, CI only).
     - **integration job:** `actions/cache` keeps `~/.m2/repository`, replacing `setup-java`'s Maven cache (`setup-java` now only installs the JDK).
     - **stack-smoke cache folder:** `.ci-cache/` inside the workspace (git-ignored). `docker compose build` goes through Bake, which may write the working directory but needs an explicit grant for any folder outside it (the first CI run failed with `additional privileges requested: pass "--allow=fs=/home/runner/work/_temp"`). Turning Bake's check off was rejected.
- **Checksums stay on:** every try runs with `--strict-checksums`, so a checksum mismatch fails the download from either source. No flag that weakens verification is passed.
- **Rejected:**
  - **Leaving it as is:** the existing retry (3 tries in about 40 s, Task 32) did not outlast the outages, and a red main teaches people to ignore red.
  - **Vendoring the dependencies** (committing the Maven repository, or a `go-offline` archive, to git): it would add hundreds of MB to the history, every Dependabot bump would add a binary diff, and reviewing jars in pull requests is not realistic. The caches give most of the benefit without that.
  - **Retrying the whole `verify`:** it would also retry failing tests and hide flaky ones (D-72 and D-78 were found because they failed).
- **Supply-chain trade-off of the mirror:**
  - A second source can serve an artifact. Google's mirror is a copy of Maven Central, not a different repository: same coordinates, same `.sha1` and `.md5` files.
  - Strict checksums make a corrupted or truncated download fail. They do **not** protect against a mirror that serves a consistent but different artifact together with matching checksum files: Maven checksums prove integrity, not origin.
  - The exposure is limited:
    - the mirror is used only after Maven Central failed on that try;
    - only in CI and the image build, never locally;
    - every version is exact (the Spring Boot parent BOM), so nothing new is resolved through it;
    - a Dependabot bump is still resolved and reviewed in its own pull request.
  - Signature verification (PGP) of every artifact would close the gap. It is not set up; see "Assumptions to confirm".
- **Assumptions to confirm:**
  - Google's Maven Central mirror is acceptable as a second source for CI and image builds, as above.
  - Maven 3.9.16 stays the version of both the wrapper and the image. Dependabot proposes the two separately (maven-wrapper and docker), so a bump should move both together.
  - The CI cache keys: the image cache by `pom.xml`, the Dockerfile and `.mvn/**`; the Maven repository cache by `pom.xml`.
