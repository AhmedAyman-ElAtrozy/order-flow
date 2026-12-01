# Week 2 review: gateway, inventory domain, vertical slice

Covers Tasks 07 to 12. Status as of 2026-12-01. Decisions are in [docs/decisions.md](../decisions.md) (ADR-021 to ADR-028).

## One command

```powershell
.\scripts\demo-vertical-slice.ps1                      # about 2 min, includes the inventory test suite
.\scripts\demo-vertical-slice.ps1 -SkipInventoryTests  # about 40 s
```

It brings the platform up, builds and starts the Orchestrator (relay on) and the gateway, and logs in as customer `alice` **through the gateway**. Then it creates an order, reads it back as `PENDING`, and reads `OrderCreated` from `orderflow.orders.v1`. It checks that the key is the orderId and that `correlationId` and `causationId` both equal the gateway's `X-Correlation-Id`. It also checks the envelope against `contracts/` and confirms the Orchestrator's log line has the same correlationId. Inventory is covered by its test suite (step 7). It stops every process it started, and stops the containers too if it started them.

## What was built

| Task | PR | What |
|---|---|---|
| 07 gateway auth | #8 | `services/api-identity` (NestJS 11, TS strict): `POST /auth/login` (argon2id, dummy hash for unknown users), RS256 JWTs via `node:crypto` (`iss=orderflow-api-identity`, `aud=orderflow`, now in contracts/http.md), global `JwtAuthGuard` and `RolesGuard` (fail closed), `identity.users` migrated as `identity_svc`, 4 synthetic seed users, pino JSON logs with a correlationId on every line and no secrets |
| 08 gateway orders | #9 | `OrderServiceClient` (undici, one 3 s deadline, one retry only on reset/refused and only for GET and `POST /orders`), the order and admin routes as role-checked forwards, `AllExceptionsFilter` relay rules, Redis Lua token bucket (per user id, per IP for login, fails open), `run-gateway`, `demo-gateway.ps1` |
| 09 inventory domain | #10 | `services/inventory` (Spring Boot 4.1.2, JDK 21 enforced, Maven wrapper with SHA-256): Flyway V1 schema as `inventory_svc`, four `JdbcClient` repositories, a test-profile-only `StockAdminController`, `test-inventory` and `run-inventory` (JAVA_HOME set per run) |
| 10 atomic reservation | #11 | `ReservationService.reserve`: one conditional UPDATE per line, SKU lock order, savepoint rollback, idempotent per order. 50 concurrent buyers of 10 units, repeated 10 times. The read-then-write mutation fails 10/10 |
| 11 inbox and handlers | #12 | Reserve, Release and Commit handlers (one `@Transactional` each, inbox first), contract-valid outbox envelopes (checked by the shared Node validator), failure injection, the **answer-once** rule with a `REJECTED` tombstone (V2) |
| 12 vertical slice | this PR | `scripts/demo-vertical-slice.ps1`, this review |

**Test counts at the end of the week:** Go `go test ./...` all packages ok; gateway jest 108 passed + 1 interop test, which needs a running Orchestrator and passed with `-Interop`; inventory `mvnw verify` 63 passed; `dev.ps1 contracts` 7 passed / 24 of 24 invalid rejected; `dev.ps1 verify` 24 of 24.

## Assumptions (please confirm)

1. **Temporary public 501 on cancel.** `POST /orders/{id}/cancel` passes the Orchestrator's `501 NOT_IMPLEMENTED` through, as the Task 08 criterion requires. It is outside the public status list in CLAUDE.md and contracts/ until Task 16 implements cancel (ADR-019, ADR-025).
2. **Orchestrator 4xx `message` passes through.** contracts/http.md says "no upstream messages passed through". I applied that to 5xx and to non-Orchestrator upstreams, because Orchestrator 4xx bodies are ours and contract-shaped. Extra fields are stripped and the gateway's correlationId is used.
3. **Versions:** NestJS **11** (12 is ESM-only and doesn't run under ts-jest), TypeScript **6** (typescript-eslint and ts-jest need <7), Spring Boot **4.1.2**, Maven **3.9.16**, undici **7.30.2**, ioredis **6.0.0**. Each is the newest release at least two weeks old that works with the rest.
4. **Rate-limit defaults:** 30 burst at 5 requests/s per user; 10 login attempts per IP, then one more every 5 s. The socket IP is used and `X-Forwarded-For` is ignored, because the gateway is the edge.
5. **Seed users** keep the UUIDs from `scripts/dev-token.mjs`. Their passwords come from `IDENTITY_SEED_PASSWORD_*` (defaults in `.env.example`).
6. **The answer-once rule (ADR-028, you chose it)** changed the Task 09 schema: `reservations.status` also allows `REJECTED` (migration V2).
7. **Duplicate SKUs inside one OrderCreated** are a caller error (`IllegalArgumentException`), not a business rejection.

## Shortcuts taken

- The identity schema uses a ~60-line in-code migration runner (advisory lock plus `schema_migrations`), not a migration library.
- The gateway derives its public key from `keys/private.pem`. There is one key pair, with no `kid` or rotation.
- Java tests validate envelopes by calling the Node validator (`node` and `scripts/node_modules` are required), not with a Java schema library.
- The Task 10 mutation test was run by hand in a scratch copy. It is not automated.
- `StockAdminController` (test profile) is the only way to put stock in. No real stock-keeping flow exists (out of scope).
- The demos read Kafka with `kafka-console-consumer --from-beginning`, so they get slower as the topic grows (fine for dev).
- The gateway is not in `docker-compose.yml` yet. Everything runs on the host against the dev ports.

## Known risks

| Risk | Impact | Mitigation / owner |
|---|---|---|
| Inventory does not consume Kafka yet (Task 13) and has no relay (Task 14) | Every order stays `PENDING`. Inventory outbox rows would pile up unpublished | Planned next. The handlers and outbox are already in place |
| Once the expiry worker exists, PENDING orders older than 15 min become `CANCELLED(EXPIRED)` | Orders created before Task 13 is live will expire | Expected by rule 14. Don't treat it as a bug |
| Tests share the dev database | A crashed test can leave rows behind (unique ids keep tests isolated, `@AfterEach` cleans up) | `dev.ps1 reset` wipes everything |
| Windows antivirus locks freshly downloaded jars on first `mvnw` runs | "being used by another process" build failures | Re-run. It stops once `~/.m2` is full (ADR-026) |
| Login rate limit is per socket IP | Behind a future load balancer, every client would share one bucket | Add a trusted-proxy setting when a proxy is introduced |
| `occurredAt` = `now()` (transaction start), not commit time | Seconds of skew at most | Same choice on both services (ADR-020, ADR-028) |
| JWT key has no rotation | A leaked key means every token is forgeable until the key is replaced | Out of scope for dev. Real deployments use a secret store and `kid` |

## Open questions

1. Is the temporary public 501 on cancel acceptable until Task 16? (Assumption 1)
2. Is passing Orchestrator 4xx messages through OK? (Assumption 2)
3. Should the gateway join `docker-compose.yml` now as the only published port (rule 17), or with the full compose stack later?
4. Do you want JWT key rotation (`kid` plus a JWKS-style set) planned, or is one dev key pair fine for this project?
5. Task 13: should duplicate SKUs in OrderCreated go to the DLQ (permanent error, my default), or be answered with `InventoryRejected(INVALID_QUANTITY)`?

## What Task 13 (Inventory Kafka consumer) needs from this week

- **Call the handlers, don't re-implement them.** OrderCreated goes to `ReserveStockHandler.handle(EventMeta, items)`, OrderCancelled to `ReleaseReservationHandler.handle(EventMeta)`, and OrderConfirmed to `CommitReservationHandler.handle(EventMeta)`. Each is one transaction (inbox, effect, outbox), and each returns a `HandlerOutcome`. Every outcome, `DUPLICATE_EVENT` and `ALREADY_ANSWERED` included, means "commit the offset".
- **Before calling a handler:**
  1. Validate the envelope, and send it to `orderflow.orders.v1.dlq` if invalid.
  2. Skip unknown (type, version) pairs **without** writing to `processed_events`.
  3. Build `EventMeta(eventId, orderId, correlationId)`, and parse `data.items` into `List<Item>`.
- **Offsets:** commit manually, **after** the handler returns, because its transaction has committed by then (rule 4). If a handler throws, don't commit. `IllegalArgumentException` (duplicate SKUs) is a permanent error and goes to the DLQ. Database errors are transient: retry them.
- **Ordering:** the key is the orderId, so per-order ordering comes from the partition. The reservation code also guards against concurrent duplicates (claim first, SKU lock order).
- **Logging:** every line needs `orderId` and `correlationId` (the handlers already log them).
- **Then Task 14:** `OutboxRepository.unpublished(limit)` and `markPublished(seq)` are ready, along with the partial index, for a single-leader relay.
