# OrderFlow operations runbook

How to start, check, troubleshoot and recover OrderFlow. The client is fictional and payments are simulated by the payment adapter; there is no real money and no real provider.

- **Part 1** (this half): operating the system, by task and by symptom.
- **Part 2:** one section per alert in [ops/alerts.yml](../ops/alerts.yml).

**Conventions:**
- **Commands** are PowerShell, run from the repository root.
- **Two run modes:**
  - **The stack** (`docker-compose.yml`): all four services as containers. This is how OrderFlow runs.
  - **Dev mode** (`.\scripts\dev.ps1 up`): only Postgres, Kafka and Redis in Docker, with their ports on 127.0.0.1 (`docker-compose.dev.yml`); the four services run on the host, as the test suites and `scripts/e2e.ps1` do.
- **A block preceded by `<!-- runbook-test -->`** is executed in order by `.\scripts\runbook-test.ps1` against a running stack, and must pass. Those blocks only read, or say how they clean up.

## 1. The system in one screen

```
 client ──HTTPS-less HTTP──► api-identity (gateway, NestJS)  127.0.0.1:3000  ◄─ the ONLY published port (rule 17)
                               │ JWT (RS256), rate limit (Redis), validation
                               ▼
                      order-orchestrator (Go) ── owns order state; outbox ─► Kafka orderflow.orders.v1
                        ▲     │   ▲                                            │
     signed callbacks   │     │   │ orderflow.inventory.v1                     ▼
   (HMAC, rule 12)      │     │   └──────────────────────────────── inventory (Spring Boot): reserve/commit/release, outbox
                        │     ▼ POST/GET /payments (X-Service-Token)
                      payment-adapter (Node): SIMULATED payments, decides outcomes by scenario
   Postgres: one database, four schemas, one role each. Redis: rate limit + 2 s cache only (rule 15).
```

| Service (compose name) | API port in the container | Published on the host | Metrics / health (internal only) |
|---|---|---|---|
| api-identity | 3000 | `127.0.0.1:${GATEWAY_HOST_PORT}` (default 3000) | `:9101/metrics` |
| order-orchestrator | 8080 (`/healthz`, `/readyz`) | no | `:9102/metrics` |
| inventory | 8081 | no | `:9103/actuator/health`, `:9103/actuator/prometheus` |
| payment-adapter | 8080 | no | `:9104/metrics` |
| postgres | 5432 | dev overlay only: `127.0.0.1:${POSTGRES_HOST_PORT}` (5433) | `pg_isready` |
| kafka | 19092 (clients), 9093 (controller) | dev overlay only: `127.0.0.1:9092` | `kafka-broker-api-versions.sh` |
| redis | 6379 | dev overlay only: `127.0.0.1:6379` | `redis-cli ping` |

In dev mode the services listen on the host instead: gateway 3000, Orchestrator 8080, Inventory 8081, adapter 8083, metrics 9101-9104, all on 127.0.0.1.

## 2. Start, stop, restart

**First time:** generate `.env` (random dev secrets) and the dev JWT keys. An existing `.env` keeps its values.

```powershell
node scripts/init-env.mjs
```

**The whole stack.** `--wait` returns when every service is healthy. The first run builds four images: allow several minutes and about 4 GB free (`docs/operations/memory.md`).

```powershell
docker compose up -d --wait --wait-timeout 300
```

<!-- runbook-test -->
```powershell
# Every running service must be healthy (kafka-init is a one-shot that exits 0 and is not listed).
$rows = @(docker compose ps --format '{{.Service}} {{.Health}}')
$rows
$bad = @($rows | Where-Object { $_ -notmatch ' healthy$' })
if ($rows.Count -lt 7 -or $bad.Count) { throw "not all healthy: $($bad -join ', ')" }
```

**Stop:**

```powershell
docker compose down          # keeps the data (volumes pg-data, kafka-data)
docker compose down -v       # ALSO deletes all data: orders, stock, payments, topics
```

**One service.** Restarting is safe at any time: the outbox, the inbox and the committed offsets make every service resume where it stopped. Restart the one you need:

<!-- runbook-test -->
```powershell
docker compose restart payment-adapter
docker compose up -d --wait --wait-timeout 120 payment-adapter
if ($LASTEXITCODE) { throw 'payment-adapter did not become healthy' }
```

After a code change: `docker compose up -d --build --wait <service>`.

**Dev mode:**
- `.\scripts\dev.ps1 up` starts Postgres, Kafka and Redis with loopback ports and creates the topics. It does not start the four app containers.
- `.\scripts\dev.ps1 down` stops them; `.\scripts\dev.ps1 reset` deletes their data.
- To run one service on the host: `.\scripts\dev.ps1 run-orchestrator` (likewise `run-gateway`, `run-inventory`, `run-payment-adapter`).
- **Do not run both modes at once:** they share the project name, the volumes, port 3000 and the network `orderflow-net`.

**The admin tools need the infrastructure ports:**
- `scripts/dlq.ps1` reads Kafka from the host, so it needs dev mode, or the stack started with the overlay: `docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d --wait`. That adds the three loopback ports and recreates those containers.
- `scripts/outbox.ps1` and the SQL below use `docker compose exec`, which works in both modes.

## 3. Health and readiness

| Service | Liveness | Readiness |
|---|---|---|
| order-orchestrator | `GET :8080/healthz` (process up) | `GET :8080/readyz` (the database answers); the image's HEALTHCHECK runs `/healthcheck http://127.0.0.1:8080/readyz` |
| inventory | `GET :9103/actuator/health` | the same (database and Kafka consumer started) |
| api-identity, payment-adapter | `GET :9101/metrics`, `:9104/metrics` answer 200 | the image HEALTHCHECK uses the same endpoint |
| postgres, kafka, redis | compose healthchecks | |

<!-- runbook-test -->
```powershell
docker compose exec -T order-orchestrator /healthcheck http://127.0.0.1:8080/readyz
if ($LASTEXITCODE) { throw 'orchestrator not ready' }
docker compose exec -T inventory curl -fsS http://127.0.0.1:9103/actuator/health
if ($LASTEXITCODE) { throw 'inventory not healthy' }
docker compose exec -T api-identity node -e "fetch('http://127.0.0.1:9101/metrics').then(r=>process.exit(r.ok?0:1),()=>process.exit(1))"
if ($LASTEXITCODE) { throw 'gateway metrics listener down' }
docker compose exec -T payment-adapter node -e "fetch('http://127.0.0.1:9104/metrics').then(r=>process.exit(r.ok?0:1),()=>process.exit(1))"
if ($LASTEXITCODE) { throw 'adapter metrics listener down' }
```

**Reading a metric.** The metrics ports are not published, so read them from inside the network; the gateway container has `node`.
- Set `$url` to the service: `http://order-orchestrator:9102/metrics`, `http://inventory:9103/actuator/prometheus`, `http://payment-adapter:9104/metrics`, or `http://127.0.0.1:9101/metrics` (the gateway itself).
- Set `$pattern` to the metric names you need, as a regular expression. Each symptom below names its metrics.

<!-- runbook-test -->
```powershell
$url = 'http://order-orchestrator:9102/metrics'
$pattern = '^orchestrator_(outbox_oldest|relay_leader|relay_publish_errors_total|outbox_quarantined|reconciler_checks_total|payment_attempts_open)'
docker compose exec -T -e URL=$url -e PATTERN=$pattern api-identity node -e "fetch(process.env.URL).then(r=>r.text()).then(t=>console.log(t.split('\n').filter(l=>new RegExp(process.env.PATTERN).test(l)).join('\n')))"
if ($LASTEXITCODE) { throw 'could not read the metrics' }
```

**Logs.** Every line is JSON with `timestamp`, `level`, `service`, `message`, `correlationId` and, when known, `orderId`.

<!-- runbook-test -->
```powershell
docker compose logs --tail 5 --no-log-prefix order-orchestrator
if ($LASTEXITCODE) { throw 'no logs' }
```

## 4. Environment variables (names, meaning, defaults; no values)

**Secrets** come from `.env` (generated by `node scripts/init-env.mjs`, git-ignored) and are marked **secret** below. Everything else has a default, and the compose file sets only what differs from it. The full lists, with every default, are in the header comment of each service's configuration:
- `services/order-orchestrator/internal/config/config.go`;
- `services/inventory/src/main/resources/application.yml`;
- `services/api-identity/src/common/config.ts`;
- `services/payment-adapter/src/config.js`.

**`.env` (compose and the scripts):** `POSTGRES_ADMIN_USER`, `POSTGRES_ADMIN_PASSWORD` (**secret**), `IDENTITY_DB_PASSWORD` / `ORDERS_DB_PASSWORD` / `INVENTORY_DB_PASSWORD` / `PAYMENTS_DB_PASSWORD` (**secret**, one per schema role), `KAFKA_CLUSTER_ID`, `REDIS_PASSWORD` (**secret**), `IDENTITY_SEED_PASSWORD_ALICE|BOB|SAM|OLGA` and `LOADTEST_PASSWORD` (**secret**, synthetic users), `PAYMENT_SERVICE_TOKEN` (**secret**, at least 16 chars), `PAYMENT_CALLBACK_SECRET` (**secret**, at least 32 chars), `POSTGRES_HOST_PORT` (5433), `GATEWAY_HOST_PORT` (3000).

| Service | Variable | Default | Meaning |
|---|---|---|---|
| all four | `*_DB_HOST`, `*_DB_PORT`, `*_DB_NAME`, `*_DB_USER` | `127.0.0.1`, `5433`, `orderflow`, `<schema>_svc` | database; compose sets `postgres:5432` |
| all four | `METRICS_HOST` / `INVENTORY_METRICS_HOST` | `127.0.0.1` | metrics bind address; compose sets `0.0.0.0` (not published) |
| api-identity | `GATEWAY_HTTP_HOST`, `GATEWAY_HTTP_PORT` | `0.0.0.0`, `3000` | public listener |
| api-identity | `JWT_PRIVATE_KEY_PATH` | `keys/private.pem` | **secret file**: signs tokens (compose: `/run/secrets/jwt_private_key`) |
| api-identity | `JWT_ISSUER`, `JWT_AUDIENCE`, `JWT_TTL_SECONDS` | `orderflow-api-identity`, `orderflow`, `900` | token claims (must match the Orchestrator) |
| api-identity | `ORCHESTRATOR_BASE_URL`, `ORCHESTRATOR_TIMEOUT_MS` | `http://order-orchestrator:8080`, `3000` | upstream; one deadline per call |
| api-identity | `REDIS_HOST`, `RATE_LIMIT_USER_CAPACITY`, `RATE_LIMIT_USER_REFILL_PER_SEC`, `RATE_LIMIT_LOGIN_CAPACITY`, `RATE_LIMIT_LOGIN_REFILL_PER_SEC` | `127.0.0.1`, `30`, `5`, `10`, `0.2` | rate limits (fail open, rule 15) |
| order-orchestrator | `ORCHESTRATOR_HTTP_ADDR` | `:8080` | internal API |
| order-orchestrator | `JWT_PUBLIC_KEY_PATH` | `keys/public.pem` | verifies tokens itself (rule 16) |
| order-orchestrator | `KAFKA_BROKERS` | `127.0.0.1:9092` | compose: `kafka:19092` |
| order-orchestrator | `RELAY_POLL_INTERVAL`, `RELAY_QUARANTINE_AFTER` | `250ms`, `10` | outbox relay |
| order-orchestrator | `CONSUMER_RETRY_MAX`, `CONSUMER_PERMANENT_MAX_ATTEMPTS` | `30s`, `5` | consumer retries, then DLQ |
| order-orchestrator | `ORDER_EXPIRY_AFTER` | `15m` | PENDING older than this becomes CANCELLED/EXPIRED (rule 14) |
| order-orchestrator | `PAYMENT_ADAPTER_URL`, `PAYMENT_CALLBACK_URL` | `http://payment-adapter:8080`, `http://order-orchestrator:8080/internal/payment-callbacks` | payment calls and callbacks |
| order-orchestrator | `PAYMENT_TIMEOUT`, `PAYMENT_UNKNOWN_CHECK_AFTER`, `PAYMENT_PENDING_CHECK_AFTER`, `PAYMENT_RECONCILE_MAX_PER_HOUR` | `3s`, `5s`, `2m`, `30` | timeout means UNKNOWN (rule 11); reconciliation timing |
| order-orchestrator | `TOPIC_RETENTION`, `OUTBOX_RETENTION`, `INBOX_RETENTION` | `168h`, `168h`, `336h` | inbox at least 2x topic, or startup fails (ADR-048) |
| inventory | `INVENTORY_HTTP_ADDRESS`, `INVENTORY_HTTP_PORT` | `0.0.0.0`, `8081` | internal API |
| inventory | `KAFKA_BROKERS`, `INVENTORY_KAFKA_GROUP_ID`, `INVENTORY_CONSUMER_CONCURRENCY` | `127.0.0.1:9092`, `inventory-orders`, `3` | consumer |
| inventory | `INVENTORY_RELAY_POISON_THRESHOLD`, `INVENTORY_RELAY_SEND_TIMEOUT_MS` | `10`, `30000` | relay quarantine, send deadline |
| inventory | `SPRING_PROFILES_ACTIVE` | default | `test` adds the test-only stock endpoint and crash hooks: never in the stack |
| payment-adapter | `PAYMENT_HTTP_HOST`, `PAYMENT_HTTP_PORT` | `0.0.0.0`, `8080` | internal API |
| payment-adapter | `PAYMENT_ENABLE_TEST_API` | `false` | test-only scenario API; `false` in the stack (`scripts/compose-check.mjs` C3) |
| payment-adapter | `PAYMENT_CALLBACK_ALLOWED_ORIGINS` | `http://order-orchestrator:8080` | the only callback target allowed (SSRF guard) |
| payment-adapter | `PAYMENT_CALLBACK_MAX_BACKOFF_MS`, `PAYMENT_CALLBACK_ALERT_AFTER_TRIES` | `60000`, `10` | callback retries never stop; alert after 10 |

## 5. Troubleshooting by symptom

**SQL runs as the schema's own role, never as a superuser,** from inside the Postgres container (local socket):
- `orders_svc` for `orders.*`;
- `inventory_svc` for `inventory.*`;
- `payments_svc` for `payments.*`;
- `identity_svc` for `identity.*`.

### An order is stuck PENDING

- **Look:**
  - `GET /orders/{id}/history`;
  - `.\scripts\trace-order.ps1 <orderId> -Compose`;
  - the orders waiting for Inventory. The age filter hides orders that are normal for a second; **lower or remove it during an incident**: a fresh outage shows nothing older than a minute at first (found in the Task 33 cold read).

<!-- runbook-test -->
```powershell
docker compose exec -T postgres psql -U orders_svc -d orderflow -c "SELECT id, status, created_at FROM orders.orders WHERE status = 'PENDING' AND created_at < now() - interval '1 minute' ORDER BY created_at LIMIT 20;"
if ($LASTEXITCODE) { throw 'query failed' }
```

- **Causes:**
  - the Orchestrator's OrderCreated not yet on Kafka (outbox age, below);
  - Inventory not consuming (`inventory_kafka_records_total` flat, consumer lag);
  - the record dead-lettered (`DLQGrowing`, Part 2);
  - Inventory's answer not consumed by the Orchestrator.
- **Fix:** the cause. PENDING is never stuck forever: after `ORDER_EXPIRY_AFTER` (15 min) the order is CANCELLED with reason EXPIRED (rule 14).

### An order is stuck PAYMENT_PENDING or PAYMENT_UNKNOWN

- **Look:** `GET /admin/exceptions` (support or ops_admin) lists them. Then the attempts:

<!-- runbook-test -->
```powershell
docker compose exec -T postgres psql -U orders_svc -d orderflow -c "SELECT a.order_id, a.attempt_id, a.status, a.updated_at FROM orders.payment_attempts a WHERE a.status IN ('INITIATING','PENDING','UNKNOWN') ORDER BY a.updated_at LIMIT 20;"
if ($LASTEXITCODE) { throw 'query failed' }
```

- **Causes:**
  - the adapter down (UNKNOWN; `orchestrator_reconciler_checks_total{outcome="error"}` rises);
  - a callback lost or DEAD (PENDING: `payment_adapter_callbacks{status="DEAD"}`);
  - a delayed outcome still running (simulated: 3 s).
- **Fix:**
  - Bring the adapter back. The reconciler checks UNKNOWN attempts after 5 s and PENDING ones after 2 min; `POST /admin/orders/{id}/reconcile` (section 6) checks one now.
  - **Never cancel these by hand and never mark them FAILED.** A timeout is UNKNOWN, not FAILED (rule 11). A cancel is deferred while the payment may succeed (rule 13).

### The outbox age is growing

- **Look:** `orchestrator_outbox_oldest_unpublished_age_seconds`, `inventory_outbox_oldest_unpublished_age_seconds`, and the unpublished rows:

<!-- runbook-test -->
```powershell
docker compose exec -T postgres psql -U orders_svc -d orderflow -c "SELECT count(*) AS unpublished, min(created_at) AS oldest, count(*) FILTER (WHERE quarantined_at IS NOT NULL) AS quarantined FROM orders.outbox WHERE published_at IS NULL;"
docker compose exec -T postgres psql -U inventory_svc -d orderflow -c "SELECT count(*) AS unpublished, min(created_at) AS oldest, count(*) FILTER (WHERE quarantined_at IS NOT NULL) AS quarantined FROM inventory.outbox WHERE published_at IS NULL;"
if ($LASTEXITCODE) { throw 'query failed' }
```

- **Causes:**
  - Kafka down: every send fails after 30 s and nothing is lost;
  - no relay leader;
  - a quarantined row holding its order back;
  - transient errors, retried forever.
- **Fix:** Part 2, "Outbox oldest age over 60 s" and "A relay stopped".

### The DLQ is growing

Part 2, "DLQ growth". Also run `.\scripts\dlq.ps1 list`, which needs the infrastructure ports (section 2).

### An outbox row is quarantined

Part 2, "Outbox row quarantined". `.\scripts\outbox.ps1 list-quarantined` (works in both modes):

<!-- runbook-test -->
```powershell
.\scripts\outbox.ps1 list-quarantined
if ($LASTEXITCODE) { throw 'outbox.ps1 failed' }
```

### Callbacks undelivered or DEAD

- **Look:** the callbacks that are not delivered:

<!-- runbook-test -->
```powershell
docker compose exec -T postgres psql -U payments_svc -d orderflow -c "SELECT status, count(*), max(tries) AS max_tries FROM payments.callbacks GROUP BY status ORDER BY status;"
if ($LASTEXITCODE) { throw 'query failed' }
```

- **Causes:**
  - **DEAD:** the Orchestrator answered 400 or 401, usually a different `PAYMENT_CALLBACK_SECRET` on the two services.
  - **PENDING with many tries:** the Orchestrator was unreachable.
- **Fix:** Part 2, "Callbacks DEAD". Reconciliation settles the orders in any case.

### Many 429s

- **Look:** `gateway_rate_limit_rejections_total`.
- **Causes:** a client over 30 requests (burst) or 5/s per user, or a login burst over 10 per IP (then 1 every 5 s).
- **Fix:** expected behaviour; the `Retry-After` header says when to come back. Raise `RATE_LIMIT_*` only for a known load.

### Many 503s

- **Look:** the gateway's `upstream_error` WARN lines with `code` (`ECONNREFUSED`, timeout).
- **Cause:** the Orchestrator is unreachable or slower than 3 s.
- **Fix:** `docker compose ps`, then the Orchestrator's readiness (section 3: it needs the database). A 503 never changes an order; the client retries with the same `Idempotency-Key` (rule 10).

### Login failing

- **Causes:**
  - **401 `INVALID_CREDENTIALS`** for every user: the seed did not run with this `.env`. The gateway seeds the users at startup from `IDENTITY_SEED_PASSWORD_*`, so restart it (`docker compose restart api-identity`).
  - **429:** the login limit (above).
  - **500:** the private key is unreadable; see the gateway log at startup.
- **Check one login:**

<!-- runbook-test -->
```powershell
$envs = @{}; Get-Content .env | Where-Object { $_ -match '^\s*[A-Z_]+=' } | ForEach-Object { $k, $v = $_ -split '=', 2; $envs[$k.Trim()] = $v.Trim() }
$port = if ($envs.GATEWAY_HOST_PORT) { $envs.GATEWAY_HOST_PORT } else { '3000' }
$body = @{ username = 'olga'; password = $envs.IDENTITY_SEED_PASSWORD_OLGA } | ConvertTo-Json
$token = (Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:$port/auth/login" -ContentType 'application/json' -Body $body).accessToken
if (-not $token) { throw 'login failed' }
'login OK (token not printed)'
```

### A service does not become healthy

- **Look:**
  - `docker compose ps -a` (state, exit code);
  - `docker compose logs --tail 100 <service>`;
  - `docker inspect --format '{{json .State.Health}}' orderflow-<service>-1`.
- **Causes:**
  - **A dependency is not healthy:** compose waits on `depends_on`; Postgres or Kafka first.
  - **A wrong password after `.env` changed on an existing volume:** Postgres runs `db/init.sql` only on an empty volume. Put the old values back, or `docker compose down -v` (deletes all data).
  - **Out of memory:** `docker stats`; the limits are in `docker-compose.yml`, the budget in `docs/operations/memory.md`.
  - **Inventory's Kafka consumer fails with `UnsatisfiedLinkError` (snappy):** `/tmp` must not be `noexec` (ADR-052).
  - **Redis exits with `Permission denied` on `dump.rdb`:** an old volume from a root-run Redis. Run `docker compose up -d --force-recreate --renew-anon-volumes redis`.

## 6. Admin tasks

**Get an ops_admin token** (needed for the calls below):

```powershell
$envs = @{}; Get-Content .env | Where-Object { $_ -match '^\s*[A-Z_]+=' } | ForEach-Object { $k, $v = $_ -split '=', 2; $envs[$k.Trim()] = $v.Trim() }
$token = (Invoke-RestMethod -Method Post -Uri http://127.0.0.1:3000/auth/login -ContentType 'application/json' -Body (@{ username = 'olga'; password = $envs.IDENTITY_SEED_PASSWORD_OLGA } | ConvertTo-Json)).accessToken
$h = @{ Authorization = "Bearer $token" }
```

**Orders that need a human:** `(Invoke-RestMethod http://127.0.0.1:3000/admin/exceptions -Headers $h).items`. The list is newest first and can be long. For one order: `... .items | Where-Object orderId -eq '<id>'`; for one kind: `Where-Object kind -eq 'PAYMENT_UNKNOWN'`.

**Reconcile an order.** Only a `PAYMENT_PENDING` or `PAYMENT_UNKNOWN` order can be reconciled. It asks the adapter `GET /payments/{attemptId}`, which never charges. Any other state answers `409 INVALID_STATE`, which the test below checks on a CONFIRMED order (it changes nothing):

<!-- runbook-test -->
```powershell
$envs = @{}; Get-Content .env | Where-Object { $_ -match '^\s*[A-Z_]+=' } | ForEach-Object { $k, $v = $_ -split '=', 2; $envs[$k.Trim()] = $v.Trim() }
$token = (Invoke-RestMethod -Method Post -Uri http://127.0.0.1:3000/auth/login -ContentType 'application/json' -Body (@{ username = 'olga'; password = $envs.IDENTITY_SEED_PASSWORD_OLGA } | ConvertTo-Json)).accessToken
$id = (docker compose exec -T postgres psql -U orders_svc -d orderflow -Atc "SELECT id FROM orders.orders WHERE status = 'CONFIRMED' ORDER BY updated_at DESC LIMIT 1;").Trim()
if (-not $id) { throw 'no CONFIRMED order to try (run node scripts/smoke.mjs first)' }
try { Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:3000/admin/orders/$id/reconcile" -Headers @{ Authorization = "Bearer $token" }; throw 'expected 409' }
catch { if ($_.Exception.Response.StatusCode.value__ -ne 409) { throw } ; "reconcile on a CONFIRMED order: 409 INVALID_STATE (nothing changed)" }
```

For a real stuck order: `Invoke-RestMethod -Method Post http://127.0.0.1:3000/admin/orders/<id>/reconcile -Headers $h`. The answer gives `status` and `paymentStatus`.

**Find an order across the four services:**

<!-- runbook-test -->
```powershell
$id = (docker compose exec -T postgres psql -U orders_svc -d orderflow -Atc "SELECT id FROM orders.orders ORDER BY created_at DESC LIMIT 1;").Trim()
.\scripts\trace-order.ps1 $id -Compose
if ($LASTEXITCODE) { throw 'trace failed' }
```

In dev mode, leave out `-Compose`: the logs are `.run\logs\*.log`.

**Replay a DLQ record:** `.\scripts\dlq.ps1 list`, `show <partition> <offset> -Topic orders|inventory`, `replay <partition> <offset> -Topic ...`. These need the infrastructure ports. Decide before replaying (Part 2, "DLQ growth", step 3).

**Release a quarantined outbox row:** `.\scripts\outbox.ps1 release <seq> -Service orchestrator|inventory`, after fixing the cause (Part 2).

**Rotate the JWT key pair.**
- **Impact:** every issued token stops working at once. Users log in again; tokens live 900 s anyway.
- **Steps:**
  1. `node scripts/gen-keys.mjs --force` writes a new `keys/private.pem` and `keys/public.pem`.
  2. `docker compose up -d --force-recreate --wait api-identity order-orchestrator` so both read the new keys. The gateway signs with the private key, the Orchestrator verifies with the public one, so restart **both**.
  3. Check a login (section 5, "Login failing").

  There is one key and no `kid`, so there is no overlap window (known limitation D-01).

**Rotate `PAYMENT_SERVICE_TOKEN`** (Orchestrator to adapter).
- **Impact:** between the two restarts, payment calls are rejected with `ADAPTER_REJECTED`, so orders go `PAYMENT_UNKNOWN` and are reconciled once both match. No money is at risk: UNKNOWN is never FAILED.
- **Steps:**
  1. Put a new random value (at least 16 chars) in `.env`.
  2. `docker compose up -d --force-recreate --wait payment-adapter order-orchestrator`.
  3. Reconcile the orders `/admin/exceptions` lists as `ADAPTER_REJECTED`.

**Rotate `PAYMENT_CALLBACK_SECRET`** (adapter signs, Orchestrator verifies).
- **Impact:** a callback signed with the old secret and arriving after the Orchestrator switched is 401 and DEAD. The reconciler settles those orders after 2 min.
- **Steps:**
  1. Put a new value (at least 32 chars) in `.env`.
  2. `docker compose up -d --force-recreate --wait payment-adapter order-orchestrator`.
  3. Watch `payment_adapter_callbacks{status="DEAD"}`.

  There is no dual-secret window (known limitation D-02).

**Reset the data:**
- `docker compose down -v`, then `docker compose up -d --wait`: empty database, new topics. In dev mode: `.\scripts\dev.ps1 reset`.
- The users are re-seeded at startup. Stock comes only from the test profile or admin SQL (the smoke test inserts its SKU).

## 7. Backup and restore

**Back up** each schema with `pg_dump` (custom format, owners kept) inside the Postgres container, then copy the files out. Delete the folder when you no longer need it.

<!-- runbook-test -->
```powershell
$admin = ((Get-Content .env | Where-Object { $_ -match '^POSTGRES_ADMIN_USER=' }) -split '=', 2)[1].Trim()
$dir = Join-Path 'backups' (Get-Date -Format 'yyyyMMdd-HHmmss'); New-Item -ItemType Directory -Force $dir | Out-Null
foreach ($s in 'identity', 'orders', 'inventory', 'payments') {
  docker compose exec -T postgres pg_dump -U $admin -d orderflow -n $s -Fc -f "/tmp/$s.dump"
  if ($LASTEXITCODE) { throw "pg_dump $s failed" }
  docker compose cp "postgres:/tmp/$s.dump" (Join-Path $dir "$s.dump")
  if ($LASTEXITCODE) { throw "copy $s failed" }
}
Get-ChildItem $dir | Select-Object Name, Length
Remove-Item -Recurse -Force $dir   # cleanup for the runbook test; keep it for a real backup
```

`backups/` is git-ignored. Kafka is not backed up: the topics are a 7-day transport. The outboxes and the database are the record.

**Restore** one schema. Stop the service that owns it first, so nothing writes during the restore. Then drop the schema and restore it:

```powershell
docker compose stop order-orchestrator
docker compose cp backups\<stamp>\orders.dump postgres:/tmp/orders.dump
docker compose exec -T postgres psql -U $admin -d orderflow -c "DROP SCHEMA orders CASCADE;"
docker compose exec -T postgres pg_restore -U $admin -d orderflow /tmp/orders.dump
docker compose start order-orchestrator
```

- **Restore all four schemas together.** They reference each other only by id, so a partial restore can leave an order without its reservation or payment.
- **After a restore:**
  - outbox rows that were already published are sent again: consumers drop them by `eventId`;
  - events consumed after the backup are consumed again only if their offsets were not committed;
  - check the invariants (`.\scripts\check-invariants.ps1 -Prefix <SKU prefix>` for a test run's SKUs).

**Drill (Task 33, run once):** `scripts/release/restore-drill.ps1` does backup, wipe of all four schemas, restore, then row counts and invariants before and after. Raw output: `docs/release/raw/restore-drill/`.

## 8. Recovery limits

**Recovers automatically.** Every Week 5 fault and its Task 31 repeat. The time is from the end of the fault until the whole run was idle again: every order final, both outboxes drained, both consumer groups at lag 0. Generated by `scripts/release/recovery-limits.mjs` from the raw files; do not edit by hand.

<!-- recovery-limits:start -->
| Fault | Injected | Week 5 run 1: result, idle after | Task 31 run 31: result, idle after | Invariants | Raw |
|---|---|---|---|---|---|
| F1 | Kafka broker stopped mid-burst, then started | PASS, 30 s | PASS, 29 s | run 1: I1-I8 PASS; run 31: I1-I9 PASS | `docs/faults/raw/F1-run1.json`, `docs/release/raw/faults/F1-run31.json` |
| F2 | Postgres stopped with payments in flight, then started | PASS, 41 s | PASS, 44 s | run 1: I1-I8 PASS; run 31: I1-I9 PASS | `docs/faults/raw/F2-run1.json`, `docs/release/raw/faults/F2-run31.json` |
| F3 | Redis stopped (rate limit and cache) | PASS, 17 s | PASS, 16 s | run 1: I1-I8 PASS; run 31: I1-I9 PASS | `docs/faults/raw/F3-run1.json`, `docs/release/raw/faults/F3-run31.json` |
| F4 | Payment adapter killed with callbacks pending, restarted | PASS, 69 s | PASS, 71 s | run 1: I1-I8 PASS; run 31: I1-I9 PASS | `docs/faults/raw/F4-run1.json`, `docs/release/raw/faults/F4-run31.json` |
| F5 | Every outbox row of the run re-sent (duplicates on the topics) | PASS, 16 s | PASS, 16 s | run 1: I1-I8 PASS; run 31: I1-I9 PASS | `docs/faults/raw/F5-run1.json`, `docs/release/raw/faults/F5-run31.json` |
| F6 | A second Orchestrator (and, in run 31, a second Inventory) on the same database and groups | PASS, 25 s | PASS, 25 s | run 1: I1-I8 PASS; run 31: I1-I9 PASS | `docs/faults/raw/F6-run1.json`, `docs/release/raw/faults/F6-run31.json` |
| F7 | A poison record on each topic (to the DLQ) | PASS, 16 s | PASS, 16 s | run 1: I1-I8 PASS; run 31: I1-I9 PASS | `docs/faults/raw/F7-run1.json`, `docs/release/raw/faults/F7-run31.json` |
<!-- recovery-limits:end -->

**Also automatic, with the bound set by configuration:**
- PENDING with no inventory answer: CANCELLED/EXPIRED after `ORDER_EXPIRY_AFTER` (15 min).
- UNKNOWN payment: reconciled from 5 s, PENDING from 2 min; the back-off is capped at 5 min and the checks at 30 per hour per attempt.
- Callbacks: retried forever with back-off up to 60 s.
- A consumer's transient failure: retried forever, never skipped (rule 4).
- A relay's transient send error: retried forever (ADR-050).

**Needs a human:**
- a quarantined outbox row (release after fixing the cause);
- a DLQ record (decide, then replay);
- a DEAD callback's root cause (a secret mismatch);
- `ADAPTER_REJECTED` (a token mismatch);
- a payment contradiction listed in `/admin/exceptions` (refunds are out of scope);
- `CANCEL_AFTER_CHARGE` (a cancel requested while a charge succeeded);
- a database restore.

**NOT guaranteed:**

| Limit | What it means |
|---|---|
| **Kafka retention, 7 days** | A consumer down for more than 7 days loses unconsumed events. The outbox still holds published rows for 7 days (`OUTBOX_RETENTION`), so they can be re-sent with admin SQL within that window. |
| **Inbox retention, 14 days** | A replay older than the inbox is deduplicated by the status guards, not the inbox (ADR-048). |
| **One Kafka broker, replication factor 1** | Losing the `kafka-data` volume loses in-flight events not yet consumed. The outboxes re-send only unpublished rows. |
| **One Postgres, no replica** | Losing `pg-data` without a backup loses everything (section 7). |
| **No TLS** between services, to Postgres, Redis or Kafka | Integrity and authentication come from the JWT, the HMAC and the service token; confidentiality on the network does not. |
| **One JWT key, no `kid`** | Rotation logs everyone out; there is no overlap window. |
| **Redis has no persistence** | A restart forgets the rate-limit buckets and the 2 s cache. Nothing depends on them (rule 15). |
| **Simulated payments** | There is no real provider. Settlement, refunds and chargebacks do not exist. |

---

# Part 2: alerts

For each alert in [ops/alerts.yml](../ops/alerts.yml): the metric behind it, what it means, and what the operator does. Metrics are scraped from each service's **internal** listener (section 1). Following one order: `.\scripts\trace-order.ps1 <orderId or correlationId>`, with `-Compose` for the stack.

## Outbox oldest age over 60 s

- **Alert:** `OutboxOldestUnpublishedOver60s`.
- **Metrics:** `orchestrator_outbox_oldest_unpublished_age_seconds`, `inventory_outbox_oldest_unpublished_age_seconds`, plus `*_outbox_unpublished` for the backlog size.
- **Meaning:** state changes are committed but the events announcing them are not on Kafka. Orders stop moving (Inventory never hears of new orders, or the Orchestrator never hears of reservations). Nothing is lost: the rows stay in the outbox.
- **Do:**
  1. Is Kafka up? `docker compose ps -a kafka` (a stopped broker shows `exited`), or in dev mode `.\scripts\dev.ps1 verify`.
  2. Does the relay have a leader (`*_relay_leader`, next section)?
  3. Is `*_relay_publish_errors_total` rising? Then the relay logs say why (`publish failed, will retry the same row` with `seq`, `eventId` and `orderId`).
  4. A single row failing again and again blocks every row behind it (ordering). See "A relay stopped".

## A relay stopped

- **Alerts:** `RelayNotRunning`, `RelayPublishErrors`.
- **Metrics:** `orchestrator_relay_leader` and `inventory_relay_leader` (1 on the instance holding the advisory lock; the sum over instances must be 1); `*_relay_publish_errors_total`.
- **Meaning:** no instance is publishing (no leader: the database session holding the lock is gone and no instance could take it), or the leader cannot publish (Kafka down, or a poison row).
- **Do:**
  1. With no leader, check that the service runs and reaches Postgres; a restart re-takes the lock.
  2. During a Kafka outage each send fails after 30 s (Orchestrator, ADR-044) or `INVENTORY_RELAY_SEND_TIMEOUT_MS` (Inventory), so the error counter rises once per failed send; the row stays unpublished and is sent again. With errors and Kafka up, find the failing `seq` in the log. A row whose send keeps failing with a **permanent** error (record too large, invalid record or topic, authorization) while the broker answers is quarantined after 10 counted failures (next section). Retriable errors (leader election, not enough replicas, request timeout), timeouts and network errors are never counted: the row is retried until they stop (ADR-050).
  3. Never mark a row published by hand: that loses the event.

## Outbox row quarantined

- **Alert:** `OutboxRowQuarantined`.
- **Metrics:** `orchestrator_relay_quarantined_total`, `inventory_relay_quarantined_total`; the gauges `orchestrator_outbox_quarantined`, `inventory_outbox_quarantined` (rows set aside, not released). `*_outbox_oldest_unpublished_age_seconds` keeps growing too.
- **Meaning:**
  - One row's send failed `RELAY_QUARANTINE_AFTER` / `INVENTORY_RELAY_POISON_THRESHOLD` times (default 10) with a **permanent** Kafka error while the broker was reachable, so it is the row, not Kafka. Counted errors only (ADR-050): record too large, invalid record, invalid topic, topic or cluster authorization failed, policy violation, unsupported message format, invalid acks. Go: `relay.IsPermanent`; Inventory: `SendFailureClassifier`.
  - The relay set it aside (ADR-046) and keeps publishing other orders. **That order's later events are held back** until the row is released, so the order waits.
  - An outage never quarantines anything: failures are only counted while a broker answers.
  - A transient error never quarantines anything either, even with the broker answering: leader election, not enough in-sync replicas, request timeout, the 30 s no-ack deadline, network errors, producer-session errors, `UNKNOWN_SERVER_ERROR` and any unrecognised error are logged (`not counted toward quarantine`) and the row is retried forever. If the outbox age grows with no quarantine, look for those WARN lines.
  - **Authorization caveat:** a missing ACL on the topic is permanent for every row, so rows are quarantined one per 10 tries until it is fixed; fix the ACL, then release them in `seq` order.
- **Do:**
  1. `.\scripts\outbox.ps1 list-quarantined` shows `seq`, `eventId`, `orderId`, the failure count and how many rows are held behind it.
  2. Read the relay's ERROR line (`outbox row QUARANTINED`, same `seq`) for the cause, and fix it.
  3. `.\scripts\outbox.ps1 release <seq> -Service orchestrator|inventory`. The row is sent next for its order, then the held rows, in order. If it fails again it is quarantined again after the threshold.
  4. Never delete a quarantined row or mark it published by hand: the order would never get that event.

## DLQ growth

- **Alert:** `DLQGrowing`.
- **Metrics:** `orchestrator_dlq_forwards_total` (from `orderflow.inventory.v1`), `inventory_dlq_forwards_total` (from `orderflow.orders.v1`); `*_kafka_records_total{outcome="dlq"}`.
- **Meaning:** a record could never be processed. It was copied unchanged to `<topic>.dlq` with `x-dlq-*` headers, and its offset was committed, so the partition keeps moving. Two cases:
  - envelope problems: not JSON, invalid envelope or data, key mismatch; `x-dlq-attempts` is 1;
  - `HANDLER_FAILED`: a permanent handler failure after the bounded retries (`x-dlq-attempts` 5, ADR-045).

  A dead-lettered record wrote nothing, not even its inbox row.
- **Do:**
  1. `.\scripts\dlq.ps1 list` shows counts per partition and the latest records with their headers. `.\scripts\dlq.ps1 show <partition> <offset> -Topic orders|inventory` shows one record's bytes.
     - `-Topic orders` is `orderflow.orders.v1.dlq`, dead-lettered by Inventory.
     - `-Topic inventory` is `orderflow.inventory.v1.dlq`, dead-lettered by the Orchestrator.
  2. Read `x-dlq-reason` and `x-dlq-error`, plus the consumer's ERROR line with the same `partition` / `offset`. Fix the cause first: a producer bug, a handler bug, bad data.
  3. **Decide** what the DLQ'd event left behind. These need a human decision before (or instead of) a replay:
     - a DLQ'd **OrderCancelled** leaves the reservation RESERVED forever (stock leak) while the order is CANCELLED. Invariant **I9** lists these orders;
     - a DLQ'd **OrderConfirmed** leaves the reservation RESERVED instead of COMMITTED (also listed by I9);
     - a DLQ'd **OrderCreated** leaves the order PENDING until expiry cancels it (15 min). After that a replay is answered "already answered" or "nothing to release"; replay **before** the expiry if the order should proceed;
       > Correction (2026-12-24, D-82): until this fix the line above was wrong. If the order was cancelled (by the customer, ops or expiry) before the replay, Inventory had no row for it, so the replayed OrderCreated **reserved stock for a CANCELLED order and nothing released it**. Since the fix, the cancel leaves a REJECTED tombstone and the replay is "already answered". The fix is not retroactive: **do not replay** the OrderCreated of an order whose cancel was handled by an Inventory without the fix. Check the order's status before any OrderCreated replay.
     - a DLQ'd **InventoryReserved / InventoryRejected** leaves the order PENDING. Expiry cancels it and the release follows. A replay after the expiry is ignored as stale.
  4. `.\scripts\dlq.ps1 replay <partition> <offset> -Topic orders|inventory` produces the **original bytes** to the source topic and partition (`x-original-topic`, `x-original-partition`) with an `x-replayed-from` header.
     - The consumers' inbox and the status guards make a replay of an already applied event a no-op, so a replay is safe even twice (ADR-047, ADR-048).
       > Correction (2026-12-25): this is true only for events **already applied**. A dead-lettered event was not applied, so its first replay takes effect now, on the order as it is now. Check the order's status first. Do not replay an OrderCreated whose order is CANCELLED if the cancel was handled by an Inventory without the D-82 fix: it reserves stock that nothing releases (step 3).
     - A record dead-lettered for an **envelope problem** is refused: the same bytes fail the same way. Use `-Force` only after fixing the consumer that rejected it.
  5. After the replay, check the order (`GET /orders/{id}`, `.\scripts\trace-order.ps1 <orderId>`) and that I9 no longer lists it.

## Consumer retries growing

- **Alert:** `ConsumerRetriesGrowing`.
- **Metrics:** `orchestrator_kafka_records_total{outcome="retry"}`, `inventory_kafka_records_total{outcome="retry"}`.
- **Meaning:** a consumer keeps retrying the same record because of a transient failure (the database is down or failing). It never skips it and never commits its offset (rules 3 and 4), so that partition is stalled.
- **Do:**
  1. Check Postgres (`*_metrics_db_up`, `*_db_pool_connections`, `hikaricp_connections`) and the consumer's WARN lines `transient failure, will retry (offset NOT committed)`.
  2. When the cause clears, the record is applied once; the inbox drops any repeat.

## Callbacks DEAD

- **Alerts:** `CallbacksDead`, `CallbacksUndelivered`.
- **Metrics:** `payment_adapter_callbacks{status="DEAD"}` (gauge); `payment_adapter_callbacks_undelivered_total` (counted once per callback that reached `PAYMENT_CALLBACK_ALERT_AFTER_TRIES`, default 10); `payment_adapter_callbacks{status="PENDING"}`.
- **Meaning:**
  - **DEAD:** the Orchestrator answered 400 or 401, so it will never accept that callback. This is usually a callback secret mismatch between the two services; else a bug.
  - **Undelivered:** the Orchestrator was unreachable or answered 5xx for many tries. The adapter keeps retrying.
  - In both cases the payment outcome is still safe: the Orchestrator's reconciler GETs PENDING attempts after `PAYMENT_PENDING_CHECK_AFTER` (2 min) and applies the result.
- **Do:**
  1. Compare `PAYMENT_CALLBACK_SECRET` on both sides.
  2. Check the Orchestrator's `orchestrator_callbacks_received_total{result="rejected_signature"|"rejected_timestamp"}` and its clock (5-minute window).
  3. DEAD rows are never resent automatically. Once the cause is fixed, reconciliation settles the orders.

## Attempts stuck UNKNOWN

- **Alert:** `PaymentAttemptsStuckUnknown`.
- **Metrics:** `orchestrator_payment_attempts_stuck_unknown` (UNKNOWN for longer than `METRICS_STUCK_UNKNOWN_AFTER`), `orchestrator_payment_attempts_unknown_oldest_age_seconds`, `orchestrator_payment_attempts_open{status="UNKNOWN"}`, `orchestrator_reconciler_checks_total{outcome}`.
- **Meaning:** the outcome of a payment is not known: a timeout, a 5xx or the adapter down. Money may have moved. These orders never expire (rule 14) and are listed as `PAYMENT_UNKNOWN` in `/admin/exceptions`.
- **Do:**
  1. Is the adapter up? `orchestrator_reconciler_checks_total{outcome="error"}` rising means its GETs fail.
  2. After it recovers, `POST /admin/orders/{id}/reconcile` (ops_admin) checks one order now.
  3. Never cancel such an order by hand (rule 13).

## Reconcile budget exhausted

- **Alert:** `ReconcileBudgetExhausted`.
- **Metric:** `orchestrator_reconcile_budget_exhausted_total`.
- **Meaning:** an attempt used its `PAYMENT_RECONCILE_MAX_PER_HOUR` checks (30) and is deferred to the end of its hour window. It is not given up. This usually happens during a long adapter outage.
- **Do:** after the cause is fixed, reconcile the listed orders by hand (`POST /admin/orders/{id}/reconcile`); the admin call is not limited by the budget.

## ADAPTER_REJECTED exceptions

- **Alert:** `AdapterRejected`.
- **Metric:** `orchestrator_adapter_rejected_total`. Also `/admin/exceptions` kind `ADAPTER_REJECTED`.
- **Meaning:** the payment adapter answered 4xx. That is never a decline; it is a bug or a misconfiguration, most often a wrong `PAYMENT_SERVICE_TOKEN`. While it lasts **every** new payment goes UNKNOWN, and reconciliation is rejected too.
- **Do:**
  1. Compare `PAYMENT_SERVICE_TOKEN` on the Orchestrator and the adapter.
  2. The adapter logs `service_auth_failed` (never the token).
  3. Fix it, restart, then reconcile the listed orders.

## Rate limiting failing open

- **Alert:** `GatewayRedisFailOpen`.
- **Metric:** `gateway_rate_limit_fail_open_total`.
- **Meaning:** Redis is unavailable, and the gateway allows requests without a rate-limit decision (rule 15: fail open). Login brute-force protection is off while this lasts.
- **Do:** restore Redis: `docker compose ps -a redis`, then `docker compose up -d --wait redis` (in dev mode check with `.\scripts\dev.ps1 verify`). Nothing else depends on it.

## Gateway 5xx

- **Alert:** `Gateway5xx`.
- **Metrics:** `gateway_http_requests_total{status_class="5xx"}` by `route`; the Orchestrator's `orchestrator_http_requests_total` by `route`.
- **Meaning:**
  - 503 means the Orchestrator was unreachable or timed out (3 s);
  - 500 means a bug.
- **Do:** look up the correlationId in the gateway's ERROR lines, then `.\scripts\trace-order.ps1 <correlationId>`.

## Retention (no alert)

- **Kafka:** every topic keeps records for 7 days (`retention.ms`, set and checked by `.\scripts\create-topics.ps1`, `TOPIC_RETENTION_DAYS`).
- **Databases:** a retention job in each service, hourly, in small batches (ADR-048):
  - deletes **published** outbox rows older than 7 days;
  - deletes inbox rows (`processed_events`, `callback_inbox`) older than 14 days. That is at least twice the topic retention; the services refuse to start otherwise.
  - An unpublished or quarantined outbox row is **never** deleted.
- **A replay after a prune is still harmless:**
  - Inventory: `UNIQUE(order_id)` and the status-guarded release and commit (`ReplayAfterPruneTest`).
  - Orchestrator: an inventory result whose inbox row is gone acts like a new stale result, which the guarded transition ignores (`TestDuplicateStaleAndOutOfOrderResultsChangeNothing`).
    > Correction (2026-12-24, D-83): true for InventoryReserved and InventoryRejected, not for **InventoryReleased**. On a CANCELLED order it is always applied as a history entry, so a replay after the prune adds a duplicate CANCELLED -> CANCELLED history row. State and stock do not change.
- Watch `retention pruned` (INFO) and `retention run failed` (WARN) in the logs.

## Checking the rules

```powershell
docker run --rm --entrypoint promtool -v ${PWD}\ops\alerts.yml:/r.yml prom/prometheus:v3.5.0 check rules /r.yml
```

An optional Prometheus for local use is in `docker-compose.observability.yml` (profile `observability`, not started by default; it needs about 6 GB free on this machine).
