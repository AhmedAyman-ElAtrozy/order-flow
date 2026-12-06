# Security checklist (OWASP API Security Top 10, 2023)

What the system does against each risk, **which test proves it**, and what is not covered. Test names in backticks are:

- **attack names** (`A1`, `B2d`, `G5`, ...) from `scripts/security/attacks.mjs` and the G scans. A trailing `d` means the same attack sent **directly to the Orchestrator port** instead of through the gateway. Their last results are in [security/results.md](security/results.md), generated from `docs/security/raw/`.
- **Go tests** (`TestXxx`) under `services/order-orchestrator`.
- **node tests** (`node: <title>`) under `services/*/test`.

`node scripts/security/check-checklist.mjs` fails if a row marked **tested** cites no test, or if a cited name does not exist or did not pass in the last run. Run everything with `.\scripts\dev.ps1 security` (add `-E2eLogs` for the end-to-end log scan).

Status values: **tested** (an automated test fails if the protection is removed), **accepted risk** (known gap, reason given), **not applicable**.

## API Top 10

| Item | What the system does | Tests | Status |
|---|---|---|---|
| API1 Broken Object Level Authorization | Every order query is scoped to the token's `sub` in SQL (`customer_id = $2`), so another customer's order is `404`, never `403`, and never data. The scoping is in the Orchestrator, so it holds for direct calls that skip the gateway too. Path ids are canonical UUIDs only; other casings, braces, `urn:uuid:`, padding and encoded tricks are `404`. Idempotency keys are unique per customer. | `A1` `A2` `A3` `A4` `A1d` `A2d` `A3d` `A4d` `A5` `A6` `F2` `TestAnotherCustomersOrderIs404` `TestCancelIsOwnerScopedAndRoleChecked` | tested |
| API2 Broken Authentication | RS256 only, signature checked before claims, `iss`/`aud`/`exp`/`sub`/`role` checked, 30 s leeway; verified by the gateway **and again** by the Orchestrator (rule 16). Tokens only in `Authorization: Bearer`. One 401 body for every failure. Login: argon2id with a dummy hash for unknown users, per-IP rate limit that ignores client-IP headers. | `B2a` `B2b` `B2c` `B2d` `B2e` `B2f` `B2g` `B2h` `B2i` `B2j` `B2k` `B2ad` `B2bd` `B2cd` `B2dd` `B2ed` `B2fd` `B2gd` `B2hd` `B2id` `B2jd` `B2kd` `B3a` `B3b` `B3c` `B3d` `B3e` `B3ad` `B3bd` `B3cd` `B3dd` `B3ed` `F3` `F3d` `E2` `E3` `E5` `TestVerifyRejects` `TestEvery401BodyIsIdentical` | tested |
| API3 Broken Object Property Level Authorization | Request DTOs are whitelisted (`forbidNonWhitelisted`; Go `DisallowUnknownFields`): `customerId`, `status`, `totalMinor`, `role` in a body are `400`. `customerId` comes from the token and `totalMinor` is computed. Responses are built field by field (no entity dumps). | `C1` `C1d` `TestCreateOrderRules` | tested |
| API4 Unrestricted Resource Consumption | Bodies are capped at 64 KiB (gateway, Orchestrator, adapter, callback route). Per-user token bucket (burst 30, 5/s) and per-IP login bucket (burst 10, 1 per 5 s), both in Redis and fail open (rule 15). Tokens over 8 KiB are refused before parsing. A 400-request burst of invalid tokens leaves both services up. | `C3` `C3d` `E1` `E2` `E4` `E4d` `TestBodyOver64KiBIs400` | tested |
| API5 Broken Function Level Authorization | Roles come from the token only. Reconcile is `ops_admin` only; exceptions are `support` and `ops_admin`; only customers create orders; `support` cannot cancel. Checked in the Orchestrator as well as the gateway. A role claim edited in the payload breaks the signature. | `B1a` `B1b` `B1c` `B1d` `B1e` `B1f` `B1g` `B1h` `B1ad` `B1bd` `B1cd` `B1dd` `B1ed` `B1fd` `B1gd` `B1hd` `B1x` `B2a` `TestAdminReconcileFollowsTheContract` `TestAdminExceptionsFollowsTheContract` | tested |
| API6 Unrestricted Access to Sensitive Business Flows | Order creation is rate limited per user and idempotent per customer key; payment outcomes only come from HMAC-signed callbacks or a GET to the provider (never from a client). There is no bot or fraud detection. | `E1` `A5` `D1a` `D1b` `D1c` `D1d` `D1e` `D1g` | tested (partial: no anti-automation beyond the rate limit, accepted for a simulation) |
| API7 Server Side Request Forgery | The adapter is the only service that makes an outbound call to a URL it is given (`callbackUrl`). It now accepts only allowlisted origins (`PAYMENT_CALLBACK_ALLOWED_ORIGINS`), no `user:password`; anything else is `400` and nothing is created. **Finding of this task**, fixed. The Orchestrator's adapter URL is config, not input. | `D4` `node: another host` `node: cloud metadata address` `node: allowed host with user:password` | tested |
| API8 Security Misconfiguration | Error bodies are exactly `{error, message, correlationId}`; no stack traces, framework names, SQL or paths; no `X-Powered-By`. Non-canonical paths are `404`, not redirects (**finding of this task**, fixed). The adapter's test API is absent unless enabled. Client CR/LF in headers never reaches a log line; the client's correlation id is ignored. | `F1` `F4` `A4d` `D3` `C4` `C4d` `C5a` `C5b` `C5c` `C5d` `C5e` `C5f` `C5bd` `C5cd` `C5dd` `C5ed` `C5fd` `C5g` `G2` `G2e` `TestNonCanonicalPathsAre404NotRedirects` `TestInternalErrorsNeverLeak` | tested |
| API9 Improper Inventory Management | One published port (the gateway, rule 17); every other surface is internal and listed in contracts/http.md. The internal callback route is `404` through the gateway. Dependencies: npm audit (gateway, adapter), govulncheck (Orchestrator; the Go toolchain was bumped to go1.26.11 to clear 17 reachable standard-library advisories, **finding of this task**). Maven: dependency tree listed only, no vulnerability scanner run. | `D1h` `G3` `G4` `G5` `G6` | tested (partial: no Maven vulnerability scan) |
| API10 Unsafe Consumption of APIs | Callbacks: raw bytes, timestamp window both ways, constant-time HMAC, then parse, then inbox dedupe (rule 12). Adapter answers are validated and a mismatching payment is never applied. Service token on every adapter route, GET included. | `D1a` `D1b` `D1c` `D1d` `D1e` `D1f` `D1g` `D2a` `D2b` `D2c` `D2d` `TestUnverifiedCallbacksAre401AndChangeNothing` `TestSignatureIsCheckedBeforeParsing` `TestSameProviderEventTwentyTimesTransitionsOnce` | tested |

## Injection and secrets (outside the Top 10 headings)

| Item | What the system does | Tests | Status |
|---|---|---|---|
| SQL injection | Every query is parameterised (pgx `$n`, node-postgres `$n`, Spring `JdbcClient` named params). SKUs and ids are pattern-validated before SQL. | `C2` `C2d` | tested |
| Secrets in git | `.env` and `keys/` are git-ignored; only synthetic dev values in `.env.example`. The scan covers the tree and every added line of history, and its self-test plants a key, a JWT and a secret to prove it can see them. | `G1` | tested |
| Secrets in logs | Tokens, passwords, the callback secret, the service token and signatures are never logged; the scan reads every log of the security run and of an end-to-end run. | `G2` `G2e` `TestLogsNeverContainTheSignatureOrARejectedBody` | tested |

## Not covered (honest list)

| Gap | Why it is accepted for now |
|---|---|
| No Kafka authentication or ACLs (PLAINTEXT listener) | Dev single broker on the compose network; anyone on that network could produce events. Week 6+ would add SASL/SCRAM and ACLs per service. |
| No TLS between services (gateway to Orchestrator, Orchestrator to adapter, callbacks, Postgres, Redis) | Everything runs on one host / one compose network. The HMAC and the service token protect integrity and authentication, not confidentiality. |
| One RS256 key, no rotation, no `kid` | A key change logs everyone out. Rotation needs a `kid` header and two accepted keys. |
| Static shared secrets (service token, callback secret) without rotation | Rotation would need both sides to accept two values for a while (week-4 risk list). |
| The dev compose publishes Kafka, Postgres and Redis on `127.0.0.1` | `docker-compose.dev.yml` only, for host-run services and the test tools. The base `docker-compose.yml` publishes nothing but the gateway (rule 17). |
| Users live in the dev database with synthetic passwords from `.env` | No real identities; no password reset, lockout or MFA. The login rate limit is per IP only. |
| No Maven vulnerability scan | OWASP dependency-check needs the full NVD download (not doable in minutes here). The Inventory dependency tree is listed (`G6`) so a later scan has a baseline. |
| Rate limiting fails open when Redis is down | Deliberate (rule 15): availability over limiting. A Redis outage removes brute-force protection on login while it lasts. |
| No request signing between gateway and Orchestrator beyond the JWT | The Orchestrator re-verifies the JWT (rule 16), so a direct call still needs a valid user token (`A1d`..`B3ed`). |
| Login timing (`E5`) is one run from one client on the same machine | It shows the dummy-hash design holds here; it is not a statistical proof against a remote attacker. |
