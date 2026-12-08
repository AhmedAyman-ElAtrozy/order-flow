# OrderFlow v1.0.0

**What it is:** an order-processing backend whose stock and money stay correct through crashes, broker and database outages, and lost or forged payment answers.

**The client is fictional and payments are simulated:** there are no real customers, no real money and no real payment provider ([ADR 0015](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/adr/0015-simulated-payments-and-fictional-client.md)).

## Features by service

**api-identity (gateway, TypeScript/NestJS):**
- the only published port (127.0.0.1);
- login with argon2id and RS256 JWTs;
- strict DTO validation;
- per-user and per-IP rate limits in Redis (fail open);
- forwarding with one deadline; one 401 body for every authentication failure.

**order-orchestrator (Go)**, the only owner of order state:
- idempotent intake: same key, same order; different payload, 409;
- a pure, table-tested state machine;
- a transactional outbox with a single-leader relay; the relay quarantines only permanent send errors (ADR-050);
- an inbox-first Kafka consumer with offsets committed after the database commit;
- the inventory saga; order expiry;
- payment initiation, with INITIATING committed before the call;
- reconciliation: a timeout is UNKNOWN, never FAILED;
- HMAC-verified callbacks; deferred cancel;
- the `/admin/exceptions` list and the reconcile call;
- an event-driven payment wake-up (ADR-049).

**inventory (Java 21/Spring Boot):**
- reservation with one conditional `UPDATE` (no oversell), answered once per order;
- commit and release exactly once;
- an inbox, manual offsets, and failure classification (transient retries forever, permanent goes to the DLQ);
- its own outbox relay with quarantine;
- retention jobs.

**payment-adapter (Node.js), the simulated provider:**
- deterministic scenarios chosen by the price (success, failure, delays, timeouts with or without a charge, error then success);
- payments idempotent by `attemptId`, and a charges ledger;
- signed callbacks retried with back-off;
- an allowlist for callback URLs (no SSRF).

**Operations:**
- metrics on internal listeners for all four services, with 13 alert rules (`ops/alerts.yml`), each with a runbook section;
- DLQ review and replay (`scripts/dlq.ps1`), quarantine release (`scripts/outbox.ps1`), order tracing (`scripts/trace-order.ps1`);
- backup and restore (runbook section 7).

**Packaging:**
- multi-stage, non-root images with pinned digests;
- a hardened compose stack: healthchecks, memory limits, `no-new-privileges`, `cap_drop: ALL`, read-only root filesystems;
- dev secrets generated per installation;
- CI with 6 jobs: lint and unit, contracts, docs, integration, security, stack smoke;
- Dependabot with a cooldown.

## How it was verified

| Evidence | Where |
|---|---|
| Full regression: Go (with `-shuffle` and `-race`), gateway, adapter, Inventory, contracts, platform, security, e2e E1-E11, faults F1-F7, scenario S1, invariant self-tests | [regression-report.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/release/regression-report.md) |
| Defect register, 76 items, no open Critical or Major | [defects.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/release/defects.md) |
| Security checklist (OWASP API Top 10) and the attack results | [../security-checklist.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/security-checklist.md), [raw/security/results.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/release/raw/security/results.md) |
| Fault injection and recovery times | [../runbook.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/runbook.md#8-recovery-limits), [raw/faults/](https://github.com/AhmedAyman-ElAtrozy/order-flow/tree/v1.0.0/docs/release/raw/faults/) |
| Performance: latency on one laptop, before and after the measured fix | [../perf/baseline-2026-12-07.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/perf/baseline-2026-12-07.md), [../perf/after-2026-12-07.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/perf/after-2026-12-07.md) |
| Clean checkout: a fresh clone runs the full demo using only README commands | [clean-checkout.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/release/clean-checkout.md) |
| The interview demo: 8 scenes, 27 self-checks | [../demo.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/demo.md) |
| Release scorecard | [scorecard.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/release/scorecard.md) |

## Run and upgrade notes

- **Run it:**
  - The README's "Run it (Docker)" section: `node scripts/init-env.mjs`, then `docker compose up -d --wait`.
  - Allow about 4 GB of free memory for the first build.
  - Only `127.0.0.1:3000` is published.
- **Coming from a pre-1.0 checkout:**
  - `.env.example` now lists names only. Run `node scripts/init-env.mjs`: it keeps your existing values and adds the missing ones.
  - `docker compose up` now starts the four services as containers too. `.\scripts\dev.ps1 up` still starts only Postgres, Kafka and Redis for host-run development.
  - Do not run both modes at once: they share the project name, the volumes and port 3000.
  - Redis no longer has a volume. An old root-owned volume can stop it starting: `docker compose up -d --force-recreate --renew-anon-volumes redis`.
- **Operating it:** [docs/runbook.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/runbook.md).

## Limitations

See [LIMITATIONS.md](https://github.com/AhmedAyman-ElAtrozy/order-flow/blob/v1.0.0/docs/release/LIMITATIONS.md):
- simulated client and payments;
- a single broker and a single database;
- no TLS inside;
- one JWT key;
- dev-grade secrets handling;
- dead callbacks rely on the reconciler;
- performance is latency on one laptop;
- no Maven vulnerability scan;
- restart and replay scenarios S2, S3, S3b, S4, S5, S6, S7 and S8 were not run for this release (memory floor, final regression and Gate #4). The scorecard is therefore 6 Met and 4 Partially met.
