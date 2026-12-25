# OrderFlow v1.0.1: known limitations

**An honest list.** Each item says what it means and where the evidence or the decision is. The defect register ([defects.md](defects.md)) has the full triage: 84 items, **no open Critical or Major** (D-80, found and fixed after v1.0.1, is a test-harness defect; D-82, Major, was found and fixed after v1.0.1 and is present in v1.0.0 and v1.0.1; D-83 and D-84, both Minor, are open).

**Since v1.0.0** ([RELEASE_NOTES_v1.0.1.md](RELEASE_NOTES_v1.0.1.md)):
- three defects were found and fixed: D-77 (CI failed on Maven Central downloads), D-78 (`PermanentFailureTest` flaky on a consumer-group rebalance) and D-79 (local `dev.ps1` commands ran without their passwords, Major);
- runtime dependencies were updated: the distroless base image, express in the gateway and the adapter, Spring Boot 4.2.0, franz-go, undici, ioredis, NestJS 11.2.12.

## By design (what this project is)

- **The client is fictional and payments are simulated.**
  - The users are synthetic seed accounts, and unit prices come from the client.
  - The payment adapter decides each outcome by a deterministic scenario. No real money moves and no real provider is called.
  - There is no settlement, refund or chargeback: a payment contradiction is only flagged for a human ([ADR 0015](../adr/0015-simulated-payments-and-fictional-client.md)).
- **Performance numbers come from one laptop; they are not a production capacity.**
  - The four services, Postgres, Kafka, Redis and the load generator shared one 16 GB laptop.
  - Task 38 tested the load up to the knee ([docs/perf/capacity-2026-12-19.md](../perf/capacity-2026-12-19.md)). At 50 req/s the run was clean. At 100 req/s it was slow: end-to-end p95 about 9.4 s. Nothing was run between the two, and each level ran once. The earlier 2026-12-07 runs (5 to 25 orders/s) stayed below saturation ([docs/perf/after-2026-12-07.md](../perf/after-2026-12-07.md)).

## Infrastructure

- **One Kafka broker, replication factor 1.** Losing the `kafka-data` volume loses events not yet consumed. Topics keep records for 7 days, so a consumer down longer than that loses unconsumed events ([runbook, recovery limits](../runbook.md#8-recovery-limits)).
- **One Postgres, no replica.** Recovery is from `pg_dump` backups. The restore drill passed once: all four schemas wiped and restored, 23 tables identical, invariants before and after ([raw/restore-drill/drill.log](raw/restore-drill/drill.log)).
- **No TLS between services,** nor to Postgres, Redis or Kafka, and **no Kafka authentication or ACLs.** Integrity and authentication come from the JWT, the HMAC on callbacks and the service token, not from the network (D-03, D-04).
- **Redis has no persistence,** by choice (rule 15): a restart forgets the rate-limit buckets and the 2 s cache.

## Security and secrets

- **One RS256 key pair, no `kid`, no rotation window:** rotating it logs everyone out (D-01; runbook section 6 has the steps).
- **Static shared payment secrets** (`PAYMENT_SERVICE_TOKEN`, `PAYMENT_CALLBACK_SECRET`) with no dual-value window. During a rotation, payments go UNKNOWN or callbacks go DEAD, and reconciliation settles them (D-02).
- **Dev-grade secret handling:**
  - secrets are random per installation (`node scripts/init-env.mjs`) and git-ignored, but they live in a plain `.env` file;
  - the dev key PEMs are mode 0644 on Linux and macOS so non-root containers can read them (ADR-051);
  - a real deployment needs a secret store.
- **The Maven vulnerability scan was not run:**
  - OWASP dependency-check needs the full NVD download;
  - the Inventory dependency tree is listed (`G6`, [raw/security/maven-dependency-tree-inventory.txt](raw/security/maven-dependency-tree-inventory.txt)), and Dependabot watches Maven weekly;
  - npm audit (0 high or critical) and govulncheck (0 reachable findings) **did** run, and run in CI (D-05).
- **No password reset, lockout or MFA,** and the login rate limit is per socket IP (D-07, D-08).

## Operations

- **Dead callbacks need the reconciler:** a callback the Orchestrator rejects (400 or 401) is never resent. The reconciler's PENDING check settles the order after 2 minutes (D-31).
- **A DLQ'd event needs a human:** review, decide, then replay with `scripts/dlq.ps1`. `dlq.ps1` and invariant I9's DLQ check need the Kafka port on the host (the dev overlay); in the Docker stack I9 reports "DLQ not readable" (D-44).
  - **In v1.0.0 and v1.0.1, never replay the OrderCreated of a cancelled order:** it reserves stock that nothing releases (D-82, fixed after v1.0.1; [runbook](../runbook.md#dlq-growth), step 3).
- **Admin tooling is PowerShell** (`scripts/*.ps1`): the demo, the runbook test, the regression and the e2e target Windows. The stack, the smoke test and CI are cross-platform.

## Evidence gaps

- **Restart/replay scenarios: all nine RAN and PASSED after v1.0.1, S8 on a rerun** (Task 37, 2026-12-14, on the v1.0.1 code, commit d9c3b44 built with Go 1.26.11; [regression-report.md](regression-report.md)):
  - S1, S2, S3, S3b, S4, S5, S6 and S7 passed, one at a time through `scripts/regression.ps1`, none refused for memory; I1-I9 and the invariants self-test passed after each ([raw/task37/scenarios-driver.log](raw/task37/scenarios-driver.log)).
  - **S8 (Postgres stopped and started mid-burst) FAILED its recovery check** in the runner, with I1-I9 still passing: `invRetry=0 orchRetry=0 invDupSkip=0 orchDupSkip=0`. The cause is the harness: the runner's `chcp 65001` makes Windows PowerShell 5.1 put a BOM in front of piped input, so S8's re-sent duplicate events carried a BOM in their key and the consumers rightly sent them to the DLQ instead of retrying ([raw/task37/bom-repro.txt](raw/task37/bom-repro.txt)). D-80, Minor, **Fixed** in the harness only (`Send-Raw` pipes without a BOM); the failed record is kept.
  - Run directly, without `chcp 65001` (how Week 3 ran it), S8 passed with the retry and the duplicate skip on both consumers ([raw/task37/S8-diagnostic-direct.txt](raw/task37/S8-diagnostic-direct.txt)). That is a diagnostic, not the scenario's record. **After the fix, S8 rerun through the runner PASSED** with the same counters ([raw/scenario-S8-rerun1.txt](raw/scenario-S8-rerun1.txt)); the scorecard now rates "Correctness and invariants" and "Failure recovery" Met.
  - Each scenario ran once (Week 3 ran three runs each), and not again after the Go 1.26.12 update, which came after these runs. Before Task 37, S2-S8 had been refused at the memory floor for v1.0.0 and v1.0.1 ([raw/gate4/scenarios-driver.log](raw/gate4/scenarios-driver.log)).
- **S1-S8 do not force a cancel/reserve race** (2026-12-24):
  - **the gap:** they cancel random orders after the burst. A cancel may reach an order before its reserve, but only by chance, and no scenario checks that it did. No test forces the race across both running services;
  - **covered per service:** `TestCancelRacingTheInventoryResultEndsInOneConsistentState` (Orchestrator, 50 races) and `aCancelRacingTheReserveOfItsOrderNeverLeavesStockHeld` (Inventory, 50 races), both on real Postgres.
- **The runtime updates of v1.0.1 were verified by the CI suites and the stack smoke test, not by a local e2e:**
  - **the updates:** the distroless base image, express in the gateway and the adapter, Spring Boot 4.2.0, franz-go, undici, ioredis, NestJS 11.2.12;
  - **CI on the released code:** the Go, gateway, adapter and Inventory suites against real Postgres, Kafka and Redis, the four images, compose-check and the smoke test, all green ([raw/v1.0.1/ci-main-fcd9814.txt](raw/v1.0.1/ci-main-fcd9814.txt));
  - **local e2e E1-E11:** not rerun, memory (2189 MB free; [raw/v1.0.1/e2e-not-run.txt](raw/v1.0.1/e2e-not-run.txt)). The last e2e is v1.0.0's.
- **One flaky test, not reproduced and with the root cause unknown:** `TestRetentionDeletesOnlyOldPublishedOutboxRowsAndOldInboxRows` failed once in three runs (D-66). Its setup now fails loudly with the cause.
  - The two other flaky tests are fixed at the cause, a consumer-group rebalance mid-retry: `DatabaseOutageTest` (D-72) and `PermanentFailureTest` (D-78). Both wait for a stable group, and `StableGroupCheckTest` pins the check.
- **CI reliability:**
  - **Fixed:** CI no longer fails when Maven Central refuses a download (D-77, ADR-054). Maven comes from a pinned image; downloads are retried, with Google's mirror of Maven Central as the fallback and strict checksums. That mirror is a second source: checksums prove integrity, not origin.
  - **Still possible:** CI still depends on Docker Hub and npm, without a mirror. A local clean-clone image build failed once on a Docker Hub error while verifying the fix ([ci-reliability.md](ci-reliability.md)).

## Still open in the defect register

Every item with status "Known limitation" is open by decision, with its reason: 24 Minor and 14 Cosmetic. No Critical and no Major item is open ([defects.md, totals](defects.md#totals-counted-from-the-register-above)).

One item has status "Open" (2026-12-24): D-83, Minor, a possible duplicate history row on a very late replay.

A second one was added on 2026-12-25: D-84, Minor, a flaky Orchestrator test (`TestAdapterCallbackReachesTheOrchestratorAfterItWasDown`).
