# Defect register (Task 31)

## Severity scale (written before triage)

| Severity | Meaning |
|---|---|
| **Critical** | Money or stock lost or duplicated, a security bypass, or data loss. |
| **Major** | A documented behavior that does not work, a crash, or an order stuck with no alert and no exception listing. |
| **Minor** | A documented limitation that has a workaround. |
| **Cosmetic** | Wording or tooling. |

**Status values:**
- **Fixed:** the commit and the regression test are named.
- **Closed:** already resolved by earlier work; the evidence is named.
- **Not a defect:** by design; the reason and evidence are named.
- **Known limitation:** open, accepted; the reason is given.
- **Planned (Task NN):** open, scheduled in this release plan.

Rule: no open Critical or Major item may remain when Task 31 merges.

## Sources collected

- `docs/reviews/*.md`: Weeks 2, 3 and 4; the Week 5 reviews for security, faults, observability, retry/DLQ, perf baseline and the bottleneck fix; and the Gate #3 fixes.
- `docs/security-checklist.md`: the "Not covered" list.
- `docs/failure-policy.md`.
- PR bodies of Tasks 25-30 and the Gate #3 PR (#27-#34): `gh pr view <n> --json body`, sections Assumptions / Not run / Risks.

## Register

| Id | Source | Description | Severity | Status | Evidence or decision |
|---|---|---|---|---|---|
| D-01 | week-2 risks; security-checklist | One RS256 key pair, no `kid`, no rotation | Minor | Known limitation; rotation steps **Planned (Task 33)** | A key change logs everyone out. The runbook gets the exact rotation steps and their impact (Task 33) |
| D-02 | week-4 risks; security-checklist | Static shared secrets (adapter service token, callback secret) without rotation | Minor | Known limitation; rotation steps **Planned (Task 33)** | Rotation needs both sides to accept two values for a while; documented procedure in Task 33 |
| D-03 | security-checklist | No TLS between services, Postgres, Redis, Kafka | Minor | Known limitation | One host / one compose network; HMAC and the service token protect integrity and authentication, not confidentiality |
| D-04 | security-checklist | No Kafka authentication or ACLs (PLAINTEXT) | Minor | Known limitation | Single dev broker on the compose network; SASL/ACLs are future work |
| D-05 | security-checklist (API9) | No Maven vulnerability scan | Minor | Known limitation; dependency updates **Planned (Task 32)** (Dependabot for maven) | OWASP dependency-check needs the full NVD download; the dependency tree is listed (`G6`) |
| D-06 | security-checklist | Rate limiting fails open when Redis is down | — | Not a defect | Rule 15 requires fail-open; F3 shows reads and creates keep working with Redis stopped (`docs/faults/raw/F3-run1.json`) |
| D-07 | week-2 risks; security-checklist | Login rate limit is per socket IP; behind a proxy all clients would share one bucket | Minor | Known limitation | The gateway is the edge; a trusted-proxy setting is needed only if a proxy is added |
| D-08 | security-checklist | Users in the dev database with synthetic passwords; no reset, lockout or MFA | Minor | Known limitation | The client is fictional (simulated); no real identities |
| D-09 | security-checklist | Login timing (`E5`) measured from one local client | Cosmetic | Known limitation | Shows the dummy-hash design holds here; not a statistical proof |
| D-10 | security-checklist | The dev overlay publishes Kafka, Postgres and Redis on 127.0.0.1 | — | Not a defect | `docker-compose.dev.yml` only, for host-run services and tests; the base compose publishes only the gateway (rule 17). Task 32 adds a check |
| D-11 | week-2 shortcuts | The gateway and the services are not in `docker-compose.yml`; everything runs on the host | Minor | **Fixed** | Task 32: a Dockerfile per service, all four in `docker-compose.yml`, the gateway the only published port (127.0.0.1); clean-clone run and CI `stack-smoke` (`docs/release/raw/compose/`) |
| D-12 | week-2 shortcuts | Identity schema uses a ~60-line in-code migration runner | Cosmetic | Known limitation | Advisory lock + `schema_migrations`; works for one table |
| D-13 | week-2 shortcuts | Java tests validate envelopes by calling the Node validator | Cosmetic | Known limitation | Needs `node` and `scripts/node_modules` for `mvnw verify` |
| D-14 | week-2 shortcuts | The Task 10 mutation test was run by hand | Cosmetic | Known limitation | Not automated |
| D-15 | week-2 shortcuts | Stock can only be added through the test-profile `StockAdminController` | — | Not a defect | Stock keeping is out of scope; the endpoint is absent in the default profile (`HookAbsentInDefaultProfileTest`) |
| D-16 | week-2 shortcuts | Demos read Kafka `--from-beginning`, slower as topics grow | Cosmetic | Known limitation | Topics have 7-day retention (ADR-048) |
| D-17 | week-2 / week-3 shortcuts | Tests and scenarios share the dev database and topics (scoped by ids and SKU prefixes) | Minor | Known limitation | `dev.ps1 reset` wipes everything; unique ids keep tests isolated |
| D-18 | week-2 risks | Windows antivirus can lock freshly downloaded jars on the first `mvnw` run | Cosmetic | Known limitation | Re-run (ADR-026) |
| D-19 | week-2 risks | `occurredAt` is the transaction start, not the commit time | — | Not a defect | Same choice in both services (ADR-020, ADR-028) |
| D-20 | week-2 assumptions | Orchestrator 4xx `message` passes through the gateway | — | Not a defect | Those bodies are ours and contract-shaped; 5xx and other upstreams never pass through (`F1`, `TestInternalErrorsNeverLeak`) |
| D-21 | week-2 open question 5 | Duplicate SKUs inside one OrderCreated | — | Not a defect | The gateway refuses them with 400 (`services/api-identity/src/common/dto.ts`), the Orchestrator too (`intake_test.go` "duplicate sku"); Inventory dead-letters one as a caller error |
| D-22 | week-3 risks | A poison outbox row blocks its whole relay | — | **Closed** | Quarantine (ADR-046), counting only permanent errors (ADR-050, PR #34); `TestPoisonRowIsQuarantinedOtherOrdersFlowAndReleaseResumesInOrder`, `RelayPoisonRowTest`, `RelayTransientErrorTest` |
| D-23 | week-3 risks | A replay re-dead-letters old poison records | — | Not a defect | Harmless by design (ADR-012); DLQ readers dedupe by `x-original-*` |
| D-24 | week-3 risks | `BlockRebalanceOnPoll` during a long database outage slows a second instance getting partitions | Minor | Known limitation | Single instance; F6 ran two Orchestrators with no duplicate effect (`docs/faults/raw/F6-run1.json`) |
| D-25 | week-3 risks | Crash tests use hooks at fixed points | Cosmetic | Known limitation | S1, S2, S5, S8 and F1-F7 add unhooked kills and restarts |
| D-26 | week-3 risks | Inbox retention must never be shorter than topic retention | — | **Closed** | ADR-048: inbox retention at least 2x topic retention, enforced at config load; `RetentionTest`, `ReplayAfterPruneTest`, and (Task 31) `TestReplayAfterTheInboxRowWasPrunedChangesNothing` |
| D-27 | week-3 risks | An OrderCreated sent to the DLQ leaves its order PENDING until expiry (15 min) | Minor | Known limitation | Not stuck: `DLQGrowing` alert (`ops/alerts.yml`), expiry to CANCELLED/EXPIRED (rule 14), replay with `scripts/dlq.ps1` (ADR-047) |
| D-28 | week-3 open question 2 | No payment-start timeout for STOCK_RESERVED | Minor | Known limitation | Your Week 3 decision (no STOCK_RESERVED expiry). The initiator is on by default (`PAYMENT_INITIATOR_ENABLED` default true); failures surface as UNKNOWN attempts (`PaymentAttemptsStuckUnknown`) |
| D-29 | week-3 shortcuts | Relay tests publish contract-valid events for random orders to the real topic | Cosmetic | Known limitation | The Orchestrator logs and commits them as unknown orders (ADR-031) |
| D-30 | week-3 shortcuts; PR #34 "not run" | `go test -race` cannot run on this Windows machine (no C compiler) | Minor | **Closed** | Task 31 runs it in the `golang:1.26` Linux container (`scripts/release/go-race.ps1`): 16 packages ok, 0 FAIL lines, 0 DATA RACE reports (`docs/release/raw/go-race.txt`) |
| D-31 | week-4 risks; open question 1 | A DEAD callback (receiver answered 400/401) is never retried | Minor | Known limitation | Not stuck: `CallbacksDead` alert; the reconciler's PENDING check (after 2 min) resolves the order |
| D-32 | week-4 risks | `ADAPTER_REJECTED` (a wrong token) sends every order to PAYMENT_UNKNOWN | Minor | Known limitation | `AdapterRejected` alert, `/admin/exceptions`, ERROR logs |
| D-33 | week-4 risks | Contradicting payment outcomes are only flagged, never resolved | — | Not a defect | Refunds are out of scope; a human decides (`/admin/exceptions`) |
| D-34 | week-4 open question 2 | `/admin/exceptions` returns at most `limit` (100) newest, no cursor | Minor | Known limitation | Enough for a demo-sized ops list |
| D-35 | week-4 open question 3 | The reconcile check budget is per attempt, not global | Minor | Known limitation | `ReconcileBudgetExhausted` alert |
| D-36 | week-4 shortcuts | e2e and E8 use the adapter's test API | Cosmetic | Known limitation | Test-only; the compose stack runs with it off (Task 32 check) |
| D-37 | week-4 shortcuts | Payments were not in the Week 3 restart harness | — | **Closed** | Week 5 faults F1-F7 run with payments on (`docs/faults/raw/`) |
| D-38 | week-4 shortcuts; PR #30 | E11 broker restart not run | — | **Closed** | E11 PASS at 3974 MB (`docs/e2e/raw/E11-2026-12-07-results.md`), in Task 30 and Gate #3 e2e runs, and in this regression |
| D-39 | week-4 risks | No metrics, only log fields | — | **Closed** | Task 27: metrics on all four services, 13 alert rules (`ops/alerts.yml`), `docs/observability/results.md` |
| D-40 | week-5-observability | The warm-client relay hang is unit-tested with a model producer | Minor | Known limitation | Live proof M-or-7 in run 4 (`docs/observability/runs/2026-12-07-run4/`) |
| D-41 | week-5-observability | An abandoned record may still reach Kafka after its deadline (one event twice) | — | Not a defect | Consumers dedupe by `eventId` (rule 3, ADR-044) |
| D-42 | week-5-observability | Inventory's log `level` is upper case | Cosmetic | Known limitation | `trace-order.ps1` lowercases it |
| D-43 | week-5-observability; PR #31 | promtool lint findings on client-library metrics | Cosmetic | Known limitation | Parse is clean; our own metrics are lint-clean (`docs/observability/raw/promtool.json`) |
| D-44 | week-5-retry-dlq; PR #30 | A live DLQ scenario (dead-letter, I9 warning, replay) was not run against the running services | Minor | Known limitation (partly closed) | Dead-lettering now runs live: demo scene 8 puts a not-JSON record on the topic, and Inventory forwards it unchanged to the DLQ with `x-dlq-reason:NOT_JSON` (`docs/release/raw/clean-checkout/run2/demo-results.json`). Not shown live: a replay (an envelope-invalid record is refused by design; a HANDLER_FAILED replay is integration-tested on temporary topics only) and the I9 DLQ cross-check (it needs the Kafka port on the host, so in the stack it reports "DLQ not readable") |
| D-45 | week-5-retry-dlq; PR #30 | Some Maven test runs during development started below the 2.5 GB floor | Cosmetic | Not a defect | Process note; the full suites ran above the floor |
| D-46 | week-5-retry-dlq | `dlq.ps1 unreplayed` and I9 read whole DLQ and source topics | Minor | Known limitation | Fine at dev size; bounded by 7-day retention |
| D-47 | week-5-retry-dlq | No Orchestrator after-prune replay test | Minor | **Fixed** | `TestReplayAfterTheInboxRowWasPrunedChangesNothing` (`services/order-orchestrator/internal/consumer/consumer_test.go`) |
| D-48 | week-5-faults | F6: the second Inventory instance was not run (6 GB threshold) | Minor | **Closed** | Task 31 run with the 2.5 GB floor: two Orchestrators AND two Inventories (`secondInventory: started`, 3754 MB free), PASS, no order with two OrderConfirmed / OrderCancelled / adapter payments (`docs/release/raw/faults/F6-run31.json`) |
| D-49 | week-5-perf; Gate #3 | Each perf level ran once; one laptop; not a capacity claim | Cosmetic | Known limitation | Stated in the reports' first paragraph (PR #34) |
| D-50 | week-5-perf | "Orders created" includes the warm-up's orders | Cosmetic | Known limitation | The request tables cover the 120 s window only |
| D-51 | week-5-bottleneck; PR #33 | The initiator wake-up is in-process: another instance still polls | Minor | Known limitation | The 500 ms poll stays as the fallback (ADR-049) |
| D-52 | week-5-bottleneck | The relay polls (2 x 250 ms) are now the largest remaining wait | Minor | Known limitation | Latency only; the next candidate after v1.0.0 |
| D-53 | Gate #3 (i) | Uncommitted files at perf run time were counted but not named | Cosmetic | **Fixed** | `scripts/perf-env.ps1` records `gitStatusPorcelain` (PR #34) |
| D-54 | Gate #3 (i) | Perf docs could be read as a capacity claim | Minor | **Fixed** | PR #34: latency, not capacity; flat p95; each level once |
| D-55 | Gate #3 (ii) | Relay quarantine counted transient errors with a reachable broker, so a good row could be quarantined | Major | **Fixed** | PR #34 (ADR-050); tests failed on the old code (`docs/release/raw/gate3/`) |
| D-56 | PR #34 assumptions | A missing ACL quarantines rows one per threshold | Minor | Known limitation | Documented in the runbook's quarantine section |
| D-57 | PR #34 / ADR-050 | A poison row whose error is unknown is retried forever instead of quarantined | Minor | Known limitation | Safe default; `OutboxOldestUnpublishedOver60s` alert and the `not counted toward quarantine` WARN line |
| D-58 | week-5-security | Four findings of Task 25 (callback SSRF, 307 redirect, two 401 bodies, 17 govulncheck advisories) | — | **Closed** | Fixed with tests in Task 25 (`docs/reviews/week-5-security.md`) |
| D-59 | PR #30 assumptions | `docs/failure-policy.md` was written after the code | Cosmetic | Not a defect | Process note |
| D-60 | PR #33 assumptions | `pg_stat_statements` was not enabled for the analysis | Cosmetic | Known limitation | The stage breakdown left no unexplained time |
| D-61 | Task 31 flaky check | Three runs of each fast suite (Go with `-shuffle=on`, gateway, adapter) | — | Done | Gateway 3 of 3 PASS, adapter 3 of 3 PASS, Go 2 of 3 PASS; the one failure is D-66 (`docs/release/regression-report.md`, flaky table) |
| D-62 | Task 31 regression (security run 1) | Attack A1 recorded FAIL with status 0. The request never reached the gateway: the harness reused a keep-alive socket that the gateway closed at its 5 s idle timeout (last request 19:47:54.605, A1 about 6 s later, no gateway log line for it) | Cosmetic (test tooling; no product behaviour involved) | **Fixed** | `scripts/security/lib.mjs` retries once only when a pooled socket was closed before any response (never on a refused connection or timeout), keeps the transport error text, and counts retries in each phase file. Regression test `scripts/security/lib.test.mjs` (failed before the fix: `docs/release/raw/security-harness-test-before-fix.txt`). First run kept in `docs/release/raw/first-run/` |
| D-63 | Task 31 regression runner | `scenarios.ps1` leaves its services running; they inherited the runner's output pipe, so the S1 step never returned (S1 itself PASSED) | Cosmetic (test tooling) | **Fixed** | `scripts/regression.ps1` writes each step's output to a file and stops PID-file services after every heavy step; scenarios rerun |
| D-64 | Task 31 regression runner | The first `go-race` step reported PASS having tested nothing: Windows PowerShell 5.1 mangled the double quotes of the inline container script, so `bash -c` ran only `echo node` and exited 0 | Cosmetic (test tooling; a false PASS, caught by reading the raw output) | **Fixed** | The container script is a file (`scripts/release/go-race.sh`) that fails when no package result is printed, on any FAIL line or DATA RACE report. The false run is kept in `docs/release/raw/first-run/go-race-false-pass.txt` |
| D-65 | Task 31 regression (S1 self-test) | The invariant self-test reported FAIL when a run had no sample for a tamper (no CONFIRMED order for the I9 step in a payment-free run; no payment-failed order for I7 when every payment succeeded), which reads as "the checker is blind" when it is not | Cosmetic (test tooling) | **Fixed** | `scripts/check-invariants.ps1`: the I9 tamper also uses a CANCELLED order with a RELEASED reservation; a tamper with no sample prints `[SKIP]` with its reason (never PASS). The regression report counts the SKIPs. The I1, I3 and I4 tampers, which every run can do, still FAIL when they cannot run. First output kept in `docs/release/raw/first-run/selftest-S1-A7A4-checker-bug.txt` |
| D-66 | Task 31 flaky check (Go run 3) | `TestRetentionDeletesOnlyOldPublishedOutboxRowsAndOldInboxRows` failed once: `pruned {Outbox:0 ProcessedEvents:1 CallbackInbox:1}`, while it passed in runs 1 and 2 (`docs/release/raw/go-test-run3.txt`, shuffle seed 1796683889838313300) | Minor (a flaky test; the product SQL is deterministic and passed in every other run) | Known limitation, **root cause not determined** | Not reproduced in 7 targeted repeats: 4 with the relay and consumer tests running in parallel, and 3 with the failing seed on the store package. The setup ignored errors, so the failing run could not say why its three backdated rows were not prunable. The test now fails on any unexpected setup row count, and checks right before the worker runs that its rows are prunable, printing their state (commit "test(store): retention test setup fails..."). The likeliest cause is interference from another package's test or the concurrently running invariant self-tests on the shared dev database (D-17) |
| D-67 | Task 32 (CI, first Linux run) | `services/inventory/mvnw` was not executable in git (mode 100644), so `./mvnw` failed on any Linux or macOS clone (exit 126). Windows uses `mvnw.cmd`, which hid it | Major (a documented build command does not work on a clean Linux clone) | **Fixed** | `git update-index --chmod=+x`; the CI integration job runs `./mvnw -B -ntp verify` on Linux and passes |
| D-68 | Task 32 (CI image build) | Without `unzip`, the Maven wrapper script switches to the `.tar.gz` distribution, whose checksum is not the pinned `distributionSha256Sum` (that one is for the `.zip`), so the build stops | Minor (image build only) | **Fixed** | The Inventory build stage installs `unzip`; the download is retried at most 3 times (one transient fetch failure seen in CI) |
| D-69 | Task 32 (CI smoke) | With a `noexec` `/tmp`, Inventory's Kafka client could not load native snappy, so every fetch of `orderflow.orders.v1` failed and orders stayed PENDING | Major (in the hardened image only; introduced and caught in this task) | **Fixed** | Inventory's `/tmp` tmpfs is `exec` (ADR-052 amendment); CI smoke 9/9 and the clean clone 9/9 |
| D-70 | Task 31 copies, found in Task 32 | The secret scan failed on the Task 31 copies of the security raw files (the same false positives as the originals, under a new path) | Cosmetic (tooling) | **Fixed** | Two allowlist entries with the same reasons; secret scan 0 unexplained (CI security job) |
| D-71 | Task 32 (local machine) | Six local dev passwords still equalled the old public `.env.example` defaults | Minor (local dev machine, loopback ports only) | **Fixed** | Rotated in place (`ALTER ROLE`, then a Redis restart); `.env.example` now holds names only; new installs get random values (ADR-051) |
| D-72 | Task 33 and Task 35 CI (integration job) | `DatabaseOutageTest` failed in CI with attempts `[1, 2, 3, 1]`, expected `[1, 2, 3, 4]`. It passed in Task 31 locally and in three Task 32 CI runs. **First diagnosis (Task 33) was wrong:** other records' attempts interleaving. The scoped test failed again in Task 35 CI for the same record. **Root cause (Task 35, from the CI log):** the container's three consumers join the group at different times. The first got all three partitions at 02:51:30.72; the others joined at 02:51:34.24, and that rebalance revoked partition 0 mid-retry. A reassigned partition starts a fresh retry state, so the attempt counter rightly restarts at 1. That is Kafka semantics, not a product bug | Minor (a flaky test; product retry behaviour correct) | **Fixed** | Fix 1 (Task 33): the assertion is scoped to the test's own record. Fix 2 (Task 35): before the outage starts, the test waits until the group is stable (three consumers, one partition each, seen twice 500 ms apart). The test still fails if one record's counter resets in a stable group. Passed 3 of 3 locally and in CI (see the Task 35 PR) |
| D-73 | Task 33 CI (security job) | The secret scan flagged a runbook-test raw file: trace-order output with request paths such as `path=/orders/<uuid>` (high entropy) | Cosmetic (tooling) | **Fixed** | Allowlist entry for `docs/release/raw/runbook-test/block-*.txt`, limited to the `path=/` prefix; scan 0 unexplained |
| D-74 | Task 35 clean checkout, run 1 | In a fresh clone the invariant checker's I3 failed: the envelope validator needs `scripts/node_modules` (not installed by the README's steps), and the checker counted the validator's own failure as one invalid envelope | Major (a documented command, the demo's invariant check, failed on a clean checkout) | **Fixed** | `scripts/lib/invariants.ps1` installs the pinned validator dependencies when missing, and names a `validatorError` instead of a phantom invalid envelope. Clean checkout run 2: I3 PASS without `scripts/node_modules` (`docs/release/clean-checkout.md`) |
| D-75 | Gate #4 (S2-S8 run) | The regression runner recorded a scenario script's own memory-floor refusal (`STOP: free memory ... under the 2500 MB floor`) as FAIL, because the script exits non-zero | Cosmetic (test tooling; never counted as a pass) | **Fixed** | `scripts/regression.ps1` reports that refusal as `not run: memory (X MB free)`; S2's record corrected from its raw output (`docs/release/raw/scenario-S2.txt`) |
| D-76 | Task 31 regression; Gate #4 | The restart and replay scenarios S2, S3, S3b, S4, S5, S6, S7, S8 were not run for v1.0.0: refused at the 2.5 GB memory floor in the final regression and again at Gate #4 (2420-2495 MB free, one at a time, 60 s wait and one retry each) | Minor (an evidence gap, not a known failure: they passed in Week 3; F1-F7 and S1 passed in the final run) | Known limitation | `docs/release/raw/gate4/scenarios-driver.log`, `docs/release/regression-report.md`; the scorecard rates "Correctness and invariants" and "Failure recovery" Partially met because of it |

## Totals (counted from the register above)

| Severity | Fixed | Closed | Done | Not a defect | Known limitation | Planned | Total |
|---|---|---|---|---|---|---|---|
| Critical | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Major | 4 | 0 | 0 | 0 | 0 | 0 | 4 |
| Minor | 6 | 2 | 0 | 0 | 24 | 0 | 32 |
| Cosmetic | 8 | 0 | 0 | 2 | 14 | 0 | 24 |
| — (not a defect / tracking) | 0 | 6 | 1 | 9 | 0 | 0 | 16 |

**No Critical or Major item is open.** The four Majors are fixed: D-55 (relay quarantine counting transient errors, PR #34), D-67 and D-69 (found by the Task 32 CI) and D-74 (found by the Task 35 clean checkout). "Known limitation" items with work scheduled in Tasks 33-35 (D-01, D-02, D-05) are counted as Known limitation. No item is "Planned" any more: D-11 was done in Task 32, and D-44 is partly closed by the demo (now a known limitation).
