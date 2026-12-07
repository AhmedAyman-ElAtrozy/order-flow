# Week 5 review: Task 27, observability

Every number here comes from a file in `docs/observability/` (named next to it). Nothing is typed from memory.

## What was built

- **One log shape** in the four services: JSON lines with `timestamp` (UTC), `level`, `service`, `message`, `correlationId`, `orderId`. Logs go to `.run/logs/<service>.log` (ADR-043).
- **`scripts/trace-order.ps1 <orderId|correlationId>`** merges one order's lines from the four logs, in time order.
- **Prometheus metrics on internal listeners only**, bound to 127.0.0.1:

  | Service | Endpoint |
  |---|---|
  | gateway | 9101 |
  | Orchestrator | 9102 |
  | Inventory | 9103, `/actuator/prometheus` |
  | adapter | 9104 |

  Labels are route templates and outcomes, never ids.
- **`ops/alerts.yml`** (12 rules, `checks/promtool-rules.txt`), `docs/runbook.md`, and an optional Prometheus compose file (profile `observability`, never started here).
- **`.\scripts\dev.ps1 observability`:** a live test that makes every metric move, checks cardinality and rule 17, traces one order, and scans the logs. Results: `results.md` and `raw/`.

## Real bugs found and fixed

| # | Bug | How it showed | Fix | Regression test |
|---|---|---|---|---|
| 1 | Inventory logged `timestamp` in local time with an offset (`+02:00`, 7 fraction digits); the other three log UTC `Z` | Live run 1: the trace put every Inventory line after all others (text sort), so T2 "steps in time order" failed | `2511bc8`: `UtcLogTimestamps` customizer writes UTC with milliseconds. `bccf677`: trace-order sorts by instant, not text | `DefaultProfileTest.logLinesAreJsonWithAUtcTimestamp` (captures a real log line), `UtcLogTimestampsTest` |
| 2 | The Orchestrator's relay could block for a whole Kafka outage: no `publish failed` line, `orchestrator_relay_publish_errors_total` never moved, the `RelayPublishErrors` alert could never fire | Live run 1: M-or-7 failed. After the first fix (`3d2bbed`, a 30 s context deadline on `ProduceSync`), live run 3 still failed M-or-7: the order created while Kafka was down waited 52 s for its row to be published, and there were 0 `publish failed` lines (`runs/2026-12-06-run3/outbox-kafka-down-order.txt`). franz-go does not fail a buffered record on context end once it knows the broker | `839824c`: `Publish` produces asynchronously and returns at its own deadline (ADR-044) | `TestPublishFailsWithinItsTimeoutWhenNoBrokerAnswers` (cold client, real franz-go), `TestPublishReturnsAtItsDeadlineWhenTheRecordIsNeverCompleted` (the warm case, modelled by a producer that never completes), `TestTimedOutSendLeavesTheRowUnpublishedAndRetriesIt` (real Postgres and Kafka) |

**How a timed-out send behaves** (ADR-044, tested by `TestTimedOutSendLeavesTheRowUnpublishedAndRetriesIt`):
- The row keeps `published_at NULL`. It is not skipped, quarantined or marked.
- The row behind it (same order) stays unpublished.
- The relay sends the same row again on its next pass. The test expects exactly 3 timeouts and then 1 successful send, and OrderCancelled is marked after OrderCreated.

## Harness fixes (test bugs, not product bugs; no check was loosened)

| Commit | What was wrong | Fix |
|---|---|---|
| `1599cf5` | M-or-22 read `orchestrator_expiry_cancellations_total` at the final scrape, after the Orchestrator had been restarted (counters start at 0 again) | Read it at s2, before the first restart |
| `1599cf5` | M-or-14: the harness's PENDING check (5 s) ran before the delayed outcome (6 s), so every delayed callback arrived `stale` | PENDING check 10 s. M-or-18 (reconciler confirmed) now reads the dead-callback phase, where the callback is refused and the reconciler must settle the order |
| `1599cf5` | Kafka was down 15 s, shorter than the send timeouts, so no relay error could be counted in time | 40 s outage; Inventory restarted with `INVENTORY_RELAY_SEND_TIMEOUT_MS=10000` for that phase |
| `1599cf5` | T2 expected the gateway's `request` line before `order created`, but the gateway logs a request when it completes; it also compared timestamps as text | Expected order corrected; timestamps compared with `Date.parse` |
| `cc9d8f9` | M-pa-6: the Orchestrator came back after 10 s, before the callback reached 3 refused tries | 20 s down |
| `d864d41` | `TestDefaults` predated the metrics settings | Expected defaults updated; `TestMetricsListenerSettings` added (`METRICS_PORT=0` turns the listener off) |

## Results

- **Live run 3** (`runs/2026-12-06-run3/summary.json`, `console.txt`): 58 PASS, 1 FAIL.
  - The failure is M-or-7, bug 2 above. Run 3 had `3d2bbed` but not `839824c`.
  - Trace: T1 and T2 PASS.
  - Cardinality after the traffic phase's orders (`uuidLabels=0` for each service):

    | Service | Series at s1 | Series at s6 |
    |---|---|---|
    | gateway | 153 | 195 |
    | Orchestrator | 132 | 106 |
    | Inventory | 146 | 134 |
    | adapter | 150 | 179 |

  - R17: `/metrics` and `/actuator/prometheus` answer 404 on the public port.
  - Log scan: 23 files, 103006 lines, 0 secret or marker hits, 0 non-JSON lines (`console.txt`).
- **Live runs 1 and 2:** their raw files were overwritten by the next run and are not kept. Their failures are described above without numbers.
- **The live run after `839824c`:** see the PR. It was run only if memory allowed; otherwise it is reported as not run.
- **`promtool check metrics`:** not run, memory. The run's floor check refused it at 2431–2441 MB free (`raw/promtool.json`). The scrapes are parsed by the test's own parser instead (every M check reads them).
- **`promtool check rules`:** SUCCESS, 12 rules (`checks/promtool-rules.txt`).
- **Go:**
  - gofmt and vet OK; 16 packages `ok` (`checks/go-test.txt`).
  - Without `-race`: this machine has no C compiler (cgo is off), so the race detector cannot build. That is a toolchain limit, not memory.
- **Inventory:** 116 tests, 0 failures, BUILD SUCCESS (`checks/inventory-test-summary.txt`). Free memory was 2423 MB when the suite started. That is under the 2.5 GB scenario floor, but this is a unit suite, not a scenario.
- **Gateway and adapter:** not changed since their green runs earlier in this task. Those outputs were not saved, so no counts are quoted here.
- **Contracts:** OK (`checks/contracts.txt`). **Verify:** PASS (`checks/verify.txt`).

## Shortcuts and risks

- The warm-client case of bug 2 is unit-tested with a model producer, not with a real franz-go client against a stopped broker. The end-to-end proof is M-or-7 in a live run with `839824c`.
- An abandoned record may still be delivered after its deadline, so Kafka can hold one event twice (deduplicated by `eventId`, ADR-044).
- Inventory's `level` stays upper case (logstash layout); trace-order lowercases it.
- Counters reset when a process restarts, so alerts use `increase()` / `rate()`, which handle resets.

## Follow-up (2026-12-07): live relay-error check, scrape-format check, E11

Run 4, after the relay deadline fix `839824c`: raw files in `docs/observability/runs/2026-12-07-run4/` (`summary.json`, `console.txt`, `promtool.json`, the final scrapes). Result: **OBSERVABILITY: PASS**, 61 checks PASS, 0 FAIL.

- **The relay-error metric moved live during the Kafka outage:**
  - `orchestrator_relay_publish_errors_total` rose by 1 between s1 and s3 (M-or-7);
  - `inventory_relay_publish_errors_total` was 2 at s3 (M-in-6).
- **The `RelayPublishErrors` alert condition was true on the scraped data.** New checks A-relay-or and A-relay-in evaluate `rate(...[5m]) > 0` as an increase between two samples of one process, less than 5 minutes apart. Orchestrator increase 1, Inventory increase 2.
- **Scrape-format check (`promtool check metrics`):** ran this time; the run's memory floor allowed it.
  - All four scrapes **parse**.
  - The Orchestrator is lint-clean (exit 0).
  - Gateway, Inventory and adapter exit 3 with lint findings on **library-defined metrics only**, listed in `promtool.json`:
    - prom-client's default `nodejs_active_*_total` gauges, 3 each in the gateway and the adapter;
    - Micrometer's `jvm_*`, `process_*`, `system_*` and `tomcat_*` meters, 9 in Inventory.
  - None is on a metric this project defines.
- **Two harness bugs, found on the way and fixed in their own commits:**
  1. **`9798a4c`:** Windows PowerShell 5.1 re-encoded the scrape piped to promtool and appended a line ending. promtool rejected it as "invalid metric name" one line past the end of every file, which looked like a format failure of all four services.
     - Fix: the file is mounted and redirected inside the container.
     - Regression guard: a known-good fixture must pass the same path with exit 0 and no output before any scrape is checked (`promtool.json` → `fixture`).
  2. **`59e90d5`:** promtool's exit 3 (lint) was treated like exit 1 (parse error). Now a parse error fails, and a lint finding on one of OUR metrics fails. Findings on library metrics are listed in the raw output, not hidden; nothing was loosened for our metrics.
- **E11 (broker restart mid-flow)** now uses the common 2.5 GB floor instead of 5 GB. It ran once with 3974 MB free: **PASS**. 5 orders CONFIRMED, reservations COMMITTED, 1 charge each, invariants I1–I9 PASS. Raw files: `docs/e2e/raw/E11-2026-12-07-console.txt` and `docs/e2e/raw/E11-2026-12-07-results.md`.
