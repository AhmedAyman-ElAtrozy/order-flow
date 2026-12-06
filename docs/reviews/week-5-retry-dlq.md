# Week 5 review: Task 28, retry, back-off and DLQ policy

Every number here comes from a file in `docs/retry-dlq/checks/` (named next to it).

## What was built

1. **Failure classification in both consumers** (ADR-045).
   - Transient infrastructure errors keep the old behaviour: retry forever, never commit.
   - Permanent errors get 5 attempts with back-off from 500 ms doubling. Then the record goes to the DLQ unchanged, with `x-dlq-reason HANDLER_FAILED` and a new `x-dlq-attempts` header, and the offset is committed.
   - Test hooks, never in production: `ORCHESTRATOR_TEST_FAIL_EVENT_IDS` (`-tags testhooks`), `inventory.test.fail-event-ids` (test profile).
2. **DLQ review and replay** (ADR-047).
   - `scripts/dlq.ps1` with `list`, `show`, `replay` and `unreplayed`, over a small Go operator tool (`cmd/dlq`).
   - A replay sends the original bytes to the source topic and partition. Envelope problems are refused unless `-Force`.
   - Invariant **I9** (a warning) lists final orders still RESERVED while an unreplayed DLQ record exists.
   - The runbook says which DLQ'd events need a human decision.
3. **Relay quarantine in both relays** (ADR-046).
   - Columns `failure_count` and `quarantined_at`.
   - A failure is counted only while a broker answers. At 10 counted failures the row is quarantined; the relay goes on with other orders and holds that order's later rows.
   - `scripts/outbox.ps1 list-quarantined | release <seq>`; alert `OutboxRowQuarantined`.
4. **Retention** (ADR-048).
   - Explicit 7-day topic retention (`checks/create-topics.txt`).
   - Hourly batched pruning of **published** outbox rows after 7 days and inbox rows after 14 days. The inbox must be kept at least 2x the topic retention or startup fails. Unpublished and quarantined rows are never deleted.
   - The replay-safety rule is proven by a replay-after-prune test.
5. **`docs/failure-policy.md`:** every retrying component, its back-off, its bound and its end. Written **after** the code, not before as the task asked; the document says so.

## Merge criteria, with evidence

| Criterion | Evidence | Result |
|---|---|---|
| A poison message (valid envelope, permanent handler failure) reaches the DLQ after bounded retries **without blocking its partition**: records behind it processed, offsets advance, DLQ record byte-identical with headers; both consumers, real Kafka | `TestPermanentFailureGoesToTheDLQAfterBoundedRetriesWithoutBlockingThePartition` (Go) and `PermanentFailureTest` (Java), `checks/go-task28-tests.txt`, `checks/inventory-task28-tests.txt`. Both assert 5 attempts with growing back-off, committed offset past the record behind, `x-dlq-reason HANDLER_FAILED`, `x-dlq-attempts 5`, original topic, partition and offset, identical key and value bytes, and no inbox row | PASS |
| A transient failure (database down) still retries forever without skipping; existing tests green | `TestDatabaseOutageRetriesWithoutCommittingAndLosesNothing`, `DatabaseOutageTest` (unchanged), and the new `TestTransientFailuresAreRetriedForeverAndNeverDeadLettered`: 8 transient failures with `PermanentMaxAttempts=2`, no commit, nothing dead-lettered | PASS |
| DLQ replay works end to end: after the cause is removed the replayed record is applied exactly once | `TestDLQReplayIsAppliedExactlyOnceAfterTheCauseIsRemoved` (Go: consumer, `dlqtool.Replay`, real Kafka and Postgres): applied once, a second replay is `duplicate`, one `STOCK_RESERVED` history row, `NOT_JSON` refused. `PermanentFailureTest` (Java): replay after `heal` applied once, the second replay changes nothing | PASS |
| Quarantine as specified in both relays | `TestPoisonRowIsQuarantinedOtherOrdersFlowAndReleaseResumesInOrder`, `TestFailuresWhileNoBrokerAnswersAreNotCountedTowardQuarantine` (Go); `RelayPoisonRowTest` (Java, rewritten from the Task 14 test); `RelayBrokerOutageTest`, which now also asserts nothing is counted during a real broker stop | PASS |
| Retention tests pass | `TestRetentionDeletesOnlyOldPublishedOutboxRowsAndOldInboxRows`, `TestRetentionConfigKeepsTheInboxTwiceTheTopicRetention`, `TestInboxRetentionMustBeAtLeastTwiceTheTopicRetention`, `RetentionTest`, `ReplayAfterPruneTest` | PASS |
| `docs/failure-policy.md` and the runbook complete | the policy table (12 components); runbook sections "Outbox row quarantined", "DLQ growth" (procedure and the human-decision list), "Retention" | done |

**Suites:**
- **Go:** gofmt and vet OK, 16 packages `ok` (`checks/go-test.txt`). Without `-race`: no C compiler on this machine.
- **Inventory:** 123 tests, 0 failures, BUILD SUCCESS (`checks/inventory-test-summary.txt`).
- **Gateway and adapter:** unchanged by this task; not rerun.
- **Contracts:** OK. **Verify:** PASS. **promtool check rules:** SUCCESS, 13 rules.
- **e2e, once:** `checks/e2e-console.txt`. E1–E10 PASS, I1–I8 PASS.
  - E11 not run: memory (3679 MB free, under the script's 5000 MB).
  - That run's I9 line came from the buggy I9 (bug 1 below).
- **Invariants after the I9 fix:** PASS; I9 `warnings=0 finalWithReserved=0 unreplayedDlqKeys=22` (`checks/invariants.txt`).
- **Invariant self-test:** PASS, including the new I9 step (`checks/invariants-selftest.txt`).

## Bugs found and fixed during the task

1. **I9 could never warn** (my new code, caught by the e2e run before merge).
   - `@(Invoke-AdminSql ...)` counted an empty result as one row (`finalWithReserved=1` while the database had 0).
   - `@(... | ConvertFrom-Json)` read the DLQ's JSON array as **one** key (1 instead of 22) in PowerShell 5.1, so no order could ever match.
   - Fixed in `e66d659`. Regression check: self-test step 7, which requires I9 to list a tampered order.
2. **`outbox.ps1 release` reported success for a seq that does not exist:** psql's `UPDATE 0` status tag was read as a row. It now keeps data rows only and exits 2 with "nothing changed". Found by the smoke test before the commit.
3. **Replay landed on the wrong partition in the test:** the tool hashed the key, but the test had produced the original to partition 0. Replay now uses `x-original-partition`, which keeps the record behind its own key's history whoever produced it. Caught by the replay test.
4. **Test-design issue:** `PermanentFailureTest`'s growing-back-off check with a 100 ms start once measured 505 ms then 504 ms, below the listener container's re-poll granularity. It now uses the production 500 ms start; the check itself is unchanged.

No break of the existing system was found. No CLAUDE.md rule was touched; the only contract edits are the allowed ones (`x-dlq-attempts`, the quarantine columns).

## Decisions and deviations

- **DLQ header names:** the Week 3 decision stands (contract names). `x-dlq-reason` is the error class, `x-dlq-error` the short message; only `x-dlq-attempts` is new. The task text's `x-error-class` / `x-error-message` are not used (ADR-045).
- **Envelope problems are still dead-lettered at once** (1 attempt): parsing the same bytes again cannot change the answer.
- **Quarantine counts a failure only while a broker answers.** Without that, a long Kafka outage would quarantine every row one after another (ADR-046).
- **Inventory's `inventory.outbox.poison_total` is replaced** by `inventory.relay.quarantined` and `inventory.outbox.quarantined`.
- **"Replayed"** is known from the `x-replayed-from` header on the source topic: no new table, no new topic.

## Not run, shortcuts, risks

- **A live DLQ scenario against the running services** (dead-letter an OrderCancelled, see I9 warn, replay with `dlq.ps1`, see the reservation released) was **not run**. Replay is proven by the integration tests on temporary topics, I9's positive case by the self-test.
- **E11 broker restart:** not run, memory (above).
- **Below the 2.5 GB floor:** some targeted Maven test runs during development started with 982–1364 MB free. They were unit and integration tests, not scenarios. The full Inventory suite ran at 4015 MB.
- `dlq.ps1 unreplayed` and I9 read the whole DLQ and source topics. That is fine at dev size and bounded by the 7-day retention; it would need an index at production volume.
- The Orchestrator side of the replay-safety rule relies on the guarded transition, already tested by `TestDuplicateStaleAndOutOfOrderResultsChangeNothing`. No separate after-prune test was written for it.
