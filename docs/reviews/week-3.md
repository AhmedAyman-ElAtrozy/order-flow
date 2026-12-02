# Week 3 review: Kafka end to end, expiry and cancel, restart/replay (Gate #2)

Covers Tasks 13 to 18. Status as of 2026-12-02. Decisions are in [docs/decisions.md](../decisions.md) (ADR-030 to ADR-035).

## What was built

| Task | PR | What |
|---|---|---|
| 13 Inventory consumer | #14 | spring-kafka listener for `orderflow.orders.v1`. Manual ack **after** the handler commit; structural validation in Java (tolerant reader); synchronous DLQ with the contract headers; unknown types skipped with no inbox row; endless exponential back-off for transient errors (a `defaultFalse` bug was found and fixed with a regression assertion); test-profile `fail-after-commit` hook |
| 14 Inventory relay | #15 | Java mirror of the Go relay: advisory-lock leader on a dedicated non-pooled session, seq order, synchronous send then mark. Poison rows are never skipped but are reported (ERROR log, `inventory.outbox.poison_total`, `inventory.outbox.oldest_unpublished_age_seconds`). Test-profile `fail-between-send-and-mark` hook. Go `occurredAt` comment fixed |
| 15 Saga: inventory result | #16 | Go consumer for `orderflow.inventory.v1`. One transaction (inbox, `FOR UPDATE`, pure saga, guarded compare-and-set, history, outbox), then the offset commit; DLQ; crash hook only in `-tags testhooks` builds; `demo-saga`. First end-to-end through Kafka in 0.4 s |
| 16 Expiry and cancel | #17 | Expiry worker (`FOR UPDATE SKIP LOCKED`, one transaction per order, database clock); the real cancel (200 / 202 deferred / 409 / 404); the temporary 501 removed everywhere; 50-run races against the consumer and against expiry |
| 17 Confirm and release | #18 | Inventory routes OrderCancelled (release) and OrderConfirmed (commit); the Orchestrator records InventoryReleased as a CANCELLED → CANCELLED history row (contract change approved); a validated event publisher; `demo-confirm-release` |
| 18 Restart/replay | this PR | `kill-restart.ps1` (PID files under `.run/`), `check-invariants.ps1` (I1–I5), `scenarios.ps1` (S1–S7, 3 runs each), this review |

## Scenarios

**21 of 21 runs PASS** (7 scenarios × 3 runs, all five invariants after every run).

| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |
|---|---|---|---|---|---|---|
| S1 | 1 | PASS | inventory (pid, at order 20) | created=50 cancels=[200 x7, 409 x1] | 65 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S1 | 2 | PASS | inventory (pid, at order 20) | created=50 cancels=[200 x6, 409 x2] | 61 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S1 | 3 | PASS | inventory (pid, at order 20) | created=50 cancels=[200 x8] | 61 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S2 | 1 | PASS | orchestrator (pid, at order 20) | created=40 rejected-while-down=10 cancels=[200 x8] | 66 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S2 | 2 | PASS | orchestrator (pid, at order 20) | created=40 rejected-while-down=10 cancels=[200 x8] | 63 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S2 | 3 | PASS | orchestrator (pid, at order 20) | created=40 rejected-while-down=10 cancels=[200 x6, 409 x2] | 65 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S4 | 1 | PASS | inventory consumer + orchestrator consumer (hooks: halt after DB commit, before offset commit) | haltedInventory=True haltedOrchestrator=True redeliveredDuplicates: inventory=2 orchestrator=1 created=44 cancels=[200 x8] | 63 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S4 | 2 | PASS | inventory consumer + orchestrator consumer (hooks: halt after DB commit, before offset commit) | haltedInventory=True haltedOrchestrator=True redeliveredDuplicates: inventory=3 orchestrator=1 created=45 cancels=[200 x8] | 63 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S4 | 3 | PASS | inventory consumer + orchestrator consumer (hooks: halt after DB commit, before offset commit) | haltedInventory=True haltedOrchestrator=True redeliveredDuplicates: inventory=3 orchestrator=1 created=44 cancels=[200 x8] | 66 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S3 | 1 | PASS | inventory relay (hook: halt between send and mark) | halted=True eventsSentTwice=1 created=50 cancels=[200 x8] | 55 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S3 | 2 | PASS | inventory relay (hook: halt between send and mark) | halted=True eventsSentTwice=1 created=50 cancels=[200 x6, 409 x2] | 56 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S3 | 3 | PASS | inventory relay (hook: halt between send and mark) | halted=True eventsSentTwice=1 created=50 cancels=[200 x6, 409 x2] | 56 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S5 | 1 | PASS | kafka container (docker compose restart, at order 25) | created=50 cancels=[200 x6, 409 x2] | 27 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S5 | 2 | PASS | kafka container (docker compose restart, at order 25) | created=50 cancels=[200 x7, 409 x1] | 27 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S5 | 3 | PASS | kafka container (docker compose restart, at order 25) | created=50 cancels=[200 x7, 409 x1] | 27 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S6 | 1 | PASS | both consumer groups reset to earliest (services stopped, then restarted) | recordsReplayed=4413 snapshotUnchanged=True earlierRunsStillPass=True(1) | 25 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S6 | 2 | PASS | both consumer groups reset to earliest (services stopped, then restarted) | recordsReplayed=4529 snapshotUnchanged=True earlierRunsStillPass=True(2) | 26 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S6 | 3 | PASS | both consumer groups reset to earliest (services stopped, then restarted) | recordsReplayed=4643 snapshotUnchanged=True earlierRunsStillPass=True(3) | 25 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S7 | 1 | PASS | nothing (poison records injected at order 25) | dlq orders=1(NOT_JSON) inventory=1(ENVELOPE_INVALID) created=50 cancels=[200 x7, 409 x1] | 16 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S7 | 2 | PASS | nothing (poison records injected at order 25) | dlq orders=1(NOT_JSON) inventory=1(ENVELOPE_INVALID) created=50 cancels=[200 x4, 409 x4] | 16 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S7 | 3 | PASS | nothing (poison records injected at order 25) | dlq orders=1(NOT_JSON) inventory=1(ENVELOPE_INVALID) created=50 cancels=[200 x7, 409 x1] | 15 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |

The numbers behind each run (I1: initial / available + held per SKU, A to E; I4: per-order checks; I5: inbox coverage):

| Scenario | Run | I1 numbers | I4 numbers | I5 numbers |
|---|---|---|---|---|
| S1 | 1 | skus=5 violations=0 [initial/available+held: A=60/42+18 B=60/42+18 C=60/47+13 D=8/2+6 E=3/0+3] | orders=50 [reserved=30 rejected=13 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=57 in inventory inbox=57; Inventory* events=55 in orchestrator inbox=55; dup inbox ids inventory=0 orchestrator=0 |
| S1 | 2 | skus=5 violations=0 [initial/available+held: A=60/44+16 B=60/40+20 C=60/36+24 D=8/3+5 E=3/0+3] | orders=50 [reserved=32 rejected=12 cancelled=6] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=56 in inventory inbox=56; Inventory* events=55 in orchestrator inbox=55; dup inbox ids inventory=0 orchestrator=0 |
| S1 | 3 | skus=5 violations=0 [initial/available+held: A=60/46+14 B=60/49+11 C=60/39+21 D=8/0+8 E=3/0+3] | orders=50 [reserved=28 rejected=14 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=55 in orchestrator inbox=55; dup inbox ids inventory=0 orchestrator=0 |
| S2 | 1 | skus=5 violations=0 [initial/available+held: A=60/50+10 B=60/51+9 C=60/50+10 D=8/0+8 E=3/2+1] | orders=40 [reserved=23 rejected=9 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=48 in inventory inbox=48; Inventory* events=47 in orchestrator inbox=47; dup inbox ids inventory=0 orchestrator=0 |
| S2 | 2 | skus=5 violations=0 [initial/available+held: A=60/44+16 B=60/44+16 C=60/48+12 D=8/1+7 E=3/0+3] | orders=40 [reserved=27 rejected=5 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=48 in inventory inbox=48; Inventory* events=45 in orchestrator inbox=45; dup inbox ids inventory=0 orchestrator=0 |
| S2 | 3 | skus=5 violations=0 [initial/available+held: A=60/46+14 B=60/49+11 C=60/56+4 D=8/2+6 E=3/0+3] | orders=40 [reserved=21 rejected=13 cancelled=6] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=46 in inventory inbox=46; Inventory* events=46 in orchestrator inbox=46; dup inbox ids inventory=0 orchestrator=0 |
| S4 | 1 | skus=5 violations=0 [initial/available+held: A=60/50+10 B=60/45+15 C=60/48+12 D=8/0+8 E=3/1+2] | orders=44 [reserved=26 rejected=10 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=52 in inventory inbox=52; Inventory* events=51 in orchestrator inbox=51; dup inbox ids inventory=0 orchestrator=0 |
| S4 | 2 | skus=5 violations=0 [initial/available+held: A=60/42+18 B=60/57+3 C=60/42+18 D=8/2+6 E=3/2+1] | orders=45 [reserved=28 rejected=9 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=53 in inventory inbox=53; Inventory* events=52 in orchestrator inbox=52; dup inbox ids inventory=0 orchestrator=0 |
| S4 | 3 | skus=5 violations=0 [initial/available+held: A=60/42+18 B=60/45+15 C=60/55+5 D=8/6+2 E=3/0+3] | orders=44 [reserved=24 rejected=12 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=52 in inventory inbox=52; Inventory* events=48 in orchestrator inbox=48; dup inbox ids inventory=0 orchestrator=0 |
| S3 | 1 | skus=5 violations=0 [initial/available+held: A=60/37+23 B=60/45+15 C=60/48+12 D=8/2+6 E=3/0+3] | orders=50 [reserved=32 rejected=10 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=57 in orchestrator inbox=57; dup inbox ids inventory=0 orchestrator=0 |
| S3 | 2 | skus=5 violations=0 [initial/available+held: A=60/48+12 B=60/34+26 C=60/47+13 D=8/0+8 E=3/0+3] | orders=50 [reserved=28 rejected=16 cancelled=6] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=56 in inventory inbox=56; Inventory* events=54 in orchestrator inbox=54; dup inbox ids inventory=0 orchestrator=0 |
| S3 | 3 | skus=5 violations=0 [initial/available+held: A=60/44+16 B=60/38+22 C=60/49+11 D=8/0+8 E=3/1+2] | orders=50 [reserved=31 rejected=13 cancelled=6] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=56 in inventory inbox=56; Inventory* events=56 in orchestrator inbox=56; dup inbox ids inventory=0 orchestrator=0 |
| S5 | 1 | skus=5 violations=0 [initial/available+held: A=60/39+21 B=60/39+21 C=60/43+17 D=8/0+8 E=3/0+3] | orders=50 [reserved=34 rejected=10 cancelled=6] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=56 in inventory inbox=56; Inventory* events=55 in orchestrator inbox=55; dup inbox ids inventory=0 orchestrator=0 |
| S5 | 2 | skus=5 violations=0 [initial/available+held: A=60/49+11 B=60/39+21 C=60/45+15 D=8/0+8 E=3/0+3] | orders=50 [reserved=31 rejected=12 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=57 in inventory inbox=57; Inventory* events=54 in orchestrator inbox=54; dup inbox ids inventory=0 orchestrator=0 |
| S5 | 3 | skus=5 violations=0 [initial/available+held: A=60/44+16 B=60/41+19 C=60/40+20 D=8/5+3 E=3/0+3] | orders=50 [reserved=34 rejected=9 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=57 in inventory inbox=57; Inventory* events=57 in orchestrator inbox=57; dup inbox ids inventory=0 orchestrator=0 |
| S6 | 1 | skus=5 violations=0 [initial/available+held: A=60/51+9 B=60/43+17 C=60/42+18 D=8/1+7 E=3/2+1] | orders=50 [reserved=29 rejected=14 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=57 in inventory inbox=57; Inventory* events=57 in orchestrator inbox=57; dup inbox ids inventory=0 orchestrator=0 |
| S6 | 2 | skus=5 violations=0 [initial/available+held: A=60/47+13 B=60/36+24 C=60/54+6 D=8/2+6 E=3/0+3] | orders=50 [reserved=30 rejected=12 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=58 in orchestrator inbox=58; dup inbox ids inventory=0 orchestrator=0 |
| S6 | 3 | skus=5 violations=0 [initial/available+held: A=60/49+11 B=60/45+15 C=60/34+26 D=8/0+8 E=3/0+3] | orders=50 [reserved=30 rejected=13 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=57 in inventory inbox=57; Inventory* events=57 in orchestrator inbox=57; dup inbox ids inventory=0 orchestrator=0 |
| S7 | 1 | skus=5 violations=0 [initial/available+held: A=60/41+19 B=60/47+13 C=60/36+24 D=8/3+5 E=3/0+3] | orders=50 [reserved=30 rejected=13 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=57 in inventory inbox=57; Inventory* events=56 in orchestrator inbox=56; dup inbox ids inventory=0 orchestrator=0 |
| S7 | 2 | skus=5 violations=0 [initial/available+held: A=60/50+10 B=60/45+15 C=60/52+8 D=8/0+8 E=3/0+3] | orders=50 [reserved=22 rejected=24 cancelled=4] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=54 in inventory inbox=54; Inventory* events=54 in orchestrator inbox=54; dup inbox ids inventory=0 orchestrator=0 |
| S7 | 3 | skus=5 violations=0 [initial/available+held: A=60/34+26 B=60/44+16 C=60/38+22 D=8/2+6 E=3/0+3] | orders=50 [reserved=35 rejected=8 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=57 in inventory inbox=57; Inventory* events=57 in orchestrator inbox=57; dup inbox ids inventory=0 orchestrator=0 |

Extra evidence: in S5 the Kafka container really restarted (`docker inspect` StartedAt matched the run). In S4 both processes halted inside the window (`haltedInventory=True haltedOrchestrator=True`), and the redelivered duplicates were then deduplicated by the inbox.

Each run: 5 fresh SKUs (three plentiful, two scarce, so some orders are rejected), a 50-order burst through the gateway as two customers, 8 random cancels, the fault, then idle, then the invariants. "Idle" means no PENDING order in the run, both outboxes drained, and both groups at lag 0, observed twice in a row.

## Invariants (checked after every run, per run)

| Id | Rule | How |
|---|---|---|
| I1 | For every SKU: initial = available + quantity held in RESERVED or COMMITTED reservations | `inventory.stock` and `reservation_items` against the seeded values (`.run\initial-<prefix>.json`) |
| I2 | At most one reservation and at most one InventoryReserved/Rejected per order | `reservations` (also `UNIQUE(order_id)`) and the inventory outbox |
| I3 | Both outboxes have no unpublished rows when idle (global), no duplicate eventIds, and every event of the run validates against contracts/ | SQL, plus `validate-contracts.mjs --event` on every payload of the run |
| I4 | status = last history row; exactly one OrderCreated row; at most one OrderCancelled; no PENDING when idle; STOCK_RESERVED ⇔ RESERVED; REJECTED_OUT_OF_STOCK ⇔ REJECTED tombstone; CANCELLED never holds a RESERVED or COMMITTED reservation; RELEASED ⇔ exactly one InventoryReleased history row | one SQL pass over every order of the run |
| I5 | Every Order* event of the run is in the Inventory inbox once, and every Inventory* event is in the Orchestrator inbox once; no inbox eventId twice | joins of each outbox with the other service's `processed_events` |

The invariants read both schemas as the Postgres admin. This is a test tool; services still never read each other's tables (ADR-035).

## Findings fixed in this task

None of the 21 runs found a defect in the services. Every finding was in the test tooling or in hooks, and two of them would have produced false PASSes. They are listed because a Gate #2 reviewer should know what was wrong before trusting the numbers.

| # | Where | What was wrong | Fix and regression guard |
|---|---|---|---|
| F1 | `scripts/lib/services.ps1` `Invoke-AdminSql` | PowerShell unwraps a ONE-row result into a string, so `(...)[0]` returned its **first character**. I2–I5 and the idle check read garbage (`orders=5` for 50 orders). The idle check then effectively tested only the PENDING count | `return , @(...)` keeps it an array. Regression guard: `check-invariants.ps1 -SelfTest` (a phantom stock unit must FAIL I1, a tampered order must FAIL I4, then PASS after restore). Run on `SKU-S7R3-7FC6-`: SELF-TEST PASS |
| F2 | scenario helpers | Under PS 5.1 with `ErrorActionPreference=Stop`, native **stderr** (the console consumer's normal timeout line, Docker's restart progress) became a terminating error. S3, S5 and S7 aborted on the first matrix pass, after the fault had been injected | Native calls run with `ErrorActionPreference=Continue`, and the exit code decides. S3, S5 and S7 were re-run 3× each: all PASS |
| F3 | `scripts/scenarios.ps1` S6 | **Hollow pass:** after a kill, the consumer group still had members until the session timeout (~45 s), so `--reset-offsets` was refused, nothing replayed (`recordsReplayed=0`), and the snapshot trivially matched | Wait until the group is `Empty`, reset, and **fail unless both groups now have lag > 0**. Re-run: 4,413 / 4,529 / 4,643 records replayed, snapshot unchanged |
| F4 | Task 13, `KafkaErrorConfig` (fixed in PR #14) | `defaultFalse(true)` made every exception non-retryable: no back-off, attempt counter stuck at 1 | `setClassifications(Map.of(), true)`, and the outage test asserts attempts 1,2,3,4 with growing gaps |
| F5 | Task 14, `FailBetweenSendAndMarkHook` (fixed in PR #15) | The hook fired on about 246 backlog rows, so the first relay test timed out | The hook only targets rows written after it was created (`seq > max(seq)` at start) |

The first matrix pass gave valid results for S1, S2 and S4 (all PASS). S3, S5, S6 and S7 above are from the re-run after F2 and F3 were fixed. The full first-pass table is kept locally in `.run/scenario-results-pass1.md` (gitignored).

## Assumptions (please confirm)

1. **STOCK_RESERVED never expires** (your Week 3 decision). Until payments exist, reserved stock is held indefinitely.
2. **OrderConfirmed is simulated** in the Task 17 tests and demo (`publish-order-event.ps1`). In the demo, the Orchestrator's order stays STOCK_RESERVED while Inventory has COMMITTED (ADR-034).
3. **Group ids** `inventory-orders` and `orchestrator-inventory`, and the **contract DLQ header names**; both are your choices.
4. **Tolerant reader:** both consumers ignore unknown extra fields. A known type whose data breaks its schema is dead-lettered (ADR-030).
5. **One consumer goroutine in the Orchestrator.** A database outage pauses all partitions; that's acceptable because all of them need the database (ADR-032).

## Shortcuts

- The scenarios run against the shared dev database and topics, scoped by SKU prefix. They are not isolated per run at the infrastructure level.
- Relay tests publish contract-valid InventoryReleased events for random orders to the real `orderflow.inventory.v1`. The Orchestrator logs and commits them as unknown orders (ADR-031).
- The crash windows are reached with hooks (`Runtime.halt` / `os.Exit` inside the window), not with timed external kills. That's deterministic, but it lands only at the hook points.
- `-race` was never run: there's no cgo toolchain on this Windows machine.
- The Orchestrator binary used by the scenarios is a `-tags testhooks` build (hook off unless its env var is set). Production builds have no hook.

## Risks

| Risk | Impact | Mitigation |
|---|---|---|
| A poison relay row blocks its whole relay (ordering over liveness) | No inventory events at all until fixed | ERROR log, poison counter, age gauge: alert on `oldest_unpublished_age_seconds` |
| A replay re-dead-letters old poison records | Duplicate DLQ copies | Harmless by design (ADR-012); DLQ readers dedupe by `x-original-*` |
| Events consumed by the "not routed yet" branches during Tasks 13–16 (OrderCancelled, InventoryReleased) | Those releases and history rows were missed until a replay | Done in S6: the first replay caught them up. No inbox row had been written, so the replay processed them |
| `BlockRebalanceOnPoll` with a long database outage | Rebalances wait; a second Orchestrator instance would be slow to get partitions | Single instance today; per-partition workers later |
| Kill tests use hooks at fixed points | A crash at another instant is not exercised | S1, S2 and S5 add unhooked kills and broker restarts at arbitrary points in the burst |

## Open questions

1. Should the poison-row metric page someone, and at which `oldest_unpublished_age_seconds`?
2. Week 4: should STOCK_RESERVED get a payment-start timeout (an order that never reaches the payment initiator)?
3. Is the "simulated OrderConfirmed" demo acceptable until payments, or should it go once Week 4 lands?
4. DLQ replay tooling: out of scope so far; is a manual `kafka-console-*` procedure enough?

## Gate #2 review request: look at these first

1. **Offset-commit order, Inventory:** `services/inventory/src/main/java/com/orderflow/inventory/messaging/in/OrdersEventListener.java` (`ack.acknowledge()` is the last step) and `KafkaConsumerConfig.java` (MANUAL_IMMEDIATE, sync commits, no auto-commit). Question: is there any path where `ack()` runs before the handler's transaction committed, or after a failed DLQ send?
2. **Offset-commit order, Orchestrator:** `services/order-orchestrator/internal/consumer/consumer.go` (`handle`, then `processOnce`, then `CommitRecords`) and `internal/store/inbox.go` (`ProcessEvent`, one transaction). Question: can a record be committed without its effect, or skipped during a retry?
3. **Inventory relay:** `services/inventory/src/main/java/com/orderflow/inventory/messaging/out/OutboxRelay.java` (dedicated session, lock, send-then-mark, poison handling) and `OutboxRelayRunner.java` (shutdown). Question: can two instances publish the same row in the normal case, and can a ghost leader publish after losing its session?
4. **Compare-and-set SQL for cancel and expiry races:** `services/order-orchestrator/internal/store/mutate.go` (`Mutate`, `ExpireNext` with `FOR UPDATE SKIP LOCKED`), `internal/store/orders.go` (`applyInTx`: `WHERE id AND status AND cancel_requested`), and `internal/cancel/race_test.go`. Question: is there an interleaving that produces two OrderCancelled events or a CANCELLED order still holding stock?
5. **DLQ paths:** `DeadLetterPublisher.java`, `consumer.go` (`deadLetter`), `EnvelopeParser.java` and `internal/consumer/envelope.go`. Question: are the original bytes preserved, are the headers the contract's, and is the "DLQ ack before source ack" order right?
6. **Kill hooks:** `FailAfterCommitHook.java`, `FailBetweenSendAndMarkHook.java` (test profile **and** property), `internal/consumer/testhook_on.go` / `testhook_off.go` (build tag), and the default-profile absence test `HookAbsentInDefaultProfileTest.java`. Question: could any hook be reached in production?
7. **Scenario tooling:** `scripts/lib/services.ps1` (PID-only kills), `scripts/lib/invariants.ps1` (are the invariants strict enough?) and `scripts/scenarios.ps1`.
