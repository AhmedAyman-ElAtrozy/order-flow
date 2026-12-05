# Week 3 review: Kafka end to end, expiry and cancel, restart/replay (Gate #2)

Covers Tasks 13 to 18. Status as of 2026-12-03 (updated after Gate #2). Decisions are in [docs/decisions.md](../decisions.md) (ADR-030 to ADR-035).

## What was built

| Task | PR | What |
|---|---|---|
| 13 Inventory consumer | #14 | spring-kafka listener for `orderflow.orders.v1`. Manual ack **after** the handler commit; structural validation in Java (tolerant reader); synchronous DLQ with the contract headers; unknown types skipped with no inbox row; endless exponential back-off for transient errors (a `defaultFalse` bug was found and fixed with a regression assertion); test-profile `fail-after-commit` hook |
| 14 Inventory relay | #15 | Java mirror of the Go relay: advisory-lock leader on a dedicated non-pooled session, seq order, synchronous send then mark. Poison rows are never skipped but are reported (ERROR log, `inventory.outbox.poison_total`, `inventory.outbox.oldest_unpublished_age_seconds`). Test-profile `fail-between-send-and-mark` hook. Go `occurredAt` comment fixed |
| 15 Saga: inventory result | #16 | Go consumer for `orderflow.inventory.v1`. One transaction (inbox, `FOR UPDATE`, pure saga, guarded compare-and-set, history, outbox), then the offset commit; DLQ; crash hook only in `-tags testhooks` builds; `demo-saga`. First end-to-end through Kafka in 0.4 s |
| 16 Expiry and cancel | #17 | Expiry worker (`FOR UPDATE SKIP LOCKED`, one transaction per order, database clock); the real cancel (200 / 202 deferred / 409 / 404); the temporary 501 removed everywhere; 50-run races against the consumer and against expiry |
| 17 Confirm and release | #18 | Inventory routes OrderCancelled (release) and OrderConfirmed (commit); the Orchestrator records InventoryReleased as a CANCELLED → CANCELLED history row (contract change approved); a validated event publisher; `demo-confirm-release` |
| 18 Restart/replay | #19, plus the Gate #2 follow-up PR | `kill-restart.ps1` (PID files under `.run/`), `check-invariants.ps1` (I1–I5, with a self-test), `scenarios.ps1` (S1–S8 plus S3b; 3 runs per scenario by default, the true final counts are in Scenarios below), the Orchestrator relay crash hook (testhooks build only), the gateway pool fix (F6), this review |

## Scenarios

**19 of 20 runs PASS.** True run counts per scenario (every row below is from the final code): S1 3, S2 3, S3 3, S3b 3, S4 3, S5 1, S6 1, S7 1, S8 2.

Which code each run used: the service code is the same for every row (last service change `06fedde`, the gateway pool fix; the orchestrator is the `-tags testhooks` build of that code). Only the scenario runner differs: S1, S2, S3 and S3b ran 3 times each in one invocation at runner `088c9d9`; S4 (3 runs) and S5 run 1 ran one run per invocation at runner `babdfb4` (a hook that does not fire fails the run; per-run logs); S5 was not repeated because the machine ran short of memory, and S6, S7 and S8 ran once each, followed by the invariant self-test, at runner `9f2f350` (2.5 GB free-memory floor), as agreed: one run per scenario unless it fails. Services were stopped by PID file and dangling images pruned between scenarios. All five invariants run after every run; I3 includes the topic-vs-outbox check. A hook that does not halt its service within the wait fails the run ("hook did not fire within N s"); every process's log of a run is kept under .run/logs/<scenario>-run<N>/. Earlier evidence NOT counted in this table: S3b 3/3 and one S8 trial before the final matrix, and the 3-run matrix on the pre-Gate-#2 code (PR #19).

What each scenario does:

| Scenario | Fault | What must be seen |
|---|---|---|
| S1 | Inventory killed by PID at order 20, restarted at 40 | nothing lost, invariants hold |
| S2 | Orchestrator killed by PID at order 20, restarted at 30 | orders refused while down, in-flight results applied after restart |
| S3 | Inventory relay halts between broker ack and mark (hook) | `halted=True`, one Inventory event on the topic twice, absorbed by the Orchestrator inbox; FAIL without the halt |
| S3b | **Orchestrator** relay halts between broker ack and `published_at` (testhooks build) | `halted=True`, one OrderCreated on `orderflow.orders.v1` twice, Inventory skips the copy (no second reservation, I1 holds); FAIL otherwise |
| S4 | both consumers halt between DB commit and offset commit (hooks) | `haltedInventory=True haltedOrchestrator=True`, redelivered records skipped by the inboxes; FAIL without both halts |
| S5 | `docker compose restart kafka` at order 25 | services reconnect on their own |
| S6 | both groups reset to earliest while idle | thousands of records replayed, scenario-data digest unchanged |
| S7 | a poison record on each topic | one DLQ record per topic, everything else completes |
| S8 | **Postgres stopped at order 25, started at order 30**, real events re-sent while it is down | same PIDs for all three services, both relays step down and become leader again, both consumers retry without committing and then skip the re-sent copy; FAIL otherwise |

| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |
|---|---|---|---|---|---|---|
| S1 | 1 | PASS | inventory (pid, at order 20) | created=50 cancels=[200 x8] | 58 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S1 | 2 | PASS | inventory (pid, at order 20) | created=50 cancels=[200 x8] | 54 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S1 | 3 | PASS | inventory (pid, at order 20) | created=50 cancels=[200 x8] | 55 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S2 | 1 | PASS | orchestrator (pid, at order 20) | created=40 rejected-while-down=10 cancels=[200 x8] | 64 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S2 | 2 | PASS | orchestrator (pid, at order 20) | created=40 rejected-while-down=10 cancels=[200 x8] | 64 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S2 | 3 | PASS | orchestrator (pid, at order 20) | created=40 rejected-while-down=10 cancels=[200 x7, 409 x1] | 63 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S3 | 1 | PASS | inventory relay (hook: halt between send and mark) | halted=True eventsSentTwice=1 created=50 cancels=[200 x8] | 54 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S3 | 2 | PASS | inventory relay (hook: halt between send and mark) | halted=True eventsSentTwice=1 created=50 cancels=[200 x6, 409 x2] | 55 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S3 | 3 | PASS | inventory relay (hook: halt between send and mark) | halted=True eventsSentTwice=1 created=50 cancels=[200 x6, 409 x2] | 55 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S3b | 1 | PASS | orchestrator relay (hook: halt between broker ack and published_at) | halted=True orderCreatedOnTopicTwice=1 inventoryDuplicateSkipped=1 created=42 refusedWhileDown=8 cancels=[200 x8] | 108 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S3b | 2 | PASS | orchestrator relay (hook: halt between broker ack and published_at) | halted=True orderCreatedOnTopicTwice=1 inventoryDuplicateSkipped=1 created=43 refusedWhileDown=7 cancels=[200 x8] | 110 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S3b | 3 | PASS | orchestrator relay (hook: halt between broker ack and published_at) | halted=True orderCreatedOnTopicTwice=1 inventoryDuplicateSkipped=1 created=42 refusedWhileDown=8 cancels=[200 x8] | 108 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S4 | 1 | PASS | inventory consumer + orchestrator consumer (hooks: halt after DB commit, before offset commit) | haltedInventory=True haltedOrchestrator=True redeliveredDuplicates: inventory=2 orchestrator=1 created=47 cancels=[200 x8] | 65 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S4 | 2 | PASS | inventory consumer + orchestrator consumer (hooks: halt after DB commit, before offset commit) | haltedInventory=True haltedOrchestrator=True redeliveredDuplicates: inventory=3 orchestrator=1 created=46 cancels=[200 x8] | 59 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S4 | 3 | PASS | inventory consumer + orchestrator consumer (hooks: halt after DB commit, before offset commit) | haltedInventory=True haltedOrchestrator=True redeliveredDuplicates: inventory=3 orchestrator=1 created=46 cancels=[200 x8] | 60 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S5 | 1 | PASS | kafka container (docker compose restart, at order 25) | created=50 cancels=[200 x8] | 43 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S6 | 1 | PASS | both consumer groups reset to earliest (services stopped, then restarted) | recordsReplayed=8898 snapshotUnchanged=True earlierRunsStillPass=True(1) | 26 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S7 | 1 | PASS | nothing (poison records injected at order 25) | dlq orders=1(NOT_JSON) inventory=1(ENVELOPE_INVALID) created=50 cancels=[200 x8] | 15 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S8 | 1 | FAIL | postgres container (stop at order 25, start at order 30; services NOT restarted) | samePids=True dbDownS=10 invStepDown=11 invLeader=1 orchStepDown=11 orchLeader=1 invRetry=0 orchRetry=0 invDupSkip=1 orchDupSkip=0 created=24 refusedWhileDown=26 cancels=[200 x8] | 23 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |
| S8 | 2 | PASS | postgres container (stop at order 25, start at order 30; services NOT restarted) | samePids=True dbDownS=10 invStepDown=11 invLeader=1 orchStepDown=11 orchLeader=1 invRetry=2 orchRetry=4 invDupSkip=1 orchDupSkip=1 created=37 refusedWhileDown=13 cancels=[200 x7, 409 x1] | 22 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS |

Invariant numbers per run:

| Scenario | Run | I1 numbers | I2 numbers | I3 numbers | I4 numbers | I5 numbers |
|---|---|---|---|---|---|---|
| S1 | 1 | skus=5 violations=0 [initial/available+held: A=60/33+27 B=60/30+30 C=60/58+2 D=8/3+5 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=114 records=114 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=114 invalid=0 | orders=50 [reserved=31 rejected=11 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=56 in orchestrator inbox=56; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S1 | 2 | skus=5 violations=0 [initial/available+held: A=60/38+22 B=60/52+8 C=60/45+15 D=8/3+5 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=114 records=114 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=114 invalid=0 | orders=50 [reserved=31 rejected=11 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=56 in orchestrator inbox=56; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S1 | 3 | skus=5 violations=0 [initial/available+held: A=60/47+13 B=60/45+15 C=60/42+18 D=8/1+7 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=115 records=116 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=115 invalid=0 | orders=50 [reserved=32 rejected=10 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=57 in orchestrator inbox=57; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S2 | 1 | skus=5 violations=0 [initial/available+held: A=60/45+15 B=60/48+12 C=60/49+11 D=8/4+4 E=3/1+2] | orders=40 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=40 | unpublished orders=0 inventory=0 topic: outboxIds=93 records=93 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=93 invalid=0 | orders=40 [reserved=26 rejected=6 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=48 in inventory inbox=48; Inventory* events=45 in orchestrator inbox=45; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S2 | 2 | skus=5 violations=0 [initial/available+held: A=60/44+16 B=60/44+16 C=60/48+12 D=8/4+4 E=3/3+0] | orders=40 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=40 | unpublished orders=0 inventory=0 topic: outboxIds=94 records=94 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=94 invalid=0 | orders=40 [reserved=26 rejected=6 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=48 in inventory inbox=48; Inventory* events=46 in orchestrator inbox=46; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S2 | 3 | skus=5 violations=0 [initial/available+held: A=60/57+3 B=60/47+13 C=60/47+13 D=8/4+4 E=3/2+1] | orders=40 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=40 | unpublished orders=0 inventory=0 topic: outboxIds=94 records=94 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=94 invalid=0 | orders=40 [reserved=16 rejected=17 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=47 in inventory inbox=47; Inventory* events=47 in orchestrator inbox=47; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S3 | 1 | skus=5 violations=0 [initial/available+held: A=60/37+23 B=60/47+13 C=60/42+18 D=8/4+4 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=114 records=115 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=114 invalid=0 | orders=50 [reserved=32 rejected=10 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=56 in orchestrator inbox=56; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S3 | 2 | skus=5 violations=0 [initial/available+held: A=60/43+17 B=60/51+9 C=60/47+13 D=8/0+8 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=112 records=113 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=112 invalid=0 | orders=50 [reserved=28 rejected=16 cancelled=6] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=56 in inventory inbox=56; Inventory* events=56 in orchestrator inbox=56; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S3 | 3 | skus=5 violations=0 [initial/available+held: A=60/37+23 B=60/48+12 C=60/37+23 D=8/3+5 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=112 records=113 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=112 invalid=0 | orders=50 [reserved=32 rejected=12 cancelled=6] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=56 in inventory inbox=56; Inventory* events=56 in orchestrator inbox=56; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S3b | 1 | skus=5 violations=0 [initial/available+held: A=60/54+6 B=60/45+15 C=60/51+9 D=8/1+7 E=3/0+3] | orders=42 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=42 | unpublished orders=0 inventory=0 topic: outboxIds=97 records=98 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=97 invalid=0 | orders=42 [reserved=26 rejected=8 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=50 in inventory inbox=50; Inventory* events=47 in orchestrator inbox=47; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S3b | 2 | skus=5 violations=0 [initial/available+held: A=60/47+13 B=60/53+7 C=60/45+15 D=8/2+6 E=3/0+3] | orders=43 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=43 | unpublished orders=0 inventory=0 topic: outboxIds=101 records=102 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=101 invalid=0 | orders=43 [reserved=28 rejected=7 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=51 in inventory inbox=51; Inventory* events=50 in orchestrator inbox=50; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S3b | 3 | skus=5 violations=0 [initial/available+held: A=60/43+17 B=60/45+15 C=60/51+9 D=8/0+8 E=3/2+1] | orders=42 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=42 | unpublished orders=0 inventory=0 topic: outboxIds=96 records=97 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=96 invalid=0 | orders=42 [reserved=26 rejected=8 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=50 in inventory inbox=50; Inventory* events=46 in orchestrator inbox=46; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S4 | 1 | skus=5 violations=0 [initial/available+held: A=60/42+18 B=60/49+11 C=60/41+19 D=8/5+3 E=3/0+3] | orders=47 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=47 | unpublished orders=0 inventory=0 topic: outboxIds=108 records=108 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=108 invalid=0 | orders=47 [reserved=27 rejected=12 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=55 in inventory inbox=55; Inventory* events=53 in orchestrator inbox=53; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S4 | 2 | skus=5 violations=0 [initial/available+held: A=60/47+13 B=60/48+12 C=60/45+15 D=8/0+8 E=3/0+3] | orders=46 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=46 | unpublished orders=0 inventory=0 topic: outboxIds=107 records=107 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=107 invalid=0 | orders=46 [reserved=26 rejected=12 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=54 in inventory inbox=54; Inventory* events=53 in orchestrator inbox=53; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S4 | 3 | skus=5 violations=0 [initial/available+held: A=60/47+13 B=60/50+10 C=60/48+12 D=8/0+8 E=3/0+3] | orders=46 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=46 | unpublished orders=0 inventory=0 topic: outboxIds=105 records=105 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=105 invalid=0 | orders=46 [reserved=25 rejected=13 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=54 in inventory inbox=54; Inventory* events=51 in orchestrator inbox=51; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S5 | 1 | skus=5 violations=0 [initial/available+held: A=60/45+15 B=60/47+13 C=60/37+23 D=8/0+8 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=114 records=114 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=114 invalid=0 | orders=50 [reserved=33 rejected=9 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=56 in orchestrator inbox=56; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S6 | 1 | skus=5 violations=0 [initial/available+held: A=60/42+18 B=60/43+17 C=60/32+28 D=8/5+3 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=116 records=116 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=116 invalid=0 | orders=50 [reserved=37 rejected=5 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=58 in orchestrator inbox=58; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S7 | 1 | skus=5 violations=0 [initial/available+held: A=60/42+18 B=60/46+14 C=60/52+8 D=8/3+5 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=114 records=114 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=114 invalid=0 | orders=50 [reserved=25 rejected=17 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=56 in orchestrator inbox=56; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S8 | 1 | skus=5 violations=0 [initial/available+held: A=60/56+4 B=60/52+8 C=60/51+9 D=8/8+0 E=3/0+3] | orders=24 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=24 | unpublished orders=0 inventory=0 topic: outboxIds=61 records=62 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=61 invalid=0 | orders=24 [reserved=14 rejected=2 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=32 in inventory inbox=32; Inventory* events=29 in orchestrator inbox=29; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| S8 | 2 | skus=5 violations=0 [initial/available+held: A=60/44+16 B=60/55+5 C=60/38+22 D=8/5+3 E=3/0+3] | orders=37 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=37 | unpublished orders=0 inventory=0 topic: outboxIds=87 records=89 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=2 envelopes=87 invalid=0 | orders=37 [reserved=24 rejected=6 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=44 in inventory inbox=44; Inventory* events=43 in orchestrator inbox=43; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |

Container memory measured before the heaviest scenarios:

- Before S6 (`docker stats --no-stream`): orderflow-postgres-1: 31.46MiB / 7.682GiB (0.40%); orderflow-kafka-1: 1.097GiB / 7.682GiB (14.29%)
- Before S8 (`docker stats --no-stream`): orderflow-postgres-1: 31.66MiB / 7.682GiB (0.40%); orderflow-kafka-1: 1.13GiB / 7.682GiB (14.71%)

Invariant self-test after S8 (on run prefix `SKU-S8R2-3032-`): **SELF-TEST UNKNOWN**. Each step tampers with the run's data and requires the named check to fail, then restores it:

```
    [PASS] +1 phantom unit on SKU-S8R2-3032-A is caught by I1 (failing: I1)
    [PASS] a silently cancelled order still holding stock is caught by I4 (failing: I4)
    [PASS] an outbox event_id that is not on the topic (and its ghost on the topic) is caught by I3 (failing: I3,I5)
    [PASS] data restored, all invariants pass again
SELF-TEST: PASS
```

## Invariants (checked after every run, per run)

| Id | Rule | How |
|---|---|---|
| I1 | For every SKU: initial = available + quantity held in RESERVED or COMMITTED reservations | `inventory.stock` and `reservation_items` against the seeded values (`.run\initial-<prefix>.json`) |
| I2 | At most one reservation and at most one InventoryReserved/Rejected per order | `reservations` (also `UNIQUE(order_id)`) and the inventory outbox |
| I3 | Both outboxes have no unpublished rows when idle (global). **Topic = outbox** for the run's orders: (a) every outbox `event_id` is on its topic at least once, (b) every `event_id` on the topics under the run's keys exists in an outbox (no ghosts), (c) ids on a topic more than once are counted (allowed, report only). Every event of the run validates against contracts/ | SQL; both topics read from the beginning with `kafka-console-consumer` (key = orderId); `validate-contracts.mjs --event` on every payload |
| I4 | status = last history row; exactly one OrderCreated row; at most one OrderCancelled; no PENDING when idle; STOCK_RESERVED ⇔ RESERVED; REJECTED_OUT_OF_STOCK ⇔ REJECTED tombstone; CANCELLED never holds a RESERVED or COMMITTED reservation; RELEASED ⇔ exactly one InventoryReleased history row | one SQL pass over every order of the run |
| I5 | Every Order* event of the run is in the Inventory inbox once, and every Inventory* event is in the Orchestrator inbox once; no inbox eventId twice | joins of each outbox with the other service's `processed_events` |

The invariants read both schemas as the Postgres admin. This is a test tool; services still never read each other's tables (ADR-035).

**Which checks can actually fail (honest list, Gate #2).** Three counters are guaranteed by a database constraint. They can never be non-zero, so they're printed as "sanity" and are not evidence:

| Counter | Why it can't fail |
|---|---|
| I2 `multiReservation` | `reservations.order_id` is UNIQUE |
| I5 duplicate inbox ids | `processed_events.event_id` is the PRIMARY KEY in both services |
| old I3 "duplicate eventIds in an outbox" | `outbox.event_id` is UNIQUE in both; **removed** and replaced by the topic-vs-outbox check |

Everything else is a real check that a bug could break:
- **I1:** stock arithmetic against the seeded values.
- **I2 `multiAnswer`:** answers have no UNIQUE constraint.
- **I3:** unpublished rows, topic-vs-outbox (a)/(b), and envelope validity.
- **I4:** all of it.
- **I5 coverage:** every event of one service is in the other's inbox.

The self-test (`check-invariants.ps1 -SelfTest`) proves I1, I3 and I4 can fail: it plants a phantom stock unit, flips an order to CANCELLED behind the system's back, and renames one published outbox `event_id`. Each tamper must make its invariant FAIL, and everything must PASS again after the restore.

## Findings fixed in this task

The first matrix (S1–S7) found no defect in the services. Gate #2 added S3b and S8, and **S8 found one real service defect (F6: the gateway crashed on a Postgres restart)**. It is fixed with a regression test. Every other finding was in the test tooling or hooks, and three of them (F1, F3, F7) would have produced false results. They are listed because a reviewer should know what was wrong before trusting the numbers.

| # | Where | What was wrong | Fix and regression guard |
|---|---|---|---|
| F1 | `scripts/lib/services.ps1` `Invoke-AdminSql` | PowerShell unwraps a ONE-row result into a string, so `(...)[0]` returned its **first character**. I2–I5 and the idle check read garbage (`orders=5` for 50 orders). The idle check then effectively tested only the PENDING count | `return , @(...)` keeps it an array. Regression guard: `check-invariants.ps1 -SelfTest` (a phantom stock unit must FAIL I1, a tampered order must FAIL I4, then PASS after restore). Run on `SKU-S7R3-7FC6-`: SELF-TEST PASS |
| F2 | scenario helpers | Under PS 5.1 with `ErrorActionPreference=Stop`, native **stderr** (the console consumer's normal timeout line, Docker's restart progress) became a terminating error. S3, S5 and S7 aborted on the first matrix pass, after the fault had been injected | Native calls run with `ErrorActionPreference=Continue`, and the exit code decides. S3, S5 and S7 were re-run 3× each: all PASS |
| F3 | `scripts/scenarios.ps1` S6 | **Hollow pass:** after a kill, the consumer group still had members until the session timeout (~45 s), so `--reset-offsets` was refused, nothing replayed (`recordsReplayed=0`), and the snapshot trivially matched | Wait until the group is `Empty`, reset, and **fail unless both groups now have lag > 0**. Re-run: 4,413 / 4,529 / 4,643 records replayed, snapshot unchanged |
| F4 | Task 13, `KafkaErrorConfig` (fixed in PR #14) | `defaultFalse(true)` made every exception non-retryable: no back-off, attempt counter stuck at 1 | `setClassifications(Map.of(), true)`, and the outage test asserts attempts 1,2,3,4 with growing gaps |
| F5 | Task 14, `FailBetweenSendAndMarkHook` (fixed in PR #15) | The hook fired on about 246 backlog rows, so the first relay test timed out | The hook only targets rows written after it was created (`seq > max(seq)` at start) |
| **F6** | **Gateway** `services/api-identity/src/common/database.ts` (found by the new S8, **a real service defect**) | The `pg` Pool had no `'error'` listener. A Postgres restart terminates the pool's idle connections ("terminating connection due to administrator command"); pg emits that on the Pool, and Node treats an unhandled `'error'` event as fatal, so **the gateway process died**. The first S8 trial showed all 8 cancels returning no response | `pool.on('error', …)` logs `db_idle_client_error` and keeps running; the pool has already dropped that client and the next query opens a fresh one. Regression test `test/database-resilience.e2e.spec.ts` terminates an idle backend on the real Postgres and requires the listener, the handled error and a working next query. It FAILs without the fix (`listenerCount('error')` = 0). S8 now also requires the gateway's PID to be unchanged |
| F7 | `scripts/scenarios.ps1` S3b counter | `@(Invoke-AdminSql …)` nested the returned array, so the per-id topic count saw one "id" made of all ids and reported `orderCreatedOnTopicTwice=0` while I3 already counted the duplicate | Use the returned array directly (same family as F1); the self-test lookups fixed the same way |
| F8 | `scripts/scenarios.ps1` run prefix | `S3b` put a lowercase letter into the SKU, and the stock API rejected it (400) | Prefix uses the upper-cased scenario name (`SKU-S3BR1-…`) |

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
- **`go test -race`** can't run on this Windows machine (no cgo toolchain), so it ran in a Linux container: `golang:1.26` (Go 1.26.11) on the compose network `orderflow-net`, with the repo mounted read-only and the same env vars as `dev.ps1 test` (database at `postgres:5432`, Kafka at `kafka:19092`, `ORDERFLOW_INTEGRATION=require`). Result: **every package passes and there are 0 `DATA RACE` reports.** The first pass failed 3 tests in `relay` and `store` only because the image has no `node` for contract validation. Re-run with `nodejs` installed in the container: both packages pass under `-race`, 0 races.
- S8 restarts Postgres as `docker compose stop postgres` … `docker compose start postgres` (what `restart` does), so the outage lasts long enough to prove the consumer path. A plain `docker compose restart postgres` was also tried: the services recovered, but nothing was in flight, so it proved no consumer retry (that trial found F6).
- The Orchestrator binary used by the scenarios is a `-tags testhooks` build (hook off unless its env var is set). Production builds have no hook.

## Risks

| Risk | Impact | Mitigation |
|---|---|---|
| A poison relay row blocks its whole relay (ordering over liveness) | No inventory events at all until fixed | ERROR log, poison counter, age gauge: alert on `oldest_unpublished_age_seconds` |
| A replay re-dead-letters old poison records | Duplicate DLQ copies | Harmless by design (ADR-012); DLQ readers dedupe by `x-original-*` |
| Events consumed by the "not routed yet" branches during Tasks 13–16 (OrderCancelled, InventoryReleased) | Those releases and history rows were missed until a replay | Done in S6: the first replay caught them up. No inbox row had been written, so the replay processed them |
| `BlockRebalanceOnPoll` with a long database outage | Rebalances wait; a second Orchestrator instance would be slow to get partitions | Single instance today; per-partition workers later |
| Kill tests use hooks at fixed points | A crash at another instant is not exercised | S1, S2, S5 and S8 add unhooked kills and broker/database restarts at arbitrary points in the burst |
| **A stuck record or a poison outbox row blocks its partition, or the whole relay** (ordering is chosen over liveness) | A consumer retrying a record forever holds its partition; a poison Inventory outbox row stops every later inventory event | Today only ERROR logs and metrics (`inventory.outbox.poison_total`, `oldest_unpublished_age_seconds`). **Alerting is planned for Tasks 28 and 32** |
| **Inbox retention must never be shorter than topic retention** | Replay safety (S6) depends on every replayable event still being in `processed_events`. If inbox rows were pruned earlier than the topic, a replay would apply old events again | No inbox pruning exists today. Any future cleanup job must keep inbox rows at least as long as the topic's retention |
| **An OrderCreated that went to the DLQ leaves its order PENDING until expiry** | Inventory never answers, so the customer waits up to 15 minutes before the order is CANCELLED (EXPIRED) | Expiry guarantees an end state; DLQ monitoring and replay tooling are open questions (see below) |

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
6. **Kill hooks:** `FailAfterCommitHook.java`, `FailBetweenSendAndMarkHook.java` (test profile **and** property), `internal/consumer/testhook_on.go` / `testhook_off.go` and `internal/relay/testhook_on.go` / `testhook_off.go` (build tag; `TestNormalBuildHasNoCrashHooks`), and the default-profile absence test `HookAbsentInDefaultProfileTest.java`. Question: could any hook be reached in production?
7. **Scenario tooling:** `scripts/lib/services.ps1` (PID-only kills), `scripts/lib/invariants.ps1` (are the invariants strict enough?) and `scripts/scenarios.ps1`.
