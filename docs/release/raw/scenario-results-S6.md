| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |
|---|---|---|---|---|---|---|
| S6 | 1 | PASS | both consumer groups reset to earliest (services stopped, then restarted) | recordsReplayed=762 snapshotUnchanged=True earlierRunsStillPass=True(1) | 16 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS I6=PASS I7=PASS I8=PASS I9=PASS |

| Scenario | Run | I1 numbers | I2 numbers | I3 numbers | I4 numbers | I5 numbers |
|---|---|---|---|---|---|---|
| S6 | 1 | skus=5 violations=0 [initial/available+held: A=60/46+14 B=60/44+16 C=60/50+10 D=8/0+8 E=3/0+3] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=112 records=112 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=112 invalid=0 | orders=50 [reserved=24 rejected=19 cancelled=7] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=57 in inventory inbox=57; Inventory* events=55 in orchestrator inbox=55; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |