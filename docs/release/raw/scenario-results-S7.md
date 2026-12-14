| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |
|---|---|---|---|---|---|---|
| S7 | 1 | PASS | nothing (poison records injected at order 25) | dlq orders=1(NOT_JSON) inventory=1(ENVELOPE_INVALID) created=50 cancels=[200 x6, 409 x2] | 15 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS I6=PASS I7=PASS I8=PASS I9=PASS |

| Scenario | Run | I1 numbers | I2 numbers | I3 numbers | I4 numbers | I5 numbers |
|---|---|---|---|---|---|---|
| S7 | 1 | skus=5 violations=0 [initial/available+held: A=60/37+23 B=60/43+17 C=60/43+17 D=8/1+7 E=3/1+2] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=112 records=112 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=112 invalid=0 | orders=50 [reserved=33 rejected=11 cancelled=6] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=56 in inventory inbox=56; Inventory* events=56 in orchestrator inbox=56; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |