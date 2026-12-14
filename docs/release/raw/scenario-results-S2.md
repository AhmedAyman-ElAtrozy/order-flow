| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |
|---|---|---|---|---|---|---|
| S2 | 1 | PASS | orchestrator (pid, at order 20) | created=40 rejected-while-down=10 cancels=[200 x8] | 62 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS I6=PASS I7=PASS I8=PASS I9=PASS |

| Scenario | Run | I1 numbers | I2 numbers | I3 numbers | I4 numbers | I5 numbers |
|---|---|---|---|---|---|---|
| S2 | 1 | skus=5 violations=0 [initial/available+held: A=60/56+4 B=60/49+11 C=60/47+13 D=8/1+7 E=3/0+3] | orders=40 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=40 | unpublished orders=0 inventory=0 topic: outboxIds=94 records=94 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=94 invalid=0 | orders=40 [reserved=23 rejected=9 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=48 in inventory inbox=48; Inventory* events=46 in orchestrator inbox=46; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |