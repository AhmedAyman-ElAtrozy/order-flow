| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |
|---|---|---|---|---|---|---|
| S1 | 1 | PASS | inventory (pid, at order 20) | created=50 cancels=[200 x8] | 55 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS I6=PASS I7=PASS I8=PASS I9=PASS |

| Scenario | Run | I1 numbers | I2 numbers | I3 numbers | I4 numbers | I5 numbers |
|---|---|---|---|---|---|---|
| S1 | 1 | skus=5 violations=0 [initial/available+held: A=60/47+13 B=60/44+16 C=60/43+17 D=8/0+8 E=3/1+2] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=115 records=115 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=115 invalid=0 | orders=50 [reserved=29 rejected=13 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=57 in orchestrator inbox=57; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |