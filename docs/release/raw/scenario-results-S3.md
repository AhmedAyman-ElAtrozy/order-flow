| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |
|---|---|---|---|---|---|---|
| S3 | 1 | PASS | inventory relay (hook: halt between send and mark) | halted=True eventsSentTwice=1 created=50 cancels=[200 x8] | 55 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS I6=PASS I7=PASS I8=PASS I9=PASS |

| Scenario | Run | I1 numbers | I2 numbers | I3 numbers | I4 numbers | I5 numbers |
|---|---|---|---|---|---|---|
| S3 | 1 | skus=5 violations=0 [initial/available+held: A=60/45+15 B=60/47+13 C=60/48+12 D=8/1+7 E=3/3+0] | orders=50 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=50 | unpublished orders=0 inventory=0 topic: outboxIds=116 records=117 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=116 invalid=0 | orders=50 [reserved=26 rejected=16 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=58 in inventory inbox=58; Inventory* events=58 in orchestrator inbox=58; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |