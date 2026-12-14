| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |
|---|---|---|---|---|---|---|
| S3b | 1 | PASS | orchestrator relay (hook: halt between broker ack and published_at) | halted=True orderCreatedOnTopicTwice=1 inventoryDuplicateSkipped=1 created=42 refusedWhileDown=8 cancels=[200 x8] | 110 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS I6=PASS I7=PASS I8=PASS I9=PASS |

| Scenario | Run | I1 numbers | I2 numbers | I3 numbers | I4 numbers | I5 numbers |
|---|---|---|---|---|---|---|
| S3b | 1 | skus=5 violations=0 [initial/available+held: A=60/43+17 B=60/51+9 C=60/42+18 D=8/3+5 E=3/0+3] | orders=42 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=42 | unpublished orders=0 inventory=0 topic: outboxIds=97 records=98 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=1 envelopes=97 invalid=0 | orders=42 [reserved=24 rejected=10 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=50 in inventory inbox=50; Inventory* events=47 in orchestrator inbox=47; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |