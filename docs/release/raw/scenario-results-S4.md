| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |
|---|---|---|---|---|---|---|
| S4 | 1 | PASS | inventory consumer + orchestrator consumer (hooks: halt after DB commit, before offset commit) | haltedInventory=True haltedOrchestrator=True redeliveredDuplicates: inventory=3 orchestrator=1 created=46 cancels=[200 x8] | 63 | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS I6=PASS I7=PASS I8=PASS I9=PASS |

| Scenario | Run | I1 numbers | I2 numbers | I3 numbers | I4 numbers | I5 numbers |
|---|---|---|---|---|---|---|
| S4 | 1 | skus=5 violations=0 [initial/available+held: A=60/41+19 B=60/44+16 C=60/41+19 D=8/2+6 E=3/0+3] | orders=46 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=46 | unpublished orders=0 inventory=0 topic: outboxIds=105 records=105 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=105 invalid=0 | orders=46 [reserved=31 rejected=7 cancelled=8] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 | Order* events=54 in inventory inbox=54; Inventory* events=51 in orchestrator inbox=51; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |