| Scenario | What | Result | Evidence |
|---|---|---|---|
| E2 | out of stock | PASS | status=REJECTED_OUT_OF_STOCK reason=OUT_OF_STOCK attempts=0 charges=0 stockB=1 |
| E4 | cancel after reserve, before payment | PASS | cancel=200 stock 100->97->100 reservation=RELEASED InventoryReleased=1 attempts=0 |
| E1 | happy path | PASS | status=CONFIRMED history=OrderCreated,InventoryReserved,PaymentInitiated,PaymentConfirmed reservation=COMMITTED stock 100->98 charges=1 |
| E3 | payment fails | PASS | status=CANCELLED/PAYMENT_FAILED reservation=RELEASED InventoryReleased=1 stock 98->98 charges=0 |
| E5 | cancel while pending, then success | PASS | cancel=202 listedWhilePending=True status=CONFIRMED exceptions=[CANCEL_AFTER_CHARGE] reservation=COMMITTED stock 98->97 charges=1 OrderCancelled=0 |
| E6 | cancel while unknown, then reconciled FAILED | PASS | cancel=202 status=CANCELLED/PAYMENT_FAILED reservation=RELEASED InventoryReleased=1 stock 97->97 charges=0 |
| E7 | timeout then late success | PASS | wentUnknown=True confirmedByReconcilerAfter=14s reservation=COMMITTED charges=1 OrderConfirmed=1 |
| E8 | duplicate, forged and stale callbacks | PASS | duplicate=200 forged=401 stale=401 inbox 1->1 PaymentConfirmed rows=1 OrderConfirmed=1 |
| E9 | Orchestrator killed after the INITIATING commit | PASS | exited=True afterCrash=INITIATING/PAYMENT_PENDING adapterPostsBeforeRestart=0 status=CONFIRMED POSTs=1 attemptIds=1 sameAttempt=True payments=1 charges=1 |
| E10 | adapter killed with undelivered callbacks | PASS | callback before kill=PENDING/tries 0 orderWhileDown=PAYMENT_PENDING:True after restart=DELIVERED status=CONFIRMED inbox=1 charges=1 OrderConfirmed=1 |
| E11 | broker restart mid-flow | PASS | freeAtStart=3401 MB; 5 orders: statuses=CONFIRMED,CONFIRMED,CONFIRMED,CONFIRMED,CONFIRMED reservations=COMMITTED,COMMITTED,COMMITTED,COMMITTED,COMMITTED charges=1,1,1,1,1 |
| INV | invariants I1-I8 over the whole run | PASS | I1=PASS I2=PASS I3=PASS I4=PASS I5=PASS I6=PASS I7=PASS I8=PASS I9=PASS |

| Invariant | Rule | Numbers |
|---|---|---|
| I1 | I1 stock conserved | skus=2 violations=0 [initial/available+held: A=100/89+11 B=1/1+0] |
| I2 | I2 one reservation, one answer per order | orders=14 multiReservation=0(UNIQUE,sanity) multiAnswer=0 answers=14 |
| I3 | I3 outboxes drained, topic = outbox, valid envelopes | unpublished orders=0 inventory=0 topic: outboxIds=44 records=44 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0 envelopes=44 invalid=0 |
| I4 | I4 state = history = reservation | orders=14 [reserved=0 rejected=1 cancelled=3] violations: lastHistory=0 createdRows=0 multiCancel=0 pending=0 reservedNoRes=0 rejectedNoTomb=0 cancelledHolding=0 releasedRows=0 |
| I5 | I5 inbox = distinct events handled | Order* events=27 in inventory inbox=27; Inventory* events=17 in orchestrator inbox=17; dup inbox ids (PK,sanity) inventory=0 orchestrator=0 |
| I6 | I6 confirmed = one confirmed attempt + one charge + committed | confirmed=10 violations: attemptNotOneConfirmed=0 chargesNotOne=0 reservationNotCommitted=0 |
| I7 | I7 no charge without a confirmed order | violations: cancelledWithCharge=0 chargeNotConfirmed=0; listed (charged, outcome still open)=0 |
| I8 | I8 attempts final, none INITIATING, delivered callbacks received | attempts=12 delivered callbacks=2 violations: openAttemptOnFinalOrder=0 initiating=0 deliveredNotInInbox=0 dupInboxIds(PK,sanity)=0 |
| I9 | I9 final orders with a RESERVED reservation and an unreplayed DLQ record (warning) | warnings=0 finalWithReserved=0 unreplayedDlqKeys=26 |

Run prefix: `SKU-E2E-BFB4-`