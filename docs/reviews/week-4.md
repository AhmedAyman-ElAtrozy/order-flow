# Week 4 review: payments end to end (adapter, initiation, signed callbacks, reconciliation, deferred cancel)

Covers Step 0 (the Gate #2 follow-up) and Tasks 19 to 24. Status as of 2026-12-05. Decisions are in [docs/decisions.md](../decisions.md) (ADR-036 to ADR-040; the ADR-035 addendum for Step 0).

## What was built

| Task | PR | What |
|---|---|---|
| Step 0: Gate #2 fixes | #20 (`4d8ec9e`) | S3b (Orchestrator relay crash), S8 (Postgres restart), I3 topic-vs-outbox, the gateway pool-error **production fix** with its regression test, runner robustness (hook timeouts fail the run, per-run logs, 2.5 GB floor, wait for consumer partitions). Final Week 3 matrix: 19 of 20 runs PASS; S8 run 1 FAILED for a test-harness reason (F9), fixed and re-run PASS |
| 19 Payment Adapter | #21 (`e32af2e`) | `services/payment-adapter` (plain JavaScript, Express 5.2.1, pg, pino): `POST /payments` idempotent by attemptId (`INSERT ... ON CONFLICT DO NOTHING`, a `charges` ledger with at most one row per attempt), read-only `GET`, constant-time service token, deterministic scenarios (override, then amount, then default), a durable delayed-outcome worker, and a flag-gated test API |
| 20 Payment initiation | #22 (`8cf47da`) | `payment_attempts` (one per order). The initiator commits INITIATING + PaymentInitiated **before** the HTTP call, then stores the answer in a new transaction. Timeouts, 5xx and 4xx are UNKNOWN, never FAILED. A stuck INITIATING attempt is resumed with the **same** attemptId. A testhooks crash hook. The faked OrderConfirmed was removed from the demo |
| 21 Signed callbacks | #23 (`a4d8205`) | Adapter: durable callback rows in the outcome's transaction, a claiming dispatcher with a fresh timestamp per try, DEAD on 400/401, retries forever with back-off. Orchestrator: raw-body HMAC (constant time), 5-minute skew both ways, `callback_inbox` first, one shared outcome path (`settleInTx`). Contradictions are flagged and never flipped |
| 22 Reconciliation | #24 (`1ed63c0`) | A GET-only reconciler (its interface has no `Create`): UNKNOWN and overdue PENDING attempts, back-off capped at 5 min and at most 30 checks per hour, 404 → re-POST with the same attemptId. `POST /admin/orders/{id}/reconcile` |
| 23 Deferred cancel | #25 (`0428f17`) | An exhaustive model test (299,592 sequences) proving no release while a charge may succeed; `GET /admin/exceptions` with five kinds; the `TIMEOUT_FAILED` adapter scenario; an **adapter crash fix** (a checked-out pg client) with a regression test |
| 24 End to end | this PR (**not merged**) | `scripts/e2e.ps1` (E1–E11 across the four services, real logins, PASS/FAIL per scenario, stops what it started), I6–I8 in `scripts/lib/invariants.ps1` with self-test tampers, `scripts/demo-e2e.ps1`, this document |

## Scenarios (scripts/e2e.ps1, each once)

Full run on 2026-12-05, run prefix `SKU-E2E-EDBC-` (SKU A = 100 units, B = 1 unit). Services: Inventory jar (test profile), the `-tags testhooks` Orchestrator, the adapter (test API on, `PAYMENT_DEFAULT_SCENARIO=TIMEOUT_FAILED`, delayed outcomes after 4 s), the gateway. **E2E: PASS: 10 PASS, 1 SKIPPED (E11, memory), invariants I1–I8 PASS.**

| # | Scenario | Result | Evidence |
|---|---|---|---|
| E1 | happy path | PASS | CONFIRMED; history `OrderCreated, InventoryReserved, PaymentInitiated, PaymentConfirmed`; reservation COMMITTED; stock 100 → 98 (quantity 2); charges = 1 |
| E2 | out of stock | PASS | REJECTED_OUT_OF_STOCK / OUT_OF_STOCK; payment attempts = 0; charges = 0; stock B stays 1 |
| E3 | payment fails | PASS | CANCELLED / PAYMENT_FAILED; reservation RELEASED; InventoryReleased = 1; stock 98 → 98 (reserved, then released once); charges = 0 |
| E4 | cancel after reserve, before payment | PASS | cancel `200`; stock 100 → 97 → 100; reservation RELEASED; InventoryReleased = 1; attempts = 0 (phase 1 runs with the initiator off, so the cancel really comes before any payment) |
| E5 | cancel while pending, then success | PASS | cancel `202` (deferred), listed CANCEL_DEFERRED while pending; then CONFIRMED with `/admin/exceptions` = `CANCEL_AFTER_CHARGE`; reservation COMMITTED; stock 98 → 97; charges = 1; OrderCancelled = 0 |
| E6 | cancel while unknown, then reconciled FAILED | PASS | cancel `202`; the reconciler finds FAILED (TIMEOUT_FAILED) → CANCELLED / PAYMENT_FAILED; reservation RELEASED; InventoryReleased = 1; stock 97 → 97; charges = 0 |
| E7 | timeout then late success | PASS | PAYMENT_UNKNOWN, confirmed by the reconciler 13 s later; reservation COMMITTED; charges = 1; OrderConfirmed = 1 |
| E8 | duplicate, forged, stale callbacks | PASS | the adapter's test API resends E5's real callback: duplicate `200`, forged `401`, stale `401`; callback_inbox stays 1; one PaymentConfirmed row; one OrderConfirmed |
| E9 | Orchestrator killed after the INITIATING commit | PASS | the hook exited the process; attempt INITIATING / order PAYMENT_PENDING; adapter POSTs before restart = 0; after the restart CONFIRMED with POSTs = 1, one attemptId (the same), payments = 1, charges = 1 |
| E10 | adapter killed with undelivered callbacks | PASS | the callback was queued (`PENDING`, tries 0) when the adapter was killed; the order stayed PAYMENT_PENDING; after the restart DELIVERED, order CONFIRMED, inbox = 1, charges = 1, OrderConfirmed = 1 |
| E11 | broker restart mid-flow | **SKIPPED** | free memory 3,427 MB < 5,000 MB: not run (no fake pass). The Week 3 S5 (`docker compose restart kafka`) passed on the same code paths, without payments |

Invariant numbers for that run (9 orders):

| Invariant | Numbers |
|---|---|
| I1 stock conserved | skus=2, violations=0 [A=100/94+6, B=1/1+0] |
| I2 one reservation, one answer | orders=9, multiAnswer=0, answers=9 (multiReservation=0 is a UNIQUE sanity check) |
| I3 outboxes drained, topic = outbox | unpublished 0/0; outboxIds=29 records=29 missingOnTopic=0 ghosts=0 onTopicMoreThanOnce=0; envelopes=29 invalid=0 |
| I4 state = history = reservation | orders=9 [rejected=1 cancelled=3], violations 0 |
| I5 inbox = events | Order* 17/17, Inventory* 12/12 |
| I6 confirmed = one confirmed attempt + one charge + committed | confirmed=5, violations 0 |
| I7 no charge without a confirmed order | cancelledWithCharge=0, chargeNotConfirmed=0; listed (charged, still open)=0 |
| I8 attempts final, none INITIATING, delivered callbacks received | attempts=7, delivered callbacks=2; openAttemptOnFinalOrder=0, initiating=0, deliveredNotInInbox=0 (dupInboxIds=0 is a PK sanity check) |

**Invariant self-test** on `SKU-E2E-EDBC-` (`check-invariants.ps1 -SelfTest`): SELF-TEST PASS. Every tamper is caught and everything passes again after restore:

| Tamper | Caught by |
|---|---|
| a +1 phantom stock unit | I1 |
| a CONFIRMED order silently CANCELLED | I4 (and I7) |
| a renamed outbox event_id | I3 (and I5) |
| a deleted charge of a CONFIRMED order | **I6** |
| a fake charge on a payment-failed CANCELLED order | **I7** |
| the attempt of a CONFIRMED order put back to INITIATING | **I8** (and I6) |

`scripts/demo-e2e.ps1` (E1, E3, E5, E7, E8) was also run: all PASS, invariants PASS.

## Invariants: which are real and which are constraint-guaranteed

| Check | Real or sanity | Why |
|---|---|---|
| I1–I5 | as in Week 3 | I2 multiReservation and I5 duplicate inbox ids are sanity (UNIQUE / PK); the rest are real |
| I6 exactly one CONFIRMED attempt | real | one attempt per order is UNIQUE, but "CONFIRMED" is behaviour |
| I6 exactly one charge | real for "missing" | at most one is guaranteed (charges PK + one attempt per order); **a missing charge fails it** (self-test tamper 4) |
| I6 reservation COMMITTED | real | crosses Orchestrator → Kafka → Inventory |
| I7 both counters | real | no constraint ties charges to order states (they are in different schemas) |
| I8 open attempt on a final order, INITIATING when idle, delivered-not-received | real | behaviour across services |
| I8 duplicate provider_event_id | **sanity** | `callback_inbox.provider_event_id` is the PRIMARY KEY |

## Bugs found and fixed this week

| # | Where | What was wrong | Fix and guard |
|---|---|---|---|
| W1 | Gateway (Step 0, from Gate #2 S8) | The `pg` Pool had no `'error'` listener; a Postgres restart killed the gateway process | Listener; `database-resilience.e2e.spec.ts` terminates an idle backend (production fix, PR #20) |
| W2 | Scenario runner (Step 0, F9) | S8 injected the outage while the restarted consumers did not own their partitions yet (dead-member session) | `Ensure-Up` waits for live owners of every partition; parser test in `test-scenario-runner.ps1` |
| W3 | Scenario runner (Step 0, F10) | A hook that did not fire made the runner start a second copy and record a bare ERROR | Kill by PID file, FAIL "hook did not fire within N s", per-run logs, memory floor |
| W4 | Orchestrator reconciler (Task 22) | `ClaimCheck` deferred an over-budget attempt, then returned "no work" **inside** the transaction, which rolled the deferral back (it would be re-picked forever without a check) | Commit, then report; caught by `TestChecksBackOffAndAreBoundedPerHour` |
| W5 | Adapter (Task 23, code from Task 19) | A pooled client **checked out** by a transaction had no `'error'` listener; a connection lost mid-transaction crashed the adapter (seen once in the full suite) | `db.withClient` listens while the client is held; `test/db.test.js` fails without it (mutation-checked) |
| W6 | Tests (Task 23) | All test adapters share the payments schema and `go test ./...` runs packages in parallel, so another adapter delivered a "lost" callback | Tests that need a lost callback close a gate in front of the callback route |

Mistakes of my own during the week, all caught before merge:
- a parse-check helper reported false errors;
- a live-check script clobbered `$INV` (PowerShell variables are case-insensitive);
- the first `db.test.js` attached its own `'error'` listener and hid the bug it was meant to catch. The mutation check exposed that.

## Assumptions (please confirm)

1. **Scenario rules:** the amount table (00–89 SUCCESS, 90–95 faults, 96–99 default) and **override-only `TIMEOUT_FAILED`**.
2. **First-try faults** (ERROR_THEN_SUCCESS, TIMEOUT_NOT_CHARGED) fire once per attemptId; later POSTs succeed.
3. **causationId** of payment-outcome events: the attemptId for the POST answer and for reconciliation, the providerEventId for callbacks.
4. **A 4xx from the adapter** → UNKNOWN + `ADAPTER_REJECTED`; a 404 on reconcile → back to INITIATING with the same attemptId and the POST counter reset.
5. **Timing defaults:**
   - resume after 20 s;
   - first UNKNOWN check after 5 s, first PENDING check after 2 min;
   - reconcile back-off cap 5 min, at most 30 checks per attempt per hour;
   - callback back-off cap 60 s, retried forever.
6. **The exceptions list** has one item per (order, kind), newest first.
7. **The first initiator run paid the 1,877 STOCK_RESERVED orders** left from Week 3 in the dev database (intended behaviour, noted in ADR-037).

## Shortcuts

- **E11 not run** (memory). A broker restart with payments in flight is unproven in e2e. Kafka is not on the payment path (HTTP + callbacks), but OrderConfirmed / OrderCancelled to Inventory are.
- **Each e2e scenario ran once**, as agreed. The race properties come from tests that do repeat: 50 callback-vs-reconciler races, 20× concurrent duplicate callbacks, 20× concurrent POSTs.
- **The e2e suite uses the adapter's test API** (callback list and resend, charges) and admin SQL for assertions. Both are dev/test-only.
- **E8 sends the duplicate / forged / stale callbacks through the adapter's test API**, not from an independent attacker client. The Go tests also send hand-built forged requests.
- **Payments are not in the Week 3 restart harness** (`scenarios.ps1` runs with the initiator off); Week 5 should add payment scenarios there.

## Risks

- **A DEAD callback** (receiver answered 400/401) is never retried. If that happens to a real outcome, only the PENDING reconciliation (after 2 min) resolves the order. Covered, but slower.
- **The callback secret and the service token are shared static secrets** with no rotation; a rotation needs both sides to accept two values for a while.
- **No metrics yet**, only log fields: callback undelivered after 10 tries, attempts stuck UNKNOWN, reconcile budget exhausted. Alerting is planned for Tasks 28/32.
- **`ADAPTER_REJECTED` usually means a misconfiguration** (a wrong token): every order would go PAYMENT_UNKNOWN until it is fixed, and reconciliation would also be rejected. It is visible in `/admin/exceptions` and ERROR logs.
- **Contradictions are only flagged**, never resolved automatically; a human must decide (refunds are out of scope).

## Open questions

1. Should a DEAD callback raise its own exception kind (today it is visible only in adapter logs and rows)?
2. Should `/admin/exceptions` support paging beyond `limit` (cursor), or is 100 newest enough for ops?
3. Should the hourly check budget be per attempt (now) or global (to protect the adapter during an incident)?

## Review request: look at these first

1. **Callback verification order and the raw-body handling:** `services/order-orchestrator/internal/callback/callback.go`.
   - 78: `http.MaxBytesReader`, raw bytes, nothing parsed;
   - 91: timestamp regex and skew (both directions);
   - 111: **`hmac.Equal`** over `ts + "." + raw`;
   - 117: parse only after that.

   Question: can any input reach `parse` or the database without a valid signature?
2. **The constant-time compares:**
   - `callback.go:111` (Go `hmac.Equal`);
   - the adapter's service token, `services/payment-adapter/src/middleware/serviceAuth.js:17` (`timingSafeEqual` over SHA-256 digests, so the lengths are always equal).

   Question: anything length- or prefix-dependent left?
3. **The callback_inbox transaction:** `services/order-orchestrator/internal/store/payments.go`.
   - 395 `ApplyCallback`: the inbox insert at 399 comes first; the attempt is locked; an unknown attempt or mismatch rolls back the inbox row too;
   - 309 `settleInTx`: stale vs contradiction vs applied.

   Question: is there an interleaving of callback, POST answer and reconciliation that gives two events or a flip?
4. **INITIATING before the call:**
   - `payments.go:81` `InitiateNext` (`FOR UPDATE OF o SKIP LOCKED` at 97, `ON CONFLICT (order_id)`, the guarded compare-and-set, COMMIT);
   - `services/order-orchestrator/internal/workers/payment/initiator.go:177` (hook) and `:203` `callAndApply` (no transaction open);
   - `:234` `classify` (only 200 FAILED is a decline);
   - `payments.go:159` `ClaimResume` (claim before the call, same attemptId).
5. **The reconciler is GET-only:**
   - `services/order-orchestrator/internal/workers/reconciler/reconciler.go:36` (the `Adapter` interface has only `Get`);
   - `store/reconcile.go:21` `ClaimCheck` (back-off, hourly bound), `:100` `ApplyReconcile` (the shared path), `:129` `RequeueAttempt`.
6. **Adapter idempotency under concurrency:** `services/payment-adapter/src/paymentService.js:54` `create`.
   - `ON CONFLICT (attempt_id) DO NOTHING` at 90;
   - the charge only in the inserting transaction (110);
   - the first-try-fault marker at 72.

   Question: can any path write a charge without CONFIRMED, or twice?
7. **Durable timers:**
   - adapter `src/scenarios/delayedOutcomeWorker.js:24` (`FOR UPDATE SKIP LOCKED`, the callback row in the same transaction at 105);
   - `src/webhooks/dispatcher.js:21` (claim with a lease, a fresh signature per try at 114);
   - Orchestrator `next_check_at` in `payment_attempts`.

   No in-memory timer is the only record of pending work.
8. **The deferred-cancel model test:** `services/order-orchestrator/internal/order/model_test.go:124` `explore`, `:151` (all sequences), `:164` (three mutated domains are caught); the domain is `internal/order/transition.go:140` `cancel` and `:188` `confirmed`.
9. **The adapter crash fix:** `services/payment-adapter/src/db.js:50` `withClient`.
