# 0008. A payment timeout is UNKNOWN, never FAILED

- **Status:** accepted
- **Decision log:** [ADR-037](../decisions.md), [ADR-039](../decisions.md); rules 11 and 14.

## Context

When a payment call times out, the provider may still have charged the card. Treating the timeout as FAILED would cancel the order and release the stock while the customer has paid.

## Decision

- **The INITIATING attempt is committed BEFORE the call,** with a stable `attemptId`, reused on every retry.
- **A timeout, a 5xx or a 4xx makes the attempt UNKNOWN** and the order PAYMENT_UNKNOWN. It is never FAILED.
- **The reconciler asks `GET /payments/{attemptId}`** (it never charges), from 5 s after the timeout, with capped back-off, and never gives up:
  - CONFIRMED confirms the order;
  - FAILED cancels it;
  - NOT_FOUND posts again with the **same** `attemptId`.
- **PAYMENT_UNKNOWN orders never expire** and are listed in `/admin/exceptions`.

## Consequences

- **Good:** exactly one charge per order, even when the answer is lost. The adapter is idempotent by `attemptId`.
- **Cost:** an order can wait in PAYMENT_UNKNOWN while the adapter is down. Alerts and the exceptions list make that visible.

## Links

- **Code:**
  - [internal/workers/payment/](../../services/order-orchestrator/internal/workers/payment/);
  - [internal/workers/reconciler/](../../services/order-orchestrator/internal/workers/reconciler/).
- **Tests:**
  - `TestTimeoutsAreUnknownNeverFailed`, `TestInitiatingIsCommittedBeforeTheCall` and `TestAdapter4xxIsUnknownWithAlertNeverFailed` ([initiator_test.go](../../services/order-orchestrator/internal/workers/payment/initiator_test.go));
  - `TestTimeoutChargedIsReconciledToConfirmed` and `TestTimeoutNotChargedIsPostedAgainWithTheSameAttempt` (in [internal/workers/reconciler/](../../services/order-orchestrator/internal/workers/reconciler/));
  - e2e E7 and E9 (`scripts/e2e.ps1`).
