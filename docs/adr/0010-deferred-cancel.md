# 0010. Cancel is deferred while a payment may succeed

- **Status:** accepted
- **Decision log:** [ADR-013](../decisions.md), [ADR-033](../decisions.md), [ADR-040](../decisions.md); rule 13.

## Context

If a customer cancels while the payment is PENDING or UNKNOWN and we release the stock at once, a charge that then succeeds leaves a paid order with no goods.

## Decision

- **PENDING or STOCK_RESERVED:** a cancel executes. The order goes to CANCELLED and OrderCancelled releases the stock.
- **PAYMENT_PENDING or PAYMENT_UNKNOWN:** a cancel is **deferred**. `cancelRequested` is set, nothing is released and the answer is 202. The payment outcome decides:
  - **FAILED:** the order is cancelled and the stock released;
  - **CONFIRMED:** the order stays CONFIRMED and is listed in `/admin/exceptions` as `CANCEL_AFTER_CHARGE` for a human (refunds are out of scope).

## Consequences

- **Good:** stock is never released while a charge may have succeeded.
- **Cost:** a customer's cancel can end in a confirmed order that needs a human.

## Links

- **Code:**
  - `cancel` in [internal/order/transition.go](../../services/order-orchestrator/internal/order/transition.go);
  - the guarded update in [internal/store/orders.go](../../services/order-orchestrator/internal/store/orders.go).
- **Tests:**
  - `TestDeferredCancelWhilePendingThenConfirmed`, `TestDeferredCancelWhileUnknownThenReconciledConfirmed` and `TestDeferredCancelWhileUnknownThenReconciledFailed` ([deferred_test.go](../../services/order-orchestrator/internal/workers/reconciler/deferred_test.go));
  - `TestCancelFollowsTheContractForEveryStartingState`;
  - e2e E5 and E6.
