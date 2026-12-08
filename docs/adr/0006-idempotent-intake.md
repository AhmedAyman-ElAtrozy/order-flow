# 0006. Idempotent order intake

- **Status:** accepted
- **Decision log:** [ADR-018](../decisions.md); rule 10.

## Context

A client that times out does not know whether its order was created. If it retries blindly, it must not get a second order.

## Decision

- `POST /orders` requires an `Idempotency-Key`.
- The Orchestrator stores the key with `UNIQUE(customer_id, idem_key)` and a hash of the request, in the same transaction as the order (`ON CONFLICT (customer_id, idem_key) DO NOTHING`).
- **Same key, same payload:** the ORIGINAL response (201 and the order as created).
- **Same key, different payload:** 409.
- The key is scoped to the customer, so another customer's identical key is independent.

## Consequences

- **Good:** retries are safe even under concurrency; there is never a second order.
- **Cost:** the client must keep its key for retries; the replayed body is the original one, so the current state comes from `GET /orders/{id}`.

## Links

- **Code:** [internal/store/orders.go](../../services/order-orchestrator/internal/store/orders.go) (`ON CONFLICT (customer_id, idem_key)`).
- **Tests:**
  - `TestReplaySameKeySamePayloadReturnsOriginal`, `TestSameKeyDifferentPayloadIsConflict`, `TestConcurrentSameKeyMixedPayloads` and `TestSameKeyOtherCustomerIsIndependent` ([orders_test.go](../../services/order-orchestrator/internal/store/orders_test.go));
  - smoke check S4 ([scripts/smoke.mjs](../../scripts/smoke.mjs)).
