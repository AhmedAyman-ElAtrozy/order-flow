# 0007. Payments go over synchronous HTTP and signed callbacks, not Kafka

- **Status:** accepted
- **Decision log:** [ADR-036](../decisions.md), [ADR-037](../decisions.md), [ADR-038](../decisions.md); rules 11, 12 and 18.

## Context

Real payment providers are HTTP APIs with webhooks. Putting payment events on Kafka would invent a contract no provider offers, and would add topics the project rules out (rule 18).

## Decision

- **The Orchestrator calls the adapter:** `POST /payments` with a stable `attemptId`, a 3 s timeout and an `X-Service-Token`.
- **The adapter answers,** and later sends an HMAC-signed callback to `POST /internal/payment-callbacks`.
- **Lost answers** are resolved with `GET /payments/{attemptId}`, which never charges.
- **Kafka carries only order and inventory events.**

## Consequences

- **Good:** the payment path looks like the real thing (timeouts, lost callbacks, retries with the same attempt id), so the failure handling is realistic.
- **Cost:** the Orchestrator needs an initiator, a reconciler and a callback endpoint, rather than one more consumer.

## Links

- **Code:**
  - [internal/workers/payment/](../../services/order-orchestrator/internal/workers/payment/);
  - [internal/paymentclient/](../../services/order-orchestrator/internal/paymentclient/);
  - [services/payment-adapter/src/](../../services/payment-adapter/src/).
- **Tests:**
  - `TestInitiatingIsCommittedBeforeTheCall` ([initiator_test.go](../../services/order-orchestrator/internal/workers/payment/initiator_test.go));
  - [idempotency.test.js](../../services/payment-adapter/test/idempotency.test.js).
