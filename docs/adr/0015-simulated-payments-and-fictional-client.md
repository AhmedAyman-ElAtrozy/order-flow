# 0015. The client is fictional and payments are simulated

- **Status:** accepted
- **Decision log:** [ADR-009](../decisions.md) (money in minor units, simulation only), [ADR-023](../decisions.md) (synthetic seed users), [ADR-036](../decisions.md) (the payment adapter).

## Context

OrderFlow is a portfolio and learning project. There is no real shop, no real customer and no payment provider. Handling real card data would bring obligations (PCI DSS) the project cannot meet, and it would add nothing to what the project demonstrates.

## Decision

- **The customers are synthetic seed users** (alice, bob, sam, olga) with generated dev passwords. Unit prices come from the client request; there is no catalogue.
- **Payments are simulated by the payment adapter:**
  - it decides each outcome by a deterministic scenario: by the last two digits of the amount (00-89 SUCCESS, 90-95 faults), or by a test override;
  - it keeps a charges ledger and sends signed callbacks.
- **No real money moves and no real provider is called.**
- **The failure behaviour is real all the same:** timeouts, lost callbacks, retries with the same attempt id and reconciliation are what a real provider integration needs.

## Consequences

- **Good:** every payment failure mode can be produced on demand and tested end to end.
- **Cost:** there is no settlement, refund or chargeback; a payment contradiction is only flagged for a human. Performance numbers measure this simulation on one laptop, never a capacity.

## Links

- **Code:**
  - [services/payment-adapter/src/scenarios/scenarioEngine.js](../../services/payment-adapter/src/scenarios/scenarioEngine.js);
  - [services/api-identity/src/users/seed.ts](../../services/api-identity/src/users/seed.ts).
- **Tests:** [scenarios.test.js](../../services/payment-adapter/test/scenarios.test.js).
