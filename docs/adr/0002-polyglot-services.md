# 0002. Four services, three languages, one contract

- **Status:** accepted
- **Decision log:** [ADR-021](../decisions.md) (gateway stack), [ADR-026](../decisions.md) (Inventory stack), [ADR-036](../decisions.md) (payment adapter), [ADR-011](../decisions.md) (versioned envelope), [ADR-015](../decisions.md) (contract validation).

## Context

The project is a learning and interview piece. It shows the same guarantees (inbox, outbox, manual offsets) implemented on the stacks a backend team commonly meets, with the services kept honest by contracts instead of shared code.

## Decision

| Service | Language | Why |
|---|---|---|
| api-identity (gateway) | TypeScript, NestJS | DTO validation with class-validator, guards for auth and rate limits: the typical edge service |
| order-orchestrator | Go | small static binary, explicit transactions with pgx, the pure `Transition` function is easy to table-test |
| inventory | Java 21, Spring Boot | `@Transactional` handlers, Spring Kafka's error handler, JdbcClient with plain SQL |
| payment-adapter | Node.js (plain JavaScript) | a small HTTP service that simulates a provider: scenarios, callbacks, a charges ledger |

- `contracts/` (JSON Schemas, topics and HTTP) is the source of truth. Every producer's events are validated against it in tests (`scripts/validate-contracts.mjs`).
- No shared libraries: each service owns its schema and its database role.

## Consequences

- **Good:** a field rename has to go through `contracts/`, not through a shared jar; each service can be explained in its own idiom.
- **Cost:** the same mechanisms (outbox relay, inbox, retry classification) are written twice, in Go and in Java, and must be kept equal by tests on both sides.

## Links

- **Contracts:** [contracts/README.md](../../contracts/README.md).
- **Validation:** [scripts/validate-contracts.mjs](../../scripts/validate-contracts.mjs), run by `dev.ps1 contracts` and the CI `contracts` job.
