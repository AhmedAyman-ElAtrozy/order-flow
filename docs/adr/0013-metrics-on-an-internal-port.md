# 0013. Metrics on an internal listener, never the public port

- **Status:** accepted
- **Decision log:** [ADR-043](../decisions.md), [ADR-052](../decisions.md); rule 17.

## Context

Metrics name internal state (outbox ages, payment attempts, error counts). Serving `/metrics` on the gateway's public port would publish them to every client. Rule 17 allows exactly one published port.

## Decision

- **Each service serves Prometheus metrics on its own listener:** gateway 9101, Orchestrator 9102, Inventory actuator 9103, adapter 9104.
- **The listener binds `127.0.0.1` by default.** In the containers it binds `0.0.0.0`, so other containers can scrape it, but it is **not published**.
- **The common log fields** are `timestamp`, `level`, `service`, `message`, `correlationId` and `orderId`. Labels are low-cardinality (never an orderId).
- **13 alert rules** live in `ops/alerts.yml`, each with a runbook section.

## Consequences

- **Good:** nothing internal leaves the compose network; `scripts/compose-check.mjs` (C1, C2) fails the build if a port is ever published.
- **Cost:** reading a metric by hand needs a container on the network (runbook section 3).

## Links

- **Code:** [ops/alerts.yml](../../ops/alerts.yml), [docker-compose.yml](../../docker-compose.yml), [scripts/compose-check.mjs](../../scripts/compose-check.mjs).
- **Evidence:** [docs/observability/results.md](../observability/results.md).
