# 0001. An orchestrator owns the order; services report facts

- **Status:** accepted
- **Decision log:** rule 1 in CLAUDE.md; [ADR-016](../decisions.md), [ADR-032](../decisions.md), [ADR-034](../decisions.md). The choice was made in the project plan before the log existed; this is its first written form.

## Context

An order touches stock and money. With choreography, each service reacts to the others' events and nobody owns the lifecycle. The question "what state is this order in, and why?" then has no single answer, and rules like "never cancel while a charge may succeed" have to be enforced in several places.

## Decision

The **Order Orchestrator is the only owner of order state**:
- Inventory and the payment adapter report facts: `InventoryReserved`, a payment result, a callback.
- The Orchestrator decides the next state with one pure function, `order.Transition(order, event)`: no I/O, no clock.
- The store applies that decision with a guarded compare-and-set (`UPDATE ... WHERE id AND status = expected`).

## Consequences

- **Good:**
  - one table-tested function holds every rule;
  - races between a cancel, an inventory answer and a payment answer end in one consistent state, because the compare-and-set lets only one writer win;
  - an order's history explains every move.
- **Cost:** the Orchestrator is the central service. If it is down, orders do not move, but nothing is lost: the outboxes, inboxes and committed offsets resume.

## Links

- **Code:**
  - [internal/order/transition.go](../../services/order-orchestrator/internal/order/transition.go);
  - [internal/store/orders.go](../../services/order-orchestrator/internal/store/orders.go) (`applyInTx`).
- **Tests:**
  - `TestTransitionMatrix` ([transition_test.go](../../services/order-orchestrator/internal/order/transition_test.go));
  - `TestApplyTransitionCompareAndSet` ([orders_test.go](../../services/order-orchestrator/internal/store/orders_test.go));
  - `TestCancelRacingTheInventoryResultEndsInOneConsistentState` ([race_test.go](../../services/order-orchestrator/internal/cancel/race_test.go)).
