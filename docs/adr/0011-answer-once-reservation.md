# 0011. Atomic reservation, answered once, with a savepoint on rejection

- **Status:** accepted
- **Decision log:** [ADR-027](../decisions.md), [ADR-028](../decisions.md); rule 9.

## Context

Fifty orders arriving at once for the last ten units must never oversell. A redelivered or duplicated OrderCreated must never reserve twice or answer twice.

## Decision

- **Reserve each line with ONE conditional statement:** `UPDATE stock SET available = available - :qty WHERE sku = :sku AND available >= :qty`, never read-then-write. SKUs are locked in a fixed order, so two multi-line orders cannot deadlock.
- **`reservations` has `UNIQUE(order_id)`, and an order is answered once:**
  - a second OrderCreated for the same order (even with a new eventId) changes nothing;
  - a rejected order stays rejected.
- **A rejection** (one line short) rolls back to a savepoint, so the earlier lines' decrements are undone, and still writes the rejection and its event.
- **Release runs `WHERE status = 'RESERVED' RETURNING`,** so it happens exactly once; commit and release after each other are no-ops.

## Consequences

- **Good:** no oversell under concurrency, and stock is returned exactly once.
- **Cost:** the rejection path is more complex (a savepoint inside the handler's transaction).

## Links

- **Code:**
  - [StockRepository.java](../../services/inventory/src/main/java/com/orderflow/inventory/persistence/StockRepository.java);
  - the handlers in [services/inventory/src/main/java/com/orderflow/inventory/domain/](../../services/inventory/src/main/java/com/orderflow/inventory/domain/).
- **Tests:**
  - `fiftyConcurrentReservationsOnTenUnitsNeverOversell` and `concurrentDuplicateReserveOfOneOrderDecrementsOnce` ([ReservationConcurrencyTest.java](../../services/inventory/src/test/java/com/orderflow/inventory/domain/ReservationConcurrencyTest.java));
  - `releaseReturnsStockOnceAndEmitsInventoryReleasedOnce` ([HandlersTest.java](../../services/inventory/src/test/java/com/orderflow/inventory/domain/HandlersTest.java)).
