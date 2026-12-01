-- Inventory answers each order at most once (ADR-028, approved by the user
-- in Task 11). A rejected order now keeps its reservations row, with status
-- REJECTED and no reservation_items, as a tombstone. UNIQUE(order_id) then
-- stops a later OrderCreated for the same order (even one with a new eventId)
-- from reserving stock for an order the Orchestrator already ended as
-- REJECTED_OUT_OF_STOCK.
ALTER TABLE reservations DROP CONSTRAINT reservations_status_check;
ALTER TABLE reservations ADD CONSTRAINT reservations_status_check
    CHECK (status IN ('RESERVED', 'COMMITTED', 'RELEASED', 'REJECTED'));
