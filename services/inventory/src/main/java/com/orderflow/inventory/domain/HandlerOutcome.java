package com.orderflow.inventory.domain;

/** What a handler did with one incoming event. Every value means "commit the offset". */
public enum HandlerOutcome {
    /** Stock reserved; InventoryReserved written to the outbox. */
    RESERVED,
    /** Nothing reserved; InventoryRejected written to the outbox; REJECTED tombstone kept. */
    REJECTED,
    /** Reservation released and stock returned; InventoryReleased written to the outbox. */
    RELEASED,
    /** Reservation committed. No event: the contract has no InventoryCommitted. */
    COMMITTED,
    /** This eventId was already processed: nothing changed (rule 3). */
    DUPLICATE_EVENT,
    /** A new eventId for an order inventory already answered: nothing changed, nothing emitted (ADR-028). */
    ALREADY_ANSWERED,
    /** OrderCancelled for an order with no RESERVED reservation: nothing to release, no event.
     *  If the order had no reservations row at all, a REJECTED tombstone is kept (D-82). */
    NOTHING_TO_RELEASE,
    /** OrderConfirmed for an order with no RESERVED reservation: nothing to commit. */
    NOTHING_TO_COMMIT
}
