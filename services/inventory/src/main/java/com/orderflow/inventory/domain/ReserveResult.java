package com.orderflow.inventory.domain;

import com.orderflow.inventory.persistence.ReservationRepository.Status;
import java.util.List;
import java.util.UUID;

/** What {@link ReservationService#reserve} decided. */
public sealed interface ReserveResult {

    /** Every line was reserved; stock is decremented and a RESERVED reservation exists. */
    record Reserved(UUID reservationId, List<Item> items) implements ReserveResult {}

    /**
     * Nothing was reserved and nothing changed (all-or-nothing). {@code sku} is the first line
     * that failed, in SKU order. Reasons match InventoryRejected (contracts/events.md).
     */
    record Rejected(RejectReason reason, String sku) implements ReserveResult {}

    /**
     * The order already has a reservation: the first attempt's outcome stands and stock was not
     * touched again (UNIQUE(order_id)). {@code status} may be RESERVED, COMMITTED or RELEASED.
     */
    record AlreadyExists(UUID reservationId, Status status, List<Item> items) implements ReserveResult {}

    enum RejectReason { OUT_OF_STOCK, UNKNOWN_SKU, INVALID_QUANTITY }
}
