package com.orderflow.inventory.domain;

import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.ReservationRepository.Line;
import com.orderflow.inventory.persistence.ReservationRepository.Status;
import com.orderflow.inventory.persistence.StockRepository;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Handles OrderCancelled. ONE transaction: inbox row, RESERVED to RELEASED, stock returned,
 * InventoryReleased in the outbox.
 *
 * <p>Exactly once (rule 9): {@code UPDATE ... WHERE status='RESERVED' RETURNING id}. Stock is
 * added back only when that returns a row, so a second release (a new eventId), a release after
 * commit, or a release with no reservation adds nothing and emits nothing (contracts/events.md:
 * InventoryReleased is "not emitted if there was nothing to release").
 *
 * <p>Cancel before reserve (D-82): the order's OrderCreated may have gone to the DLQ, so there is no
 * reservations row yet. The handler then keeps a REJECTED tombstone, as ADR-028 does for a rejected
 * order: when the OrderCreated is replayed later, UNIQUE(order_id) makes it "already answered"
 * instead of reserving stock for a cancelled order that nobody would ever release.
 */
@Service
public class ReleaseReservationHandler {

    private static final Logger log = LoggerFactory.getLogger(ReleaseReservationHandler.class);

    private final InboxRepository inbox;
    private final ReservationRepository reservations;
    private final StockRepository stock;
    private final InventoryEventWriter events;

    public ReleaseReservationHandler(InboxRepository inbox, ReservationRepository reservations, StockRepository stock, InventoryEventWriter events) {
        this.inbox = inbox;
        this.reservations = reservations;
        this.stock = stock;
        this.events = events;
    }

    @Transactional
    public HandlerOutcome handle(EventMeta event) {
        if (!inbox.tryInsert(event.eventId())) {
            log.info("duplicate OrderCancelled skipped eventId={} orderId={} correlationId={}",
                    event.eventId(), event.orderId(), event.correlationId());
            return HandlerOutcome.DUPLICATE_EVENT;
        }
        // Claim the order's slot BEFORE the release. Inserted: no OrderCreated was ever applied, and the
        // tombstone now blocks a late one. Not inserted: the row exists (a concurrent reserve was
        // waited for), so the guarded release below decides. No window between the two.
        if (reservations.insertIfAbsent(UUID.randomUUID(), event.orderId(), Status.REJECTED)) {
            log.info("nothing to release: OrderCancelled before any OrderCreated was applied, tombstone kept orderId={} correlationId={}",
                    event.orderId(), event.correlationId());
            return HandlerOutcome.NOTHING_TO_RELEASE;
        }
        Optional<UUID> released = reservations.markReleased(event.orderId());
        if (released.isEmpty()) {
            log.info("nothing to release orderId={} correlationId={}", event.orderId(), event.correlationId());
            return HandlerOutcome.NOTHING_TO_RELEASE;
        }
        // Lines come back sorted by SKU: the same lock order as reserve, so no deadlock with it.
        for (Line line : reservations.lines(released.get())) {
            if (!stock.increment(line.sku(), line.quantity())) {
                // FK guarantees the SKU exists; reaching here is a broken invariant. Roll back.
                throw new IllegalStateException("stock row missing for reserved sku " + line.sku());
            }
        }
        events.released(event);
        log.info("reservation released orderId={} correlationId={}", event.orderId(), event.correlationId());
        return HandlerOutcome.RELEASED;
    }
}
