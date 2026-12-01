package com.orderflow.inventory.domain;

import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.ReservationRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Handles OrderConfirmed. ONE transaction: inbox row, RESERVED to COMMITTED. The units stay
 * taken for good; there is no event (the contract has no InventoryCommitted).
 *
 * <p>{@code WHERE status='RESERVED'} makes commit-after-release and a repeated commit no-ops.
 */
@Service
public class CommitReservationHandler {

    private static final Logger log = LoggerFactory.getLogger(CommitReservationHandler.class);

    private final InboxRepository inbox;
    private final ReservationRepository reservations;

    public CommitReservationHandler(InboxRepository inbox, ReservationRepository reservations) {
        this.inbox = inbox;
        this.reservations = reservations;
    }

    @Transactional
    public HandlerOutcome handle(EventMeta event) {
        if (!inbox.tryInsert(event.eventId())) {
            log.info("duplicate OrderConfirmed skipped eventId={} orderId={} correlationId={}",
                    event.eventId(), event.orderId(), event.correlationId());
            return HandlerOutcome.DUPLICATE_EVENT;
        }
        if (reservations.markCommitted(event.orderId()).isEmpty()) {
            log.warn("nothing to commit (no RESERVED reservation) orderId={} correlationId={}", event.orderId(), event.correlationId());
            return HandlerOutcome.NOTHING_TO_COMMIT;
        }
        log.info("reservation committed orderId={} correlationId={}", event.orderId(), event.correlationId());
        return HandlerOutcome.COMMITTED;
    }
}
