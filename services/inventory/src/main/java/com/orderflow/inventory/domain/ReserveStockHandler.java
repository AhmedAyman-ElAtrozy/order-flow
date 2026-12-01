package com.orderflow.inventory.domain;

import com.orderflow.inventory.domain.ReserveResult.AlreadyExists;
import com.orderflow.inventory.domain.ReserveResult.Rejected;
import com.orderflow.inventory.domain.ReserveResult.Reserved;
import com.orderflow.inventory.persistence.InboxRepository;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Handles OrderCreated. ONE transaction: inbox row, reservation (or rejection), outbox row.
 * Any exception rolls all of it back, so the event is simply read again (rules 2, 3, 4).
 */
@Service
public class ReserveStockHandler {

    private static final Logger log = LoggerFactory.getLogger(ReserveStockHandler.class);

    private final InboxRepository inbox;
    private final ReservationService reservations;
    private final InventoryEventWriter events;

    public ReserveStockHandler(InboxRepository inbox, ReservationService reservations, InventoryEventWriter events) {
        this.inbox = inbox;
        this.reservations = reservations;
        this.events = events;
    }

    @Transactional
    public HandlerOutcome handle(EventMeta event, List<Item> items) {
        // 1. Inbox FIRST (rule 3). A duplicate eventId changes nothing.
        if (!inbox.tryInsert(event.eventId())) {
            log.info("duplicate OrderCreated skipped eventId={} orderId={} correlationId={}",
                    event.eventId(), event.orderId(), event.correlationId());
            return HandlerOutcome.DUPLICATE_EVENT;
        }
        // 2. Effect, then 3. the event that announces it, in the same transaction.
        ReserveResult result = reservations.reserve(event.orderId(), items);
        return switch (result) {
            case Reserved r -> {
                events.reserved(event, r.items());
                log.info("stock reserved orderId={} correlationId={} lines={}", event.orderId(), event.correlationId(), r.items().size());
                yield HandlerOutcome.RESERVED;
            }
            case Rejected r -> {
                events.rejected(event, r.reason(), r.sku());
                log.info("reservation rejected orderId={} correlationId={} reason={} sku={}",
                        event.orderId(), event.correlationId(), r.reason(), r.sku());
                yield HandlerOutcome.REJECTED;
            }
            case AlreadyExists r -> {
                // ADR-028: inventory answers each order once. A second OrderCreated with a NEW
                // eventId is a producer anomaly: record it, change nothing, emit nothing, say so loudly.
                log.warn("OrderCreated for an order inventory already answered: ignored eventId={} orderId={} correlationId={} existingStatus={}",
                        event.eventId(), event.orderId(), event.correlationId(), r.status());
                yield HandlerOutcome.ALREADY_ANSWERED;
            }
        };
    }
}
