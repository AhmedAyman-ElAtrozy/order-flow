package com.orderflow.inventory.messaging.in;

import com.orderflow.inventory.domain.EventMeta;
import com.orderflow.inventory.domain.HandlerOutcome;
import com.orderflow.inventory.domain.ReserveStockHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Sends a validated envelope to its handler. No business logic: the handler owns the
 * transaction (inbox, effect, outbox). When {@link #route} returns, that transaction has
 * COMMITTED, so the caller may acknowledge the record (rule 4).
 */
@Component
public class EventRouter {

    private static final Logger log = LoggerFactory.getLogger(EventRouter.class);

    /** What happened to one record. Every value means "acknowledge". */
    public enum Routed { HANDLED, SKIPPED_UNKNOWN, NOT_ROUTED_YET }

    public record Result(Routed routed, HandlerOutcome outcome) {}

    private final EnvelopeParser parser;
    private final ReserveStockHandler reserve;

    public EventRouter(EnvelopeParser parser, ReserveStockHandler reserve) {
        this.parser = parser;
        this.reserve = reserve;
    }

    public Result route(IncomingEnvelope env) {
        if (!EnvelopeParser.isKnown(env)) {
            // contracts/events.md: skip, commit the offset, write nothing (not even processed_events).
            log.warn("unknown event skipped eventId={} type={} version={}", env.eventId(), env.type(), env.version());
            return new Result(Routed.SKIPPED_UNKNOWN, null);
        }
        EventMeta meta = new EventMeta(env.eventId(), env.orderId(), env.correlationId());
        switch (env.type()) {
            case EnvelopeParser.ORDER_CREATED -> {
                HandlerOutcome outcome;
                try {
                    outcome = reserve.handle(meta, parser.items(env));
                } catch (IllegalArgumentException e) {
                    // A contract violation the schema cannot express (duplicate SKUs): permanent.
                    // The handler's transaction has rolled back; nothing was written.
                    throw new PoisonMessageException("HANDLER_FAILED", e.getMessage(), e);
                }
                return new Result(Routed.HANDLED, outcome);
            }
            default -> {
                // TODO(Task 17): OrderCancelled -> ReleaseReservationHandler, OrderConfirmed -> CommitReservationHandler.
                // Acknowledged WITHOUT a processed_events row, so Task 17 can still handle it on a replay.
                log.warn("{} not routed yet (Task 17), acknowledged without processing eventId={}", env.type(), env.eventId());
                return new Result(Routed.NOT_ROUTED_YET, null);
            }
        }
    }
}
