package com.orderflow.inventory.messaging.in;

import com.orderflow.inventory.domain.CommitReservationHandler;
import com.orderflow.inventory.domain.EventMeta;
import com.orderflow.inventory.domain.HandlerOutcome;
import com.orderflow.inventory.domain.ReleaseReservationHandler;
import com.orderflow.inventory.domain.ReserveStockHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Sends a validated envelope to its handler. No business logic: the handler owns the
 * transaction (inbox, effect, outbox). When {@link #route} returns, that transaction has
 * COMMITTED, so the caller may acknowledge the record (rule 4).
 *
 * <ul>
 *   <li>OrderCreated -> {@link ReserveStockHandler}
 *   <li>OrderCancelled -> {@link ReleaseReservationHandler} (Task 17)
 *   <li>OrderConfirmed -> {@link CommitReservationHandler} (Task 17)
 * </ul>
 */
@Component
public class EventRouter {

    private static final Logger log = LoggerFactory.getLogger(EventRouter.class);

    /** What happened to one record. Every value means "acknowledge". */
    public enum Routed { HANDLED, SKIPPED_UNKNOWN }

    public record Result(Routed routed, HandlerOutcome outcome) {}

    private final EnvelopeParser parser;
    private final ReserveStockHandler reserve;
    private final ReleaseReservationHandler release;
    private final CommitReservationHandler commit;

    public EventRouter(EnvelopeParser parser, ReserveStockHandler reserve, ReleaseReservationHandler release, CommitReservationHandler commit) {
        this.parser = parser;
        this.reserve = reserve;
        this.release = release;
        this.commit = commit;
    }

    public Result route(IncomingEnvelope env) {
        if (!EnvelopeParser.isKnown(env)) {
            // contracts/events.md: skip, commit the offset, write nothing (not even processed_events).
            log.warn("unknown event skipped eventId={} type={} version={}", env.eventId(), env.type(), env.version());
            return new Result(Routed.SKIPPED_UNKNOWN, null);
        }
        EventMeta meta = new EventMeta(env.eventId(), env.orderId(), env.correlationId());
        HandlerOutcome outcome = switch (env.type()) {
            case EnvelopeParser.ORDER_CREATED -> {
                try {
                    yield reserve.handle(meta, parser.items(env));
                } catch (IllegalArgumentException e) {
                    // A contract violation the schema cannot express (duplicate SKUs): permanent.
                    // The handler's transaction has rolled back; nothing was written.
                    throw new PoisonMessageException("HANDLER_FAILED", e.getMessage(), e);
                }
            }
            case EnvelopeParser.ORDER_CANCELLED -> release.handle(meta);
            case EnvelopeParser.ORDER_CONFIRMED -> commit.handle(meta);
            default -> throw new IllegalStateException("no route for known type " + env.type()); // unreachable
        };
        return new Result(Routed.HANDLED, outcome);
    }
}
