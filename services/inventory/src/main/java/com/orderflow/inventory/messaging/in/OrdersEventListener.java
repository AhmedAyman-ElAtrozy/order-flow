package com.orderflow.inventory.messaging.in;

import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Consumes orderflow.orders.v1. No business logic: parse, route, acknowledge.
 *
 * <p><b>The acknowledgement is the LAST step</b> (rule 4). AckMode is MANUAL_IMMEDIATE, so
 * {@code ack.acknowledge()} commits the offset synchronously, and it runs only after:
 *
 * <ul>
 *   <li>the handler returned, i.e. its transaction (inbox + effect + outbox) COMMITTED, or
 *   <li>a poison record was sent to the DLQ AND the broker acknowledged that send, or
 *   <li>an unknown or not-yet-routed type was skipped (nothing written).
 * </ul>
 *
 * Any other exception propagates without an ack: the {@code DefaultErrorHandler}
 * (KafkaErrorConfig) seeks back and retries the same record with back-off, forever, so a record
 * is never skipped and per-partition order is kept.
 */
@Component
public class OrdersEventListener {

    private static final Logger log = LoggerFactory.getLogger(OrdersEventListener.class);

    private final EnvelopeParser parser;
    private final EventRouter router;
    private final DeadLetterPublisher dlq;
    private final Optional<AfterCommitHook> afterCommitHook;
    private final ConsumerMetrics metrics;

    public OrdersEventListener(EnvelopeParser parser, EventRouter router, DeadLetterPublisher dlq, Optional<AfterCommitHook> afterCommitHook,
            ConsumerMetrics metrics) {
        this.metrics = metrics;
        this.parser = parser;
        this.router = router;
        this.dlq = dlq;
        this.afterCommitHook = afterCommitHook;
    }

    @KafkaListener(
            id = "inventory-orders-listener",
            topics = "${inventory.kafka.orders-topic}",
            groupId = "${inventory.kafka.group-id}",
            concurrency = "${inventory.kafka.concurrency}",
            autoStartup = "${inventory.kafka.consumer-enabled}")
    public void onMessage(ConsumerRecord<byte[], byte[]> record, Acknowledgment ack) {
        String[] ids = EnvelopeParser.peekIds(record.value());
        MDC.put("orderId", ids[0]);
        MDC.put("correlationId", ids[1]);
        try {
            IncomingEnvelope env;
            EventRouter.Result result;
            try {
                env = parser.parse(record.key(), record.value());
                result = router.route(env);
            } catch (PoisonMessageException poison) {
                // Permanent: DLQ first (synchronous, broker-acknowledged), THEN commit the offset.
                // If the DLQ send throws, we never reach ack(): the record is retried.
                dlq.publish(record, poison.reason(), poison.getMessage());
                log.warn("poison record sent to DLQ reason={} error={} topic={} partition={} offset={}",
                        poison.reason(), DeadLetterPublisher.oneLine(poison.getMessage()), record.topic(), record.partition(), record.offset());
                metrics.deadLettered();
                ack.acknowledge();
                return;
            }
            if (result.routed() == EventRouter.Routed.HANDLED) {
                metrics.handled(result.outcome());
                log.info("handled eventId={} outcome={} partition={} offset={}", env.eventId(), result.outcome(), record.partition(), record.offset());
                // Test-profile only: the window between the DB commit and the offset commit.
                afterCommitHook.ifPresent(h -> h.afterCommit(env.eventId()));
            } else {
                metrics.skippedUnknown();
            }
            ack.acknowledge();
        } finally {
            MDC.remove("orderId");
            MDC.remove("correlationId");
        }
    }
}
