package com.orderflow.inventory.messaging.in;

import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Transient failures (database down, DLQ broker unreachable, anything not classified as poison):
 * retry the SAME record forever with exponential back-off, 500 ms doubling to a 30 s cap (ADR-030).
 *
 * <ul>
 *   <li>The DefaultErrorHandler seeks the failed record and everything after it in the poll back
 *       to the broker position, so the next poll re-reads them in order: per-partition order is
 *       kept, and nothing is skipped.
 *   <li>Unlimited attempts: the back-off never returns STOP. As a second guard the recoverer
 *       throws, so even if a STOP arrived the record would be retried, not skipped.
 *   <li>Every exception is retryable here. Poison records never reach this handler: the listener
 *       catches them, dead-letters them and acknowledges.
 * </ul>
 */
@Configuration
public class KafkaErrorConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorConfig.class);

    @Bean
    public DefaultErrorHandler ordersErrorHandler(InventoryKafkaProperties props, RetryAttemptObserver observer, ConsumerMetrics metrics) {
        ExponentialBackOff backOff = new ExponentialBackOff(props.retryInitialMs(), 2.0);
        backOff.setMaxInterval(props.retryMaxMs());
        backOff.setMaxElapsedTime(Long.MAX_VALUE);
        backOff.setMaxAttempts(Long.MAX_VALUE);

        DefaultErrorHandler handler = new DefaultErrorHandler((record, ex) -> {
            throw new IllegalStateException("refusing to skip record " + record.topic() + "-" + record.partition() + "@" + record.offset(), ex);
        }, backOff);
        // EVERY exception is retryable: drop the built-in "fatal" list (which would send, e.g., a
        // ClassCastException straight to the recoverer) and keep the default classification TRUE.
        // Note: defaultFalse(...) does the opposite (nothing retryable); do not use it here.
        handler.setClassifications(Map.of(), true);
        handler.setAckAfterHandle(false);
        // Our retry listener logs one WARN line per attempt (with orderId and correlationId); the
        // handler's own per-attempt stack trace would flood the log during an outage.
        handler.setLogLevel(KafkaException.Level.DEBUG);
        handler.setRetryListeners((record, ex, attempt) -> {
            metrics.retried();
            logAttempt(record, ex, attempt);
        }, observer);
        return handler;
    }

    private static void logAttempt(ConsumerRecord<?, ?> record, Exception ex, int attempt) {
        String[] ids = record.value() instanceof byte[] b ? EnvelopeParser.peekIds(b) : new String[] {"-", "-"};
        Throwable root = ex;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        log.warn("transient failure, will retry (offset NOT committed) attempt={} orderId={} correlationId={} topic={} partition={} offset={} error={}",
                attempt, ids[0], ids[1], record.topic(), record.partition(), record.offset(),
                DeadLetterPublisher.oneLine(root.getClass().getSimpleName() + ": " + root.getMessage()));
    }
}
