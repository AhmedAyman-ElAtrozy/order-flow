package com.orderflow.inventory.messaging.in;

import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * What happens when the listener throws (docs/failure-policy.md; ADR-030 and Task 28).
 *
 * <ul>
 *   <li><b>TRANSIENT</b> ({@link FailureClassifier}: database or Kafka unreachable, timeouts,
 *       deadlocks, an exhausted pool): retry the SAME record forever with exponential back-off,
 *       500 ms doubling to a 30 s cap. Never skipped, never committed. If a STOP ever arrived the
 *       recoverer throws, so the record would still be retried.
 *   <li><b>PERMANENT</b> (anything else: a constraint that is not the inbox duplicate, data the
 *       handler cannot process, a bug): {@code permanentMaxAttempts} attempts (default 5), back-off
 *       from 500 ms doubling, then the recoverer sends the record to the DLQ unchanged
 *       ({@code x-dlq-reason HANDLER_FAILED}, {@code x-dlq-attempts}) and the offset is committed
 *       ({@code commitRecovered}, AckMode MANUAL_IMMEDIATE), so the partition keeps moving. A DLQ
 *       send that fails throws: the record is not committed and is tried again.
 *   <li>The DefaultErrorHandler seeks the failed record and everything after it back to the
 *       broker position, so the next poll re-reads them in order: per-partition order is kept.
 *   <li>The classification is made when a record first fails, and again whenever the exception
 *       type changes ({@code resetStateOnExceptionChange}).
 *   <li>Envelope problems (NOT_JSON, ENVELOPE_INVALID, ...) never reach this handler: the listener
 *       dead-letters them at once, since retrying a parse cannot change the answer.
 * </ul>
 */
@Configuration
public class KafkaErrorConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorConfig.class);

    @Bean
    public DefaultErrorHandler ordersErrorHandler(InventoryKafkaProperties props, RetryAttemptObserver observer, ConsumerMetrics metrics,
            DeadLetterPublisher dlq) {
        int maxAttempts = Math.max(1, props.permanentMaxAttempts());

        DefaultErrorHandler handler = new DefaultErrorHandler((record, ex) -> {
            if (FailureClassifier.isTransient(ex)) {
                throw new IllegalStateException("refusing to skip record " + record.topic() + "-" + record.partition() + "@" + record.offset(), ex);
            }
            @SuppressWarnings("unchecked")
            ConsumerRecord<byte[], byte[]> r = (ConsumerRecord<byte[], byte[]>) record;
            Throwable root = FailureClassifier.root(ex);
            dlq.publish(r, "HANDLER_FAILED", root.getClass().getSimpleName() + ": " + root.getMessage(), maxAttempts);
            String[] ids = EnvelopeParser.peekIds(r.value());
            log.error("permanent failure: record sent to the DLQ after bounded retries, offset will be committed attempts={} orderId={} correlationId={} topic={} partition={} offset={} dlq={} error={}",
                    maxAttempts, ids[0], ids[1], record.topic(), record.partition(), record.offset(), props.dlqTopic(),
                    DeadLetterPublisher.oneLine(root.getClass().getSimpleName() + ": " + root.getMessage()));
            metrics.deadLettered();
        }, transientBackOff(props));
        handler.setBackOffFunction((record, ex) -> FailureClassifier.isTransient(ex) ? transientBackOff(props) : permanentBackOff(props, maxAttempts));
        handler.setResetStateOnExceptionChange(true);
        handler.setCommitRecovered(true);
        // EVERY exception goes through the back-off function above: drop the built-in "fatal" list
        // (which would send, e.g., a ClassCastException straight to the recoverer).
        // Note: defaultFalse(...) does the opposite (nothing retryable); do not use it here.
        handler.setClassifications(Map.of(), true);
        handler.setAckAfterHandle(false);
        // Our retry listener logs one WARN line per attempt (with orderId and correlationId); the
        // handler's own per-attempt stack trace would flood the log during an outage.
        handler.setLogLevel(KafkaException.Level.DEBUG);
        handler.setRetryListeners((record, ex, attempt) -> {
            metrics.retried();
            logAttempt(record, ex, attempt, maxAttempts);
        }, observer);
        return handler;
    }

    /** Unlimited attempts, 500 ms doubling to the cap: the back-off never returns STOP. */
    static BackOff transientBackOff(InventoryKafkaProperties props) {
        ExponentialBackOff b = new ExponentialBackOff(props.retryInitialMs(), 2.0);
        b.setMaxInterval(props.retryMaxMs());
        b.setMaxElapsedTime(Long.MAX_VALUE);
        b.setMaxAttempts(Long.MAX_VALUE);
        return b;
    }

    /** maxAttempts deliveries in all (maxAttempts - 1 retries), then STOP: the recoverer runs. */
    static BackOff permanentBackOff(InventoryKafkaProperties props, int maxAttempts) {
        ExponentialBackOff b = new ExponentialBackOff(props.permanentRetryInitialMs(), 2.0);
        b.setMaxInterval(props.retryMaxMs());
        b.setMaxElapsedTime(Long.MAX_VALUE);
        b.setMaxAttempts(maxAttempts - 1L);
        return b;
    }

    private static void logAttempt(ConsumerRecord<?, ?> record, Exception ex, int attempt, int maxAttempts) {
        String[] ids = record.value() instanceof byte[] b ? EnvelopeParser.peekIds(b) : new String[] {"-", "-"};
        Throwable root = FailureClassifier.root(ex);
        String error = DeadLetterPublisher.oneLine(root.getClass().getSimpleName() + ": " + root.getMessage());
        if (FailureClassifier.isTransient(ex)) {
            log.warn("transient failure, will retry (offset NOT committed) attempt={} orderId={} correlationId={} topic={} partition={} offset={} error={}",
                    attempt, ids[0], ids[1], record.topic(), record.partition(), record.offset(), error);
        } else {
            log.warn("permanent failure, will retry a bounded number of times (offset NOT committed) attempt={} maxAttempts={} orderId={} correlationId={} topic={} partition={} offset={} error={}",
                    attempt, maxAttempts, ids[0], ids[1], record.topic(), record.partition(), record.offset(), error);
        }
    }
}
