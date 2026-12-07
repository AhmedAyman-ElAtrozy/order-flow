package com.orderflow.inventory.messaging.out;

import java.util.List;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidRequiredAcksException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.UnsupportedForMessageFormatException;

/**
 * Gate #3 (ADR-050): decides whether a failed relay send may count toward the row's quarantine.
 *
 * <p>PERMANENT means this record (its size or content), its topic, or our permission to write it
 * can never succeed by sending it again: record too large, invalid record, invalid topic,
 * serialization, authorization (topic, cluster, transactional id), policy violation, unsupported
 * message format, invalid acks. Only those are counted.
 *
 * <p>Everything else is NEVER counted and the row is retried forever, as during an outage: every
 * {@link RetriableException} (leader election, not enough replicas, request timeout, network),
 * Kafka's own {@code TimeoutException}, the relay's {@code get()} timeout, I/O errors, producer
 * session errors (out-of-order sequence, fenced or unknown producer), {@code UnknownServerException},
 * a bare {@code KafkaException}, and any type not listed here: unknown is never the row's fault.
 */
final class SendFailureClassifier {

    private static final List<Class<? extends Throwable>> PERMANENT = List.of(
            RecordTooLargeException.class,
            RecordBatchTooLargeException.class,
            InvalidRecordException.class,
            InvalidTopicException.class,
            SerializationException.class,
            AuthorizationException.class,
            PolicyViolationException.class,
            UnsupportedForMessageFormatException.class,
            InvalidRequiredAcksException.class);

    private SendFailureClassifier() {}

    /** True only if some cause in the chain is a listed permanent Kafka error and none is retriable. */
    static boolean isPermanent(Throwable e) {
        boolean permanent = false;
        int depth = 0;
        for (Throwable t = e; t != null && depth < 16; t = t.getCause(), depth++) {
            if (t instanceof RetriableException) {
                return false;
            }
            for (Class<? extends Throwable> c : PERMANENT) {
                if (c.isInstance(t)) {
                    permanent = true;
                }
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return permanent;
    }
}
