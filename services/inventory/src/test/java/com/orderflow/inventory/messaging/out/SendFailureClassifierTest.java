package com.orderflow.inventory.messaging.out;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.ConnectException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.common.InvalidRecordException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.CorruptRecordException;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.InvalidRequiredAcksException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownServerException;
import org.apache.kafka.common.errors.UnsupportedForMessageFormatException;
import org.junit.jupiter.api.Test;

/**
 * Gate #3 (ADR-050): only a PERMANENT send error (the record, its topic or our permission can
 * never succeed) counts toward quarantine. The values are the real Kafka client exception types,
 * wrapped in the ExecutionException that {@code producer.send(..).get()} throws.
 */
class SendFailureClassifierTest {

    private static Exception asFromGet(Throwable cause) {
        return new ExecutionException(cause);
    }

    @Test
    void recordTopicAndAuthorizationErrorsArePermanent() {
        List<Throwable> permanent = List.of(
                new RecordTooLargeException("The message is 1100123 bytes when serialized which is larger than 1048576"),
                new RecordBatchTooLargeException("batch too large"),
                new InvalidRecordException("invalid record"),
                new InvalidTopicException("invalid topic"),
                new SerializationException("cannot serialize"),
                new TopicAuthorizationException(Set.of("orderflow.inventory.v1")),
                new ClusterAuthorizationException("cluster"),
                new PolicyViolationException("policy"),
                new UnsupportedForMessageFormatException("format"),
                new InvalidRequiredAcksException("acks"));
        for (Throwable t : permanent) {
            assertThat(SendFailureClassifier.isPermanent(asFromGet(t))).as(t.getClass().getSimpleName()).isTrue();
            assertThat(SendFailureClassifier.isPermanent(t)).as(t.getClass().getSimpleName() + " unwrapped").isTrue();
        }
    }

    @Test
    void retriableTimeoutNetworkProducerStateAndUnknownErrorsAreNeverPermanent() {
        List<Throwable> transientOrUnknown = List.of(
                new LeaderNotAvailableException("election"),
                new NotLeaderOrFollowerException("moved"),
                new NotEnoughReplicasException("isr"),
                new CorruptRecordException("crc"),
                new NetworkException("disconnected"),
                new TimeoutException("Expiring 1 record(s) after 10000 ms"),
                new UnknownServerException("unknown"),
                new OutOfOrderSequenceException("sequence"),
                new InvalidProducerEpochException("epoch"),
                new KafkaException("a generic client error"),
                new java.util.concurrent.TimeoutException("get() timed out"),
                new ConnectException("Connection refused"),
                new IOException("broken pipe"),
                new IllegalStateException("an error nobody classified"));
        for (Throwable t : transientOrUnknown) {
            assertThat(SendFailureClassifier.isPermanent(asFromGet(t))).as(t.getClass().getSimpleName()).isFalse();
            assertThat(SendFailureClassifier.isPermanent(t)).as(t.getClass().getSimpleName() + " unwrapped").isFalse();
        }
        assertThat(SendFailureClassifier.isPermanent(null)).isFalse();
    }
}
