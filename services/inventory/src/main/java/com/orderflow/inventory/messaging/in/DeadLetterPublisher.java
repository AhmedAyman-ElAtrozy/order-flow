package com.orderflow.inventory.messaging.in;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Forwards a poison record to the DLQ (contracts/topics.md, ADR-012): the ORIGINAL key and value
 * bytes unchanged, plus the x-dlq-* / x-original-* headers, sent SYNCHRONOUSLY. It returns only
 * after the broker acknowledged; any failure is thrown, so the listener does not acknowledge the
 * source record and it is read again (nothing is lost).
 */
@Component
public class DeadLetterPublisher {

    private static final int MAX_ERROR_LEN = 300;

    private final KafkaTemplate<byte[], byte[]> dlqTemplate;
    private final InventoryKafkaProperties props;

    public DeadLetterPublisher(KafkaTemplate<byte[], byte[]> dlqTemplate, InventoryKafkaProperties props) {
        this.dlqTemplate = dlqTemplate;
        this.props = props;
    }

    public void publish(ConsumerRecord<byte[], byte[]> record, String reason, String error) {
        publish(record, reason, error, 1);
    }

    /** As above, with {@code x-dlq-attempts}: how many times the record was tried (Task 28). */
    public void publish(ConsumerRecord<byte[], byte[]> record, String reason, String error, int attempts) {
        ProducerRecord<byte[], byte[]> out = new ProducerRecord<>(props.dlqTopic(), null, record.key(), record.value());
        Headers h = out.headers();
        h.add("x-dlq-reason", bytes(reason));
        h.add("x-dlq-error", bytes(oneLine(error)));
        h.add("x-original-topic", bytes(record.topic()));
        h.add("x-original-partition", bytes(Integer.toString(record.partition())));
        h.add("x-original-offset", bytes(Long.toString(record.offset())));
        h.add("x-dlq-consumer", bytes(props.groupId()));
        h.add("x-dlq-at", bytes(Instant.now().truncatedTo(ChronoUnit.MILLIS).toString()));
        h.add("x-dlq-attempts", bytes(Integer.toString(attempts)));
        try {
            dlqTemplate.send(out).get(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while sending to the DLQ", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("DLQ send failed; the source record will be retried", e);
        }
    }

    /** One line, no stack trace, bounded length (it is a header, and it may be read by anyone with DLQ access). */
    static String oneLine(String s) {
        String t = s == null ? "" : s.replaceAll("[\\r\\n\\t]+", " ").trim();
        return t.length() <= MAX_ERROR_LEN ? t : t.substring(0, MAX_ERROR_LEN);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
