package com.orderflow.inventory.messaging.out;

import com.orderflow.inventory.domain.EventMeta;
import com.orderflow.inventory.domain.InventoryEventWriter;
import com.orderflow.inventory.messaging.KafkaTestSupport;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Relay tests publish to the REAL orderflow.inventory.v1 (the outbox CHECK pins the topic). A
 * reader captures the end offsets BEFORE the test and later reads only what came after, matching
 * the test's own eventIds (ADR-031).
 */
final class RelayTestSupport {

    static final String TOPIC = "orderflow.inventory.v1";
    private static final Pattern EVENT_ID = Pattern.compile("\"eventId\":\"([0-9a-f-]{36})\"");

    private RelayTestSupport() {}

    /** Writes n contract-valid InventoryReleased rows for one order (same key, same partition), in seq order. */
    static List<UUID> writeRows(InventoryEventWriter writer, PlatformTransactionManager txm, UUID orderId, int n) {
        List<UUID> ids = new ArrayList<>();
        TransactionTemplate tx = new TransactionTemplate(txm);
        for (int i = 0; i < n; i++) {
            ids.add(tx.execute(s -> writer.released(new EventMeta(UUID.randomUUID(), orderId, UUID.randomUUID()))));
        }
        return ids;
    }

    static int unpublished(JdbcClient jdbc, Collection<UUID> eventIds) {
        return jdbc.sql("SELECT count(*)::int FROM outbox WHERE published_at IS NULL AND event_id = ANY(:ids)")
                .param("ids", eventIds.toArray(UUID[]::new)).query(Integer.class).single();
    }

    static void deleteRows(JdbcClient jdbc, Collection<UUID> eventIds) {
        jdbc.sql("DELETE FROM outbox WHERE event_id = ANY(:ids)").param("ids", eventIds.toArray(UUID[]::new)).update();
    }

    static String eventIdOf(byte[] value) {
        Matcher m = EVENT_ID.matcher(new String(value, StandardCharsets.UTF_8));
        return m.find() ? m.group(1) : null;
    }

    /** Reads the real topic from the offsets that were at the end when it was created. */
    static final class TopicReader implements AutoCloseable {
        private final KafkaConsumer<byte[], byte[]> consumer;

        TopicReader() {
            Properties c = new Properties();
            c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaTestSupport.BROKERS);
            c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
            consumer = new KafkaConsumer<>(c);
            List<TopicPartition> parts = consumer.partitionsFor(TOPIC).stream()
                    .map(p -> new TopicPartition(TOPIC, p.partition())).toList();
            consumer.assign(parts);
            Map<TopicPartition, Long> end = consumer.endOffsets(parts);
            end.forEach(consumer::seek);
        }

        /** Every record (in arrival order) whose eventId is in ids, polling until `expected` such records or the timeout. */
        List<ConsumerRecord<byte[], byte[]>> read(Set<String> ids, int expected, Duration timeout) {
            List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
            long deadline = System.nanoTime() + timeout.toNanos();
            while (out.size() < expected && System.nanoTime() < deadline) {
                for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(300))) {
                    if (ids.contains(eventIdOf(r.value()))) {
                        out.add(r);
                    }
                }
            }
            return out;
        }

        /** Like read(), then keeps polling for `settle` to catch any extra copies (duplicates). */
        List<ConsumerRecord<byte[], byte[]>> readAndSettle(Set<String> ids, int expected, Duration timeout, Duration settle) {
            List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>(read(ids, expected, timeout));
            out.addAll(read(ids, Integer.MAX_VALUE, settle));
            return out;
        }

        @Override
        public void close() {
            consumer.close(Duration.ofSeconds(5));
        }
    }

    static Set<String> strings(Collection<UUID> ids) {
        Set<String> s = new HashSet<>();
        ids.forEach(i -> s.add(i.toString()));
        return s;
    }
}
