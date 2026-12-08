package com.orderflow.inventory.messaging;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;

/**
 * Real Kafka for tests (the compose broker on 127.0.0.1:9092). Each test class gets its own
 * temporary topics (3 partitions, like the real ones) and consumer group, and deletes them
 * afterwards (ADR-030: same reasoning as the platform probe topic, ADR-006).
 */
public final class KafkaTestSupport implements AutoCloseable {

    public static final String BROKERS = System.getenv().getOrDefault("KAFKA_BROKERS", "127.0.0.1:9092");

    public final String ordersTopic;
    public final String dlqTopic;
    public final String groupId;
    private final Admin admin;
    private final KafkaProducer<byte[], byte[]> producer;

    private KafkaTestSupport(String prefix) {
        String id = UUID.randomUUID().toString().substring(0, 8);
        this.ordersTopic = "test." + prefix + "." + id;
        this.dlqTopic = ordersTopic + ".dlq";
        this.groupId = "test-" + prefix + "-" + id;
        Properties a = new Properties();
        a.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BROKERS);
        this.admin = Admin.create(a);
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKERS);
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        this.producer = new KafkaProducer<>(p);
    }

    /** Creates the topic pair. Call from a static @DynamicPropertySource method. */
    public static KafkaTestSupport create(String prefix) {
        KafkaTestSupport k = new KafkaTestSupport(prefix);
        try {
            k.admin.createTopics(List.of(new NewTopic(k.ordersTopic, 3, (short) 1), new NewTopic(k.dlqTopic, 3, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("cannot create test topics (is the platform up?)", e);
        }
        return k;
    }

    /** Sends and waits for the broker ack. A null partition lets the key choose it. */
    public RecordMetadata send(Integer partition, byte[] key, byte[] value) {
        try {
            return producer.send(new ProducerRecord<>(ordersTopic, partition, key, value)).get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public RecordMetadata send(Integer partition, String key, String value) {
        return send(partition, key == null ? null : key.getBytes(StandardCharsets.UTF_8), value.getBytes(StandardCharsets.UTF_8));
    }

    /** Reads every record currently on the DLQ topic (fresh group, from the beginning). */
    public List<ConsumerRecord<byte[], byte[]>> readDlq(int expected, Duration timeout) {
        Properties c = new Properties();
        c.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKERS);
        c.put(ConsumerConfig.GROUP_ID_CONFIG, "dlq-reader-" + UUID.randomUUID());
        c.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        c.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        c.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        c.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(c)) {
            consumer.subscribe(List.of(dlqTopic));
            long deadline = System.nanoTime() + timeout.toNanos();
            while (out.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach(out::add);
            }
        }
        return out;
    }

    /** Sum of the group's committed offsets over all partitions of the orders topic (0 if none). */
    public long committedTotal() {
        try {
            Map<TopicPartition, OffsetAndMetadata> m =
                    admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS);
            return m.entrySet().stream()
                    .filter(e -> e.getKey().topic().equals(ordersTopic) && e.getValue() != null)
                    .mapToLong(e -> e.getValue().offset())
                    .sum();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** The group's committed offset for one partition of the orders topic (0 if none). */
    public long committed(int partition) {
        try {
            OffsetAndMetadata m = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)
                    .get(new TopicPartition(ordersTopic, partition));
            return m == null ? 0 : m.offset();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static void await(String what, Duration timeout, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new AssertionError("timed out waiting for: " + what);
    }

    /**
     * Waits until the listener container's consumer group is STABLE: {@code consumers} consumers,
     * each owning exactly one partition, seen twice in a row 500 ms apart (D-72, D-78).
     *
     * <p>Call it before a test counts retry attempts. The container's consumers join the group at
     * different times; a later join rebalances, and a revoked partition gives its in-flight record a
     * fresh retry state, so the attempt counter rightly starts again at 1. That is Kafka semantics,
     * not a product bug, but it breaks any assertion on the attempt sequence (CI saw [1, 2, 3, 1]
     * and [1, 2, 3, 1, 2, 3, 4, 5]).
     */
    public static void awaitStableGroup(KafkaListenerEndpointRegistry registry, int consumers) {
        int[] stableChecks = {0};
        await("the consumer group is stable: " + consumers + " consumers, one partition each", Duration.ofSeconds(60), () -> {
            MessageListenerContainer c = registry.getListenerContainers().iterator().next();
            Map<String, Collection<TopicPartition>> byClient = c instanceof ConcurrentMessageListenerContainer<?, ?> cc
                    ? cc.getAssignmentsByClientId()
                    : null;
            if (!oneConsumerPerPartition(byClient, consumers)) {
                stableChecks[0] = 0;
                return false;
            }
            if (++stableChecks[0] < 2) {
                sleepMs(500);
                return false;
            }
            return true;
        });
    }

    /** True when there are exactly {@code consumers} consumers and each owns exactly one partition. */
    static boolean oneConsumerPerPartition(Map<String, ? extends Collection<TopicPartition>> byClient, int consumers) {
        return byClient != null && byClient.size() == consumers
                && byClient.values().stream().allMatch(p -> p != null && p.size() == 1);
    }

    private static void sleepMs(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        producer.close(Duration.ofSeconds(5));
        try {
            admin.deleteTopics(Set.of(ordersTopic, dlqTopic)).all().get(30, TimeUnit.SECONDS);
            admin.deleteConsumerGroups(List.of(groupId)).all().get(30, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // best effort: a leftover test topic does not affect the real ones
        }
        admin.close(Duration.ofSeconds(5));
    }
}
