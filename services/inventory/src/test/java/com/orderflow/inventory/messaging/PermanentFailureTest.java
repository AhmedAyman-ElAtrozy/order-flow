package com.orderflow.inventory.messaging;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.messaging.Envelopes.Line;
import com.orderflow.inventory.messaging.in.FailEventHook;
import com.orderflow.inventory.messaging.in.RetryAttemptObserver;
import com.orderflow.inventory.persistence.OutboxRepository;
import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.StockRepository;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Task 28: a valid envelope whose handler fails PERMANENTLY is tried {@code permanentMaxAttempts}
 * times with growing back-off, then goes to the DLQ byte-identical with its headers, and its
 * offset is committed: the record behind it on the same partition is processed.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles("test")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class PermanentFailureTest {

    static KafkaTestSupport kafka;
    static final UUID POISON_EVENT = UUID.randomUUID();

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry r) {
        kafka = KafkaTestSupport.create("permanent");
        r.add("inventory.kafka.orders-topic", () -> kafka.ordersTopic);
        r.add("inventory.kafka.dlq-topic", () -> kafka.dlqTopic);
        r.add("inventory.kafka.group-id", () -> kafka.groupId);
        r.add("inventory.kafka.consumer-enabled", () -> "true");
        r.add("inventory.kafka.permanent-max-attempts", () -> "5");
        // the production default: 500, 1000, 2000, 4000 ms, well above the container's re-poll
        // granularity, so the growth is measurable (100 ms steps were not)
        r.add("inventory.kafka.permanent-retry-initial-ms", () -> "500");
        r.add("inventory.test.fail-event-ids", POISON_EVENT::toString);
    }

    @Autowired StockRepository stock;
    @Autowired ReservationRepository reservations;
    @Autowired InboxRepository inbox;
    @Autowired KafkaListenerEndpointRegistry registry;
    @Autowired RetryAttemptObserver retryObserver;
    @Autowired FailEventHook failEventHook;
    @Autowired OutboxRepository outbox;

    @AfterAll
    void stop() {
        registry.stop();
        kafka.close();
    }

    @Test
    void permanentFailureGoesToTheDlqAfterBoundedRetriesAndThePartitionKeepsMoving() {
        String sku = TestData.sku();
        stock.upsert(sku, 10);
        List<long[]> attempts = Collections.synchronizedList(new ArrayList<>());
        retryObserver.subscribe((rec, ex, attempt) -> attempts.add(new long[] {attempt, System.nanoTime()}));

        // Wait for a stable group first (D-78, same cause as D-72): CI saw [1, 2, 3, 1, 2, 3, 4, 5]
        // when a consumer joined mid-retry and the rebalance restarted the poison record's counter.
        KafkaTestSupport.awaitStableGroup(registry, 3);

        UUID poisonOrder = UUID.randomUUID();
        UUID behindOrder = UUID.randomUUID();
        String poisonValue = Envelopes.orderCreated(POISON_EVENT, poisonOrder, UUID.randomUUID(), List.of(new Line(sku, 1)));
        RecordMetadata poison = kafka.send(0, poisonOrder.toString(), poisonValue);
        RecordMetadata behind = kafka.send(0, behindOrder.toString(),
                Envelopes.orderCreated(UUID.randomUUID(), behindOrder, UUID.randomUUID(), List.of(new Line(sku, 2))));

        await("offsets advance past the poison and the record behind it", Duration.ofSeconds(60),
                () -> kafka.committed(0) == behind.offset() + 1);

        assertThat(reservations.findByOrderId(behindOrder)).as("the record behind the poison was processed").isPresent();
        assertThat(reservations.findByOrderId(poisonOrder)).as("the poison record changed nothing").isEmpty();
        assertThat(inbox.contains(POISON_EVENT)).as("no inbox row: a fixed replay must still apply").isFalse();
        assertThat(stock.available(sku)).contains(10 - 2);

        // 5 failed deliveries (the retry listener reports each one, the last just before the DLQ),
        // with growing back-off between them
        List<long[]> seen = List.copyOf(attempts);
        assertThat(seen.stream().map(a -> a[0]).toList()).containsExactly(1L, 2L, 3L, 4L, 5L);
        long g1 = seen.get(1)[1] - seen.get(0)[1];
        long g2 = seen.get(2)[1] - seen.get(1)[1];
        long g3 = seen.get(3)[1] - seen.get(2)[1];
        assertThat(g2).as("back-off grows").isGreaterThan(g1);
        assertThat(g3).as("back-off grows").isGreaterThan(g2);

        List<ConsumerRecord<byte[], byte[]>> dlq = kafka.readDlq(1, Duration.ofSeconds(30));
        assertThat(dlq).hasSize(1);
        ConsumerRecord<byte[], byte[]> r = dlq.get(0);
        assertThat(r.key()).isEqualTo(poisonOrder.toString().getBytes(StandardCharsets.UTF_8));
        assertThat(Arrays.equals(r.value(), poisonValue.getBytes(StandardCharsets.UTF_8))).as("byte-identical value").isTrue();
        assertThat(header(r, "x-dlq-reason")).isEqualTo("HANDLER_FAILED");
        assertThat(header(r, "x-dlq-attempts")).isEqualTo("5");
        assertThat(header(r, "x-original-topic")).isEqualTo(kafka.ordersTopic);
        assertThat(header(r, "x-original-partition")).isEqualTo("0");
        assertThat(header(r, "x-original-offset")).isEqualTo(Long.toString(poison.offset()));
        assertThat(header(r, "x-dlq-consumer")).isEqualTo(kafka.groupId);
        assertThat(header(r, "x-dlq-error")).contains("IllegalStateException").doesNotContain("\n").doesNotContain("at com.");
        assertThat(header(r, "x-dlq-error").length()).isLessThanOrEqualTo(300);

        // Replay after the cause is removed (what scripts/dlq.ps1 replay does: the original key
        // and value bytes to x-original-topic / x-original-partition): applied exactly once.
        failEventHook.heal(POISON_EVENT.toString());
        RecordMetadata replay1 = kafka.send(Integer.valueOf(header(r, "x-original-partition")), r.key(), r.value());
        await("the replay is consumed", Duration.ofSeconds(30), () -> kafka.committed(0) == replay1.offset() + 1);
        assertThat(reservations.findByOrderId(poisonOrder)).as("the replayed record was applied").isPresent();
        assertThat(stock.available(sku)).contains(10 - 2 - 1);
        assertThat(outbox.forOrder(poisonOrder.toString())).as("one InventoryReserved").hasSize(1);

        RecordMetadata replay2 = kafka.send(0, r.key(), r.value()); // replayed twice by mistake
        await("the second replay is consumed", Duration.ofSeconds(30), () -> kafka.committed(0) == replay2.offset() + 1);
        assertThat(stock.available(sku)).as("the inbox drops the second replay").contains(10 - 2 - 1);
        assertThat(outbox.forOrder(poisonOrder.toString())).hasSize(1);
    }

    private static String header(ConsumerRecord<byte[], byte[]> r, String key) {
        Header h = r.headers().lastHeader(key);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}
