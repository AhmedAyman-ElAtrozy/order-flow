package com.orderflow.inventory.messaging;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.messaging.Envelopes.Line;
import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository.Row;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.StockRepository;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** The orders consumer end to end, on a real broker and the real Postgres. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OrdersConsumerTest {

    static KafkaTestSupport kafka;

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry r) {
        kafka = KafkaTestSupport.create("orders");
        r.add("inventory.kafka.orders-topic", () -> kafka.ordersTopic);
        r.add("inventory.kafka.dlq-topic", () -> kafka.dlqTopic);
        r.add("inventory.kafka.group-id", () -> kafka.groupId);
        r.add("inventory.kafka.consumer-enabled", () -> "true");
    }

    @Autowired StockRepository stock;
    @Autowired ReservationRepository reservations;
    @Autowired InboxRepository inbox;
    @Autowired OutboxRepository outbox;
    @Autowired JdbcClient jdbc;
    @Autowired KafkaListenerEndpointRegistry registry;

    private final List<UUID> orders = new ArrayList<>();
    private final List<UUID> events = new ArrayList<>();
    private final List<String> skus = new ArrayList<>();

    @AfterEach
    void cleanUp() {
        orders.forEach(o -> TestData.deleteOrder(jdbc, o));
        TestData.deleteEvents(jdbc, events.toArray(UUID[]::new));
        TestData.deleteSkus(jdbc, skus.toArray(String[]::new));
    }

    @AfterAll
    void stopAndDeleteTopics() {
        registry.stop();
        kafka.close();
    }

    private String sku(int available) {
        String s = TestData.sku();
        skus.add(s);
        stock.upsert(s, available);
        return s;
    }

    private UUID order() {
        UUID o = UUID.randomUUID();
        orders.add(o);
        return o;
    }

    private UUID event() {
        UUID e = UUID.randomUUID();
        events.add(e);
        return e;
    }

    private List<Row> outboxOf(UUID orderId) {
        return outbox.forOrder(orderId.toString());
    }

    @Test
    void orderCreatedReservesStockAndWritesInventoryReserved() {
        String s = sku(10);
        UUID orderId = order();
        UUID ev = event();
        UUID corr = UUID.randomUUID();
        kafka.send(null, orderId.toString(), Envelopes.orderCreated(ev, orderId, corr, List.of(new Line(s, 3))));

        await("InventoryReserved in the outbox", Duration.ofSeconds(30), () -> !outboxOf(orderId).isEmpty());
        Row row = outboxOf(orderId).get(0);
        assertThat(row.eventType()).isEqualTo("InventoryReserved");
        assertThat(row.payload()).contains("\"causationId\":\"" + ev + "\"").contains("\"correlationId\":\"" + corr + "\"");
        assertThat(stock.available(s)).contains(7);
        assertThat(inbox.contains(ev)).isTrue();
    }

    @Test
    void orderCreatedOutOfStockWritesInventoryRejected() {
        String s = sku(1);
        UUID orderId = order();
        kafka.send(null, orderId.toString(), Envelopes.orderCreated(event(), orderId, UUID.randomUUID(), List.of(new Line(s, 5))));

        await("InventoryRejected in the outbox", Duration.ofSeconds(30), () -> !outboxOf(orderId).isEmpty());
        assertThat(outboxOf(orderId).get(0).eventType()).isEqualTo("InventoryRejected");
        assertThat(stock.available(s)).contains(1);
    }

    @Test
    void theSameRecordDeliveredTwiceChangesStockOnce() {
        String s = sku(10);
        UUID orderId = order();
        UUID ev = event();
        String value = Envelopes.orderCreated(ev, orderId, UUID.randomUUID(), List.of(new Line(s, 2)));
        kafka.send(null, orderId.toString(), value);
        RecordMetadata second = kafka.send(null, orderId.toString(), value); // identical bytes, same eventId: a redelivery
        await("both records consumed and committed", Duration.ofSeconds(30),
                () -> kafka.committed(second.partition()) >= second.offset() + 1);

        assertThat(stock.available(s)).as("decremented once").contains(8);
        assertThat(outboxOf(orderId)).hasSize(1);
    }

    @Test
    void poisonRecordsGoToTheDlqUnchangedWithHeadersAndTheConsumerContinues() {
        String s = sku(10);
        // Everything on partition 0, so "continues" means "the next offset on the same partition".
        Map<String, byte[]> sentValues = new HashMap<>();
        Map<String, String> expectedReason = new HashMap<>();
        Map<String, Long> sentOffset = new HashMap<>();

        String k1 = UUID.randomUUID().toString();
        byte[] notJson = "{\"eventId\": oops".getBytes(StandardCharsets.UTF_8);
        sentOffset.put(k1, kafka.send(0, k1.getBytes(StandardCharsets.UTF_8), notJson).offset());
        sentValues.put(k1, notJson);
        expectedReason.put(k1, "NOT_JSON");

        UUID o2 = order();
        Map<String, Object> noEventId = Envelopes.base("OrderCreated", event(), o2, UUID.randomUUID());
        noEventId.remove("eventId");
        noEventId.put("data", Map.of());
        String v2 = Envelopes.of(noEventId);
        sentOffset.put(o2.toString(), kafka.send(0, o2.toString(), v2).offset());
        sentValues.put(o2.toString(), v2.getBytes(StandardCharsets.UTF_8));
        expectedReason.put(o2.toString(), "ENVELOPE_INVALID");

        UUID o3 = order();
        String wrongKey = UUID.randomUUID().toString();
        String v3 = Envelopes.orderCreated(event(), o3, UUID.randomUUID(), List.of(new Line(s, 1)));
        sentOffset.put(wrongKey, kafka.send(0, wrongKey, v3).offset());
        sentValues.put(wrongKey, v3.getBytes(StandardCharsets.UTF_8));
        expectedReason.put(wrongKey, "KEY_MISMATCH");

        UUID o4 = order();
        UUID e4 = event();
        String v4 = Envelopes.orderCreated(e4, o4, UUID.randomUUID(), List.of(new Line(s, 1), new Line(s, 2)));
        sentOffset.put(o4.toString(), kafka.send(0, o4.toString(), v4).offset());
        sentValues.put(o4.toString(), v4.getBytes(StandardCharsets.UTF_8));
        expectedReason.put(o4.toString(), "HANDLER_FAILED");

        UUID o5 = order();
        kafka.send(0, o5.toString(), Envelopes.orderCreated(event(), o5, UUID.randomUUID(), List.of(new Line(s, 4))));

        await("the valid record after the poison ones is handled", Duration.ofSeconds(30), () -> !outboxOf(o5).isEmpty());
        assertThat(stock.available(s)).as("only the valid order took stock").contains(6);

        List<ConsumerRecord<byte[], byte[]>> dlq = kafka.readDlq(4, Duration.ofSeconds(30)).stream()
                .filter(r -> r.key() != null && expectedReason.containsKey(new String(r.key(), StandardCharsets.UTF_8)))
                .toList();
        assertThat(dlq).hasSize(4);
        for (ConsumerRecord<byte[], byte[]> r : dlq) {
            String key = new String(r.key(), StandardCharsets.UTF_8);
            assertThat(r.value()).as("value unchanged for %s", key).isEqualTo(sentValues.get(key));
            assertThat(header(r, "x-dlq-reason")).isEqualTo(expectedReason.get(key));
            assertThat(header(r, "x-dlq-error")).isNotBlank().doesNotContain("\n").doesNotContain("at com.");
            assertThat(header(r, "x-original-topic")).isEqualTo(kafka.ordersTopic);
            assertThat(header(r, "x-original-partition")).isEqualTo("0");
            assertThat(header(r, "x-original-offset")).isEqualTo(Long.toString(sentOffset.get(key)));
            assertThat(header(r, "x-dlq-consumer")).isEqualTo(kafka.groupId);
            assertThat(Instant.parse(header(r, "x-dlq-at"))).isBefore(Instant.now().plusSeconds(1));
        }
        assertThat(inbox.contains(e4)).as("the duplicate-SKU event left no inbox row").isFalse();
        assertThat(reservations.findByOrderId(o4)).isEmpty();
    }

    @Test
    void unknownTypesAndVersionsAreSkippedWithoutAnInboxRowAndTheConsumerContinues() {
        String s = sku(10);
        UUID o = order();
        UUID unknownType = event();
        Map<String, Object> shipped = Envelopes.base("OrderShipped", unknownType, o, UUID.randomUUID());
        shipped.put("data", Map.of("carrier", "x"));
        kafka.send(0, o.toString(), Envelopes.of(shipped));

        UUID v2 = event();
        Map<String, Object> created2 = Envelopes.base("OrderCreated", v2, o, UUID.randomUUID());
        created2.put("version", 2);
        created2.put("data", Map.of("anything", "new"));
        kafka.send(0, o.toString(), Envelopes.of(created2));

        // Routed since Task 17: a cancel with nothing to release is a handled no-op.
        UUID cancelNothing = event();
        kafka.send(0, o.toString(), Envelopes.orderCancelled(cancelNothing, o, UUID.randomUUID(), "CUSTOMER"));

        UUID next = order();
        kafka.send(0, next.toString(), Envelopes.orderCreated(event(), next, UUID.randomUUID(), List.of(new Line(s, 1))));

        await("the record after the skipped ones is handled", Duration.ofSeconds(30), () -> !outboxOf(next).isEmpty());
        assertThat(inbox.contains(unknownType)).as("unknown type: no processed_events row").isFalse();
        assertThat(inbox.contains(v2)).as("unknown version: no processed_events row").isFalse();
        assertThat(inbox.contains(cancelNothing)).as("OrderCancelled is routed now: it writes its inbox row").isTrue();
        assertThat(outboxOf(o)).as("nothing to release: no InventoryReleased").isEmpty();
        assertThat(kafka.readDlq(100, Duration.ofSeconds(3)).stream()
                .filter(r -> r.key() != null && new String(r.key(), StandardCharsets.UTF_8).equals(o.toString())))
                .as("skipped, not dead-lettered").isEmpty();
    }

    @Test
    void eventsForTheSameOrderAreHandledInOrder() {
        String s = sku(1000);
        List<UUID> batch = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            UUID o = order();
            batch.add(o);
            // First OrderCreated asks for 1, a second one (new eventId) for 2. In order, the first
            // reserves and the second is ALREADY_ANSWERED; out of order, the reservation would hold 2.
            kafka.send(null, o.toString(), Envelopes.orderCreated(event(), o, UUID.randomUUID(), List.of(new Line(s, 1))));
            kafka.send(null, o.toString(), Envelopes.orderCreated(event(), o, UUID.randomUUID(), List.of(new Line(s, 2))));
        }
        await("all 20 orders reserved", Duration.ofSeconds(60),
                () -> batch.stream().allMatch(o -> reservations.findByOrderId(o).isPresent()));
        await("all 40 events in the inbox", Duration.ofSeconds(60),
                () -> jdbc.sql("SELECT count(*) FROM processed_events WHERE event_id = ANY(:ids)")
                        .param("ids", events.toArray(UUID[]::new)).query(Long.class).single() == 40L);
        for (UUID o : batch) {
            UUID rid = reservations.findByOrderId(o).orElseThrow().id();
            assertThat(reservations.lines(rid)).as("order %s handled in order", o).containsExactly(new ReservationRepository.Line(s, 1));
        }
        assertThat(stock.available(s)).contains(1000 - 20);
    }

    private static String header(ConsumerRecord<byte[], byte[]> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}
