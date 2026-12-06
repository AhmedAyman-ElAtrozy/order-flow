package com.orderflow.inventory.messaging;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.messaging.Envelopes.Line;
import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.ReservationRepository.Status;
import com.orderflow.inventory.persistence.RetentionJob;
import com.orderflow.inventory.persistence.StockRepository;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Task 28, the replay-safety rule (ADR-048): once retention has pruned an event's inbox row, a
 * replay of that record (a redelivery, or scripts/dlq.ps1 replay) is no longer caught by the
 * inbox, and it must STILL change nothing. Inventory's handlers guarantee it:
 * {@code reservations UNIQUE(order_id)} for OrderCreated, and the status-guarded
 * {@code WHERE status='RESERVED'} release and commit for OrderCancelled and OrderConfirmed.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class ReplayAfterPruneTest {

    static KafkaTestSupport kafka;

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry r) {
        kafka = KafkaTestSupport.create("prune");
        r.add("inventory.kafka.orders-topic", () -> kafka.ordersTopic);
        r.add("inventory.kafka.dlq-topic", () -> kafka.dlqTopic);
        r.add("inventory.kafka.group-id", () -> kafka.groupId);
        r.add("inventory.kafka.consumer-enabled", () -> "true");
    }

    @Autowired StockRepository stock;
    @Autowired ReservationRepository reservations;
    @Autowired OutboxRepository outbox;
    @Autowired InboxRepository inbox;
    @Autowired RetentionJob retention;
    @Autowired JdbcClient jdbc;
    @Autowired KafkaListenerEndpointRegistry registry;

    @AfterAll
    void stop() {
        registry.stop();
        kafka.close();
    }

    private RecordMetadata send(UUID order, String value) {
        return kafka.send(0, order.toString(), value);
    }

    private void awaitCommitted(RecordMetadata last) {
        await("consumed up to offset " + last.offset(), Duration.ofSeconds(30), () -> kafka.committed(0) == last.offset() + 1);
    }

    @Test
    void replaysAfterTheInboxWasPrunedChangeNothing() {
        String sku = TestData.sku();
        stock.upsert(sku, 10);
        UUID confirmed = UUID.randomUUID();
        UUID cancelled = UUID.randomUUID();
        Map<UUID, String> sent = new LinkedHashMap<>(); // eventId -> exact bytes, in send order
        UUID e1 = UUID.randomUUID(), e2 = UUID.randomUUID(), e3 = UUID.randomUUID(), e4 = UUID.randomUUID();
        sent.put(e1, Envelopes.orderCreated(e1, confirmed, UUID.randomUUID(), List.of(new Line(sku, 2))));
        sent.put(e2, Envelopes.orderConfirmed(e2, confirmed, UUID.randomUUID()));
        sent.put(e3, Envelopes.orderCreated(e3, cancelled, UUID.randomUUID(), List.of(new Line(sku, 3))));
        sent.put(e4, Envelopes.orderCancelled(e4, cancelled, UUID.randomUUID(), "CUSTOMER"));
        Map<UUID, UUID> orderOf = Map.of(e1, confirmed, e2, confirmed, e3, cancelled, e4, cancelled);

        RecordMetadata last = null;
        for (var e : sent.entrySet()) {
            last = send(orderOf.get(e.getKey()), e.getValue());
        }
        awaitCommitted(last);
        assertThat(reservations.findByOrderId(confirmed).orElseThrow().status()).isEqualTo(Status.COMMITTED);
        assertThat(reservations.findByOrderId(cancelled).orElseThrow().status()).isEqualTo(Status.RELEASED);
        assertThat(stock.available(sku)).as("2 committed, 3 reserved then released").contains(8);
        int outboxConfirmed = outbox.forOrder(confirmed.toString()).size();
        int outboxCancelled = outbox.forOrder(cancelled.toString()).size();

        // retention prunes the four inbox rows (backdated past a horizon no real row reaches)
        jdbc.sql("UPDATE processed_events SET processed_at = now() - interval '400 days' WHERE event_id = ANY(:ids)")
                .param("ids", sent.keySet().toArray(UUID[]::new)).update();
        RetentionJob.Result pruned = retention.runOnce(Duration.ofDays(399), Duration.ofDays(399), 100);
        assertThat(pruned.processedEvents()).isGreaterThanOrEqualTo(4);
        assertThat(sent.keySet()).noneMatch(inbox::contains);

        // the same four records again, byte for byte (what a replay or a redelivery delivers)
        for (var e : sent.entrySet()) {
            last = send(orderOf.get(e.getKey()), e.getValue());
        }
        awaitCommitted(last);

        assertThat(stock.available(sku)).as("no second reserve, release or commit").contains(8);
        assertThat(reservations.findByOrderId(confirmed).orElseThrow().status()).isEqualTo(Status.COMMITTED);
        assertThat(reservations.findByOrderId(cancelled).orElseThrow().status()).isEqualTo(Status.RELEASED);
        assertThat(outbox.forOrder(confirmed.toString())).as("no new event for the confirmed order").hasSize(outboxConfirmed);
        assertThat(outbox.forOrder(cancelled.toString())).as("no second InventoryReleased").hasSize(outboxCancelled);
        assertThat(kafka.readDlq(1, Duration.ofSeconds(3))).as("nothing dead-lettered").isEmpty();
    }
}
