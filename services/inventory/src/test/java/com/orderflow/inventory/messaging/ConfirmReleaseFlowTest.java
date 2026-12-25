package com.orderflow.inventory.messaging;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.ContractValidator;
import com.orderflow.inventory.TestData;
import com.orderflow.inventory.messaging.Envelopes.Line;
import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository.Row;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.ReservationRepository.Status;
import com.orderflow.inventory.persistence.StockRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.producer.RecordMetadata;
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

/**
 * Task 17 through a real broker: OrderCancelled releases, OrderConfirmed commits. This tests
 * Inventory's consumer in isolation on temporary topics, so it builds its INPUT envelopes itself
 * (a test fixture, not a stand-in for a missing producer: since Task 20 the Orchestrator emits the
 * real OrderConfirmed after a confirmed payment) and VALIDATES each one against contracts/schemas
 * before sending it.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class ConfirmReleaseFlowTest {

    static KafkaTestSupport kafka;

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry r) {
        kafka = KafkaTestSupport.create("flow");
        r.add("inventory.kafka.orders-topic", () -> kafka.ordersTopic);
        r.add("inventory.kafka.dlq-topic", () -> kafka.dlqTopic);
        r.add("inventory.kafka.group-id", () -> kafka.groupId);
        r.add("inventory.kafka.consumer-enabled", () -> "true");
    }

    @Autowired StockRepository stock;
    @Autowired ReservationRepository reservations;
    @Autowired OutboxRepository outbox;
    @Autowired InboxRepository inbox;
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
    void stop() {
        registry.stop();
        kafka.close();
    }

    private String sku(int available) {
        String s = TestData.sku();
        skus.add(s);
        stock.upsert(s, available);
        return s;
    }

    private UUID newId(List<UUID> into) {
        UUID id = UUID.randomUUID();
        into.add(id);
        return id;
    }

    /** Validates the envelope against contracts/ first, then sends it and waits until it is consumed. */
    private void sendAndWait(UUID orderId, String envelope) throws Exception {
        ContractValidator.validate(List.of(envelope));
        RecordMetadata md = kafka.send(null, orderId.toString(), envelope);
        await("record consumed and committed", Duration.ofSeconds(30), () -> kafka.committed(md.partition()) >= md.offset() + 1);
    }

    private List<Row> released(UUID orderId) {
        return outbox.forOrder(orderId.toString()).stream().filter(r -> r.eventType().equals("InventoryReleased")).toList();
    }

    @Test
    void cancelAfterReserveReleasesStockExactlyOnceEvenWhenRedelivered() throws Exception {
        String s = sku(10);
        UUID o = newId(orders);
        UUID corr = UUID.randomUUID();
        sendAndWait(o, Envelopes.orderCreated(newId(events), o, corr, List.of(new Line(s, 3))));
        assertThat(stock.available(s)).contains(7);

        UUID cancel = newId(events);
        String cancelled = Envelopes.orderCancelled(cancel, o, UUID.randomUUID(), "CUSTOMER");
        sendAndWait(o, cancelled);
        assertThat(stock.available(s)).as("released").contains(10);
        assertThat(reservations.findByOrderId(o).orElseThrow().status()).isEqualTo(Status.RELEASED);
        assertThat(released(o)).as("one InventoryReleased").hasSize(1);
        assertThat(released(o).get(0).payload()).contains("\"causationId\":\"" + cancel + "\"");

        sendAndWait(o, cancelled); // the same OrderCancelled redelivered (same eventId)
        sendAndWait(o, Envelopes.orderCancelled(newId(events), o, UUID.randomUUID(), "CUSTOMER")); // and a new eventId
        assertThat(stock.available(s)).as("restored nothing more").contains(10);
        assertThat(released(o)).as("still exactly one InventoryReleased").hasSize(1);
    }

    @Test
    void confirmCommitsAndALaterCancelIsANoOp() throws Exception {
        String s = sku(10);
        UUID o = newId(orders);
        sendAndWait(o, Envelopes.orderCreated(newId(events), o, UUID.randomUUID(), List.of(new Line(s, 4))));

        sendAndWait(o, Envelopes.orderConfirmed(newId(events), o, UUID.randomUUID()));
        assertThat(reservations.findByOrderId(o).orElseThrow().status()).isEqualTo(Status.COMMITTED);
        assertThat(stock.available(s)).as("committed units stay taken").contains(6);

        sendAndWait(o, Envelopes.orderCancelled(newId(events), o, UUID.randomUUID(), "OPS"));
        assertThat(reservations.findByOrderId(o).orElseThrow().status()).isEqualTo(Status.COMMITTED);
        assertThat(stock.available(s)).as("cancel after commit changes nothing").contains(6);
        assertThat(released(o)).isEmpty();
    }

    @Test
    void aCommitAfterAReleaseIsANoOp() throws Exception {
        String s = sku(10);
        UUID o = newId(orders);
        sendAndWait(o, Envelopes.orderCreated(newId(events), o, UUID.randomUUID(), List.of(new Line(s, 2))));
        sendAndWait(o, Envelopes.orderCancelled(newId(events), o, UUID.randomUUID(), "CUSTOMER"));
        assertThat(stock.available(s)).contains(10);

        sendAndWait(o, Envelopes.orderConfirmed(newId(events), o, UUID.randomUUID()));
        assertThat(reservations.findByOrderId(o).orElseThrow().status()).isEqualTo(Status.RELEASED);
        assertThat(stock.available(s)).contains(10);
    }

    /**
     * D-82 through real Kafka: the order's OrderCreated was dead-lettered, so Inventory reads
     * OrderCancelled first; scripts/dlq.ps1 replay then puts the OrderCreated behind it.
     */
    @Test
    void anOrderCreatedReplayedAfterItsCancelTakesNoStock() throws Exception {
        String s = sku(10);
        UUID o = newId(orders);
        sendAndWait(o, Envelopes.orderCancelled(newId(events), o, UUID.randomUUID(), "CUSTOMER"));
        UUID createdId = newId(events);
        String created = Envelopes.orderCreated(createdId, o, UUID.randomUUID(), List.of(new Line(s, 3)));
        sendAndWait(o, created);
        sendAndWait(o, created); // replayed twice

        assertThat(inbox.contains(createdId)).as("the replay was handled").isTrue();
        assertThat(stock.available(s)).as("no stock taken for a cancelled order").contains(10);
        assertThat(reservations.findByOrderId(o).orElseThrow().status()).isEqualTo(Status.REJECTED);
        assertThat(outbox.forOrder(o.toString())).as("nothing emitted").isEmpty();
    }

    /**
     * The Orchestrator expired the order while Inventory had not answered yet: Inventory then reads
     * OrderCreated (and reserves) and OrderCancelled(EXPIRED) right after it, on the same
     * partition, so the order ends with its stock released.
     */
    @Test
    void anExpiredPendingOrderThatGotAReservationEndsWithItsStockReleased() throws Exception {
        String s = sku(5);
        UUID o = newId(orders);
        String created = Envelopes.orderCreated(newId(events), o, UUID.randomUUID(), List.of(new Line(s, 5)));
        String expired = Envelopes.orderCancelled(newId(events), o, UUID.randomUUID(), "EXPIRED");
        ContractValidator.validate(List.of(created, expired));
        kafka.send(null, o.toString(), created);
        RecordMetadata md = kafka.send(null, o.toString(), expired);
        await("both consumed", Duration.ofSeconds(30), () -> kafka.committed(md.partition()) >= md.offset() + 1);

        assertThat(stock.available(s)).as("reserved, then released").contains(5);
        assertThat(reservations.findByOrderId(o).orElseThrow().status()).isEqualTo(Status.RELEASED);
        assertThat(outbox.forOrder(o.toString())).extracting(Row::eventType).containsExactly("InventoryReserved", "InventoryReleased");
    }
}
