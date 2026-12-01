package com.orderflow.inventory.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.persistence.ReservationRepository.Line;
import com.orderflow.inventory.persistence.ReservationRepository.Status;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class RepositoriesTest {

    @Autowired JdbcClient jdbc;
    @Autowired StockRepository stock;
    @Autowired ReservationRepository reservations;
    @Autowired InboxRepository inbox;
    @Autowired OutboxRepository outbox;

    String sku;
    UUID orderId;
    UUID eventId;

    @BeforeEach
    void setUp() {
        sku = TestData.sku();
        orderId = UUID.randomUUID();
        eventId = UUID.randomUUID();
    }

    @AfterEach
    void cleanUp() {
        TestData.deleteOrder(jdbc, orderId);
        TestData.deleteEvents(jdbc, eventId);
        TestData.deleteSkus(jdbc, sku);
    }

    @Test
    void stockDecrementIsConditional() {
        stock.upsert(sku, 3);
        assertThat(stock.tryDecrement(sku, 2)).isTrue();
        assertThat(stock.available(sku)).contains(1);
        assertThat(stock.tryDecrement(sku, 2)).as("only 1 left").isFalse();
        assertThat(stock.available(sku)).as("a failed decrement changes nothing").contains(1);
        assertThat(stock.tryDecrement(sku, 1)).isTrue();
        assertThat(stock.available(sku)).contains(0);
    }

    @Test
    void unknownSkuIsNotDecrementedAndDoesNotExist() {
        assertThat(stock.tryDecrement(sku, 1)).isFalse();
        assertThat(stock.exists(sku)).isFalse();
        assertThat(stock.available(sku)).isEmpty();
    }

    @Test
    void incrementAndUpsert() {
        stock.upsert(sku, 1);
        stock.upsert(sku, 4);
        assertThat(stock.available(sku)).contains(4);
        assertThat(stock.increment(sku, 2)).isTrue();
        assertThat(stock.available(sku)).contains(6);
    }

    @Test
    void reservationSlotIsClaimedOncePerOrder() {
        stock.upsert(sku, 5);
        UUID first = UUID.randomUUID();
        assertThat(reservations.insertIfAbsent(first, orderId, Status.RESERVED)).isTrue();
        assertThat(reservations.insertIfAbsent(UUID.randomUUID(), orderId, Status.RESERVED)).as("UNIQUE(order_id)").isFalse();
        reservations.insertLine(first, new Line(sku, 2));

        assertThat(reservations.findByOrderId(orderId)).hasValueSatisfying(r -> {
            assertThat(r.id()).isEqualTo(first);
            assertThat(r.status()).isEqualTo(Status.RESERVED);
        });
        assertThat(reservations.lines(first)).containsExactly(new Line(sku, 2));
    }

    @Test
    void releaseHappensExactlyOnce() {
        UUID id = UUID.randomUUID();
        reservations.insertIfAbsent(id, orderId, Status.RESERVED);
        assertThat(reservations.markReleased(orderId)).contains(id);
        assertThat(reservations.markReleased(orderId)).as("second release matches no row").isEmpty();
        assertThat(reservations.markCommitted(orderId)).as("commit after release").isEmpty();
        assertThat(reservations.findByOrderId(orderId).orElseThrow().status()).isEqualTo(Status.RELEASED);
    }

    @Test
    void commitHappensExactlyOnceAndBlocksRelease() {
        UUID id = UUID.randomUUID();
        reservations.insertIfAbsent(id, orderId, Status.RESERVED);
        assertThat(reservations.markCommitted(orderId)).contains(id);
        assertThat(reservations.markCommitted(orderId)).isEmpty();
        assertThat(reservations.markReleased(orderId)).as("release after commit").isEmpty();
    }

    @Test
    void releaseOfAnUnknownOrderIsEmpty() {
        assertThat(reservations.markReleased(orderId)).isEmpty();
    }

    @Test
    void inboxDetectsDuplicates() {
        assertThat(inbox.contains(eventId)).isFalse();
        assertThat(inbox.tryInsert(eventId)).isTrue();
        assertThat(inbox.tryInsert(eventId)).as("duplicate").isFalse();
        assertThat(inbox.contains(eventId)).isTrue();
    }

    @Test
    void outboxKeepsTheExactPayloadBytesAndTracksPublishing() {
        // Odd spacing and key order on purpose: json (not jsonb) must keep them byte for byte.
        String payload = "{\"eventId\": \"" + eventId + "\",  \"type\":\"InventoryReserved\" , \"a\":1}";
        long seq = outbox.insert(eventId, orderId.toString(), "InventoryReserved", payload);

        assertThat(outbox.forOrder(orderId.toString())).singleElement().satisfies(row -> {
            assertThat(row.seq()).isEqualTo(seq);
            assertThat(row.topic()).isEqualTo("orderflow.inventory.v1");
            assertThat(row.msgKey()).isEqualTo(orderId.toString());
            assertThat(row.payload()).isEqualTo(payload);
        });
        assertThat(outbox.unpublished(10_000)).extracting(OutboxRepository.Row::seq).contains(seq);
        assertThat(outbox.markPublished(seq)).isTrue();
        assertThat(outbox.markPublished(seq)).as("published once").isFalse();
        assertThat(outbox.unpublished(10_000)).extracting(OutboxRepository.Row::seq).doesNotContain(seq);
    }
}
