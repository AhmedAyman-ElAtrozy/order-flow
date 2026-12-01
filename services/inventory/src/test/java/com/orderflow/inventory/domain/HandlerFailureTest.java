package com.orderflow.inventory.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.ReservationRepository.Status;
import com.orderflow.inventory.persistence.StockRepository;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/**
 * Failure injected at the LAST write of the handler (the outbox insert), after the inbox row and
 * the stock/reservation changes. The single transaction must leave nothing behind, so the event
 * is simply read again later.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class HandlerFailureTest {

    @MockitoSpyBean OutboxRepository outbox;

    @Autowired ReserveStockHandler reserve;
    @Autowired ReleaseReservationHandler release;
    @Autowired StockRepository stock;
    @Autowired ReservationRepository reservations;
    @Autowired InboxRepository inbox;
    @Autowired JdbcClient jdbc;

    String sku;
    UUID orderId;
    UUID e1;
    UUID e2;

    @BeforeEach
    void setUp() {
        sku = TestData.sku();
        orderId = UUID.randomUUID();
        e1 = UUID.randomUUID();
        e2 = UUID.randomUUID();
        stock.upsert(sku, 10);
    }

    @AfterEach
    void cleanUp() {
        reset(outbox);
        TestData.deleteOrder(jdbc, orderId);
        TestData.deleteEvents(jdbc, e1, e2);
        TestData.deleteSkus(jdbc, sku);
    }

    private int outboxRows() {
        return jdbc.sql("SELECT count(*)::int FROM outbox WHERE msg_key = :k").param("k", orderId.toString()).query(Integer.class).single();
    }

    @Test
    void failureBeforeCommitInReserveLeavesNothing() {
        doThrow(new IllegalStateException("injected outbox failure")).when(outbox).insert(any(), anyString(), anyString(), anyString());

        assertThatThrownBy(() -> reserve.handle(new EventMeta(e1, orderId, UUID.randomUUID()), List.of(new Item(sku, 4))))
                .hasMessageContaining("injected outbox failure");

        assertThat(stock.available(sku)).as("stock").contains(10);
        assertThat(reservations.findByOrderId(orderId)).as("reservation").isEmpty();
        assertThat(inbox.contains(e1)).as("inbox").isFalse();
        assertThat(outboxRows()).as("outbox").isZero();

        // The redelivered event then succeeds normally: nothing half-done blocks it.
        reset(outbox);
        assertThat(reserve.handle(new EventMeta(e1, orderId, UUID.randomUUID()), List.of(new Item(sku, 4)))).isEqualTo(HandlerOutcome.RESERVED);
        assertThat(stock.available(sku)).contains(6);
    }

    @Test
    void failureBeforeCommitInRejectionLeavesNothing() {
        stock.upsert(sku, 0);
        doThrow(new IllegalStateException("injected outbox failure")).when(outbox).insert(any(), anyString(), anyString(), anyString());

        assertThatThrownBy(() -> reserve.handle(new EventMeta(e1, orderId, UUID.randomUUID()), List.of(new Item(sku, 1))))
                .hasMessageContaining("injected");

        assertThat(reservations.findByOrderId(orderId)).as("no tombstone without its event").isEmpty();
        assertThat(inbox.contains(e1)).isFalse();
        assertThat(outboxRows()).isZero();
    }

    @Test
    void failureBeforeCommitInReleaseLeavesTheReservationAndStockAsTheyWere() {
        assertThat(reserve.handle(new EventMeta(e1, orderId, UUID.randomUUID()), List.of(new Item(sku, 4)))).isEqualTo(HandlerOutcome.RESERVED);
        doThrow(new IllegalStateException("injected outbox failure")).when(outbox).insert(any(), anyString(), anyString(), anyString());

        assertThatThrownBy(() -> release.handle(new EventMeta(e2, orderId, UUID.randomUUID()))).hasMessageContaining("injected");

        assertThat(stock.available(sku)).as("not returned").contains(6);
        assertThat(reservations.findByOrderId(orderId).orElseThrow().status()).isEqualTo(Status.RESERVED);
        assertThat(inbox.contains(e2)).isFalse();
        assertThat(outboxRows()).as("only the InventoryReserved row").isEqualTo(1);
    }
}
