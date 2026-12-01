package com.orderflow.inventory.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.domain.ReserveResult.AlreadyExists;
import com.orderflow.inventory.domain.ReserveResult.RejectReason;
import com.orderflow.inventory.domain.ReserveResult.Rejected;
import com.orderflow.inventory.domain.ReserveResult.Reserved;
import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.ReservationRepository.Status;
import com.orderflow.inventory.persistence.StockRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class ReservationServiceTest {

    @Autowired ReservationService service;
    @Autowired StockRepository stock;
    @Autowired ReservationRepository reservations;
    @Autowired InboxRepository inbox;
    @Autowired JdbcClient jdbc;
    @Autowired PlatformTransactionManager txm;

    String a;
    String b;
    UUID orderId;
    final List<UUID> events = new ArrayList<>();
    final List<UUID> extraOrders = new ArrayList<>();

    @BeforeEach
    void setUp() {
        // Two SKUs whose names sort a < b, so "the second item" is well defined.
        String base = TestData.sku();
        a = base + "-A";
        b = base + "-B";
        orderId = UUID.randomUUID();
    }

    @AfterEach
    void cleanUp() {
        TestData.deleteOrder(jdbc, orderId);
        extraOrders.forEach(o -> TestData.deleteOrder(jdbc, o));
        TestData.deleteEvents(jdbc, events.toArray(UUID[]::new));
        TestData.deleteSkus(jdbc, a, b);
    }

    private int reservationRows() {
        return jdbc.sql("SELECT count(*)::int FROM reservations WHERE order_id = :o").param("o", orderId).query(Integer.class).single();
    }

    private int lineRows() {
        return jdbc.sql("SELECT count(*)::int FROM reservation_items WHERE reservation_id IN (SELECT id FROM reservations WHERE order_id = :o)")
                .param("o", orderId).query(Integer.class).single();
    }

    /** A rejected order keeps only a REJECTED tombstone: no lines, no stock held (ADR-028). */
    private void assertTombstoneOnly() {
        assertThat(reservations.findByOrderId(orderId)).hasValueSatisfying(r -> assertThat(r.status()).isEqualTo(Status.REJECTED));
        assertThat(lineRows()).as("no reservation lines survive").isZero();
    }

    @Test
    void reservesEveryLineAndRecordsIt() {
        stock.upsert(a, 5);
        stock.upsert(b, 5);
        ReserveResult r = service.reserve(orderId, List.of(new Item(b, 2), new Item(a, 1)));

        assertThat(r).isInstanceOfSatisfying(Reserved.class, res ->
                assertThat(res.items()).containsExactly(new Item(a, 1), new Item(b, 2)));
        assertThat(stock.available(a)).contains(4);
        assertThat(stock.available(b)).contains(3);
        assertThat(reservations.findByOrderId(orderId).orElseThrow().status()).isEqualTo(Status.RESERVED);
        assertThat(lineRows()).isEqualTo(2);
    }

    @Test
    void secondItemOutOfStockLeavesTheFirstItemUnchanged() {
        stock.upsert(a, 5);
        stock.upsert(b, 0);
        ReserveResult r = service.reserve(orderId, List.of(new Item(a, 2), new Item(b, 1)));

        assertThat(r).isEqualTo(new Rejected(RejectReason.OUT_OF_STOCK, b));
        assertThat(stock.available(a)).as("first item's decrement was rolled back").contains(5);
        assertThat(stock.available(b)).contains(0);
        assertTombstoneOnly();
    }

    @Test
    void secondItemUnknownSkuLeavesTheFirstItemUnchanged() {
        stock.upsert(a, 5);
        ReserveResult r = service.reserve(orderId, List.of(new Item(a, 2), new Item(b, 1)));

        assertThat(r).isEqualTo(new Rejected(RejectReason.UNKNOWN_SKU, b));
        assertThat(stock.available(a)).contains(5);
        assertTombstoneOnly();
    }

    @Test
    void invalidQuantityIsRejectedWithoutTouchingStock() {
        stock.upsert(a, 5);
        UUID other = UUID.randomUUID();
        extraOrders.add(other);
        assertThat(service.reserve(orderId, List.of(new Item(a, 0)))).isEqualTo(new Rejected(RejectReason.INVALID_QUANTITY, a));
        assertThat(service.reserve(other, List.of(new Item(a, 1001)))).isEqualTo(new Rejected(RejectReason.INVALID_QUANTITY, a));
        assertThat(stock.available(a)).contains(5);
        assertTombstoneOnly();
    }

    @Test
    void duplicateSkusAreACallerError() {
        assertThatThrownBy(() -> service.reserve(orderId, List.of(new Item(a, 1), new Item(a, 2))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(reservationRows()).isZero();
    }

    @Test
    void reservingTheSameOrderTwiceIsIdempotent() {
        stock.upsert(a, 5);
        ReserveResult first = service.reserve(orderId, List.of(new Item(a, 2)));
        ReserveResult second = service.reserve(orderId, List.of(new Item(a, 2)));

        Reserved r1 = (Reserved) first;
        assertThat(second).isEqualTo(new AlreadyExists(r1.reservationId(), Status.RESERVED, List.of(new Item(a, 2))));
        assertThat(stock.available(a)).as("decremented once").contains(3);
        assertThat(reservationRows()).isEqualTo(1);
    }

    /** Answer once (ADR-028): stock arriving later does not turn a rejected order into a reserved one. */
    @Test
    void aRejectedOrderStaysRejectedEvenIfStockArrives() {
        stock.upsert(a, 0);
        assertThat(service.reserve(orderId, List.of(new Item(a, 1)))).isInstanceOf(Rejected.class);
        stock.upsert(a, 10);

        ReserveResult again = service.reserve(orderId, List.of(new Item(a, 1)));

        assertThat(again).isInstanceOfSatisfying(AlreadyExists.class, ae -> {
            assertThat(ae.status()).isEqualTo(Status.REJECTED);
            assertThat(ae.items()).isEmpty();
        });
        assertThat(stock.available(a)).contains(10);
    }

    /**
     * The Task 11 shape: an outer handler transaction writes its inbox row, calls reserve, and
     * reserve is rejected. The savepoint rollback undoes only reserve's decrements; the inbox row
     * and the tombstone commit with the outer transaction.
     */
    @Test
    void rejectionInsideAnOuterTransactionRollsBackOnlyToTheSavepoint() {
        stock.upsert(a, 5);
        stock.upsert(b, 0);
        UUID eventId = UUID.randomUUID();
        events.add(eventId);

        ReserveResult r = new TransactionTemplate(txm).execute(tx -> {
            assertThat(inbox.tryInsert(eventId)).isTrue();
            ReserveResult res = service.reserve(orderId, List.of(new Item(a, 2), new Item(b, 1)));
            // Still usable after the rollback to savepoint: the outer transaction is not aborted.
            assertThat(stock.available(a)).contains(5);
            return res;
        });

        assertThat(r).isEqualTo(new Rejected(RejectReason.OUT_OF_STOCK, b));
        assertThat(inbox.contains(eventId)).as("outer write committed").isTrue();
        assertThat(stock.available(a)).contains(5);
        assertTombstoneOnly();
    }

    /** And the converse: a reservation inside an outer transaction that then fails leaves nothing. */
    @Test
    void outerRollbackUndoesASuccessfulReservation() {
        stock.upsert(a, 5);
        UUID eventId = UUID.randomUUID();
        events.add(eventId);

        assertThatThrownBy(() -> new TransactionTemplate(txm).executeWithoutResult(tx -> {
            inbox.tryInsert(eventId);
            assertThat(service.reserve(orderId, List.of(new Item(a, 2)))).isInstanceOf(Reserved.class);
            throw new IllegalStateException("injected failure before commit");
        })).hasMessageContaining("injected failure");

        assertThat(stock.available(a)).contains(5);
        assertThat(reservationRows()).isZero();
        assertThat(inbox.contains(eventId)).isFalse();
    }
}
