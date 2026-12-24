package com.orderflow.inventory.domain;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.domain.ReserveResult.RejectReason;
import com.orderflow.inventory.domain.ReserveResult.Rejected;
import com.orderflow.inventory.domain.ReserveResult.Reserved;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.ReservationRepository.Status;
import com.orderflow.inventory.persistence.StockRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Real Postgres, real threads, real row locks. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class ReservationConcurrencyTest {

    @Autowired ReservationService service;
    @Autowired ReserveStockHandler reserveHandler;
    @Autowired ReleaseReservationHandler releaseHandler;
    @Autowired ReservationRepository reservations;
    @Autowired StockRepository stock;
    @Autowired JdbcClient jdbc;

    private final List<UUID> orders = new ArrayList<>();
    private final List<String> skus = new ArrayList<>();
    private final List<UUID> events = new ArrayList<>();

    @AfterEach
    void cleanUp() {
        orders.forEach(o -> TestData.deleteOrder(jdbc, o));
        TestData.deleteEvents(jdbc, events.toArray(UUID[]::new));
        TestData.deleteSkus(jdbc, skus.toArray(String[]::new));
    }

    /**
     * 50 concurrent buyers of 1 unit each, 10 units in stock: exactly 10 win. Repeated 10 times,
     * because a race that loses only sometimes is still a race.
     */
    @RepeatedTest(10)
    void fiftyConcurrentReservationsOnTenUnitsNeverOversell() throws Exception {
        String sku = TestData.sku();
        skus.add(sku);
        int initial = 10;
        stock.upsert(sku, initial);

        List<ReserveResult> results = runConcurrently(50, i -> {
            UUID orderId = UUID.randomUUID();
            synchronized (orders) {
                orders.add(orderId);
            }
            return service.reserve(orderId, List.of(new Item(sku, 1)));
        });

        long reserved = results.stream().filter(Reserved.class::isInstance).count();
        long rejected = results.stream().filter(r -> r instanceof Rejected rj && rj.reason() == RejectReason.OUT_OF_STOCK).count();
        int finalStock = stock.available(sku).orElseThrow();
        Integer reservedTotal = jdbc.sql("SELECT COALESCE(SUM(quantity), 0)::int FROM reservation_items WHERE sku = :s")
                .param("s", sku).query(Integer.class).single();

        assertThat(reserved).as("Reserved").isEqualTo(10);
        assertThat(rejected).as("Rejected OUT_OF_STOCK").isEqualTo(40);
        assertThat(finalStock).as("final stock").isZero();
        assertThat(reservedTotal).as("reserved total == initial - final").isEqualTo(initial - finalStock);
    }

    /**
     * Half the orders list [A, B], half [B, A]. Without a fixed lock order, T1 locks A and waits
     * for B while T2 locks B and waits for A: Postgres aborts one with a deadlock (40P01). Sorting
     * by SKU makes every transaction lock A first, so they queue instead.
     */
    @Test
    void oppositeSkuOrderNeverDeadlocks() throws Exception {
        String a = TestData.sku();
        String b = TestData.sku();
        skus.add(a);
        skus.add(b);
        stock.upsert(a, 1000);
        stock.upsert(b, 1000);

        for (int round = 0; round < 5; round++) {
            List<ReserveResult> results = runConcurrently(40, i -> {
                UUID orderId = UUID.randomUUID();
                synchronized (orders) {
                    orders.add(orderId);
                }
                List<Item> items = i % 2 == 0
                        ? List.of(new Item(a, 1), new Item(b, 1))
                        : List.of(new Item(b, 1), new Item(a, 1));
                return service.reserve(orderId, items);
            });
            assertThat(results).allMatch(Reserved.class::isInstance);
        }
        assertThat(stock.available(a)).contains(1000 - 200);
        assertThat(stock.available(b)).contains(1000 - 200);
    }

    /** Two threads reserving the SAME order: one reservation, one decrement. */
    @Test
    void concurrentDuplicateReserveOfOneOrderDecrementsOnce() throws Exception {
        String sku = TestData.sku();
        skus.add(sku);
        stock.upsert(sku, 10);
        UUID orderId = UUID.randomUUID();
        orders.add(orderId);

        List<ReserveResult> results = runConcurrently(8, i -> service.reserve(orderId, List.of(new Item(sku, 3))));

        assertThat(results.stream().filter(Reserved.class::isInstance).count()).isEqualTo(1);
        assertThat(results.stream().filter(ReserveResult.AlreadyExists.class::isInstance).count()).isEqualTo(7);
        assertThat(stock.available(sku)).contains(7);
    }

    /**
     * D-82: OrderCreated and OrderCancelled of ONE order handled at the same instant, 50 orders.
     * Kafka's per-order ordering never does this; the handlers must be safe without relying on it.
     * Either order of the two transactions is fine, but the units always come back:
     * reserve first gives RESERVED then RELEASED; cancel first gives a tombstone and no reserve.
     */
    @Test
    void aCancelRacingTheReserveOfItsOrderNeverLeavesStockHeld() throws Exception {
        String sku = TestData.sku();
        skus.add(sku);
        stock.upsert(sku, 1000);
        for (int round = 0; round < 50; round++) {
            UUID orderId = UUID.randomUUID();
            orders.add(orderId);
            EventMeta created = new EventMeta(UUID.randomUUID(), orderId, UUID.randomUUID());
            EventMeta cancelled = new EventMeta(UUID.randomUUID(), orderId, UUID.randomUUID());
            events.add(created.eventId());
            events.add(cancelled.eventId());

            List<HandlerOutcome> out = runConcurrently(2, i -> i == 0
                    ? reserveHandler.handle(created, List.of(new Item(sku, 3)))
                    : releaseHandler.handle(cancelled));

            Status status = reservations.findByOrderId(orderId).orElseThrow().status();
            if (out.get(0) == HandlerOutcome.RESERVED) {
                assertThat(out.get(1)).as("round %d", round).isEqualTo(HandlerOutcome.RELEASED);
                assertThat(status).isEqualTo(Status.RELEASED);
            } else {
                assertThat(out).as("round %d", round).containsExactly(HandlerOutcome.ALREADY_ANSWERED, HandlerOutcome.NOTHING_TO_RELEASE);
                assertThat(status).isEqualTo(Status.REJECTED);
            }
            assertThat(stock.available(sku)).as("round %d: nothing held", round).contains(1000);
        }
    }

    interface Task<T> {
        T run(int i) throws Exception;
    }

    /** Starts n tasks at the same instant (a latch gate) and returns every result; any exception fails the test. */
    private static <T> List<T> runConcurrently(int n, Task<T> task) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(n);
        CountDownLatch go = new CountDownLatch(1);
        try {
            List<Future<T>> futures = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                int idx = i;
                Callable<T> c = () -> {
                    go.await();
                    return task.run(idx);
                };
                futures.add(pool.submit(c));
            }
            go.countDown();
            List<T> out = new ArrayList<>();
            for (Future<T> f : futures) {
                out.add(f.get(60, TimeUnit.SECONDS)); // rethrows a deadlock or any other failure
            }
            return out;
        } finally {
            pool.shutdownNow();
        }
    }
}
