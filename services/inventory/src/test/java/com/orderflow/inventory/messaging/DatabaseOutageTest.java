package com.orderflow.inventory.messaging;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.messaging.Envelopes.Line;
import com.orderflow.inventory.persistence.OutboxRepository;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.StockRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Database outage: the consumer retries the same record with back-off, never commits its offset
 * while the database is down, never skips it, and processes everything exactly once (in order)
 * when the database returns.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@Import(FlakyDataSourceConfig.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class DatabaseOutageTest {

    static KafkaTestSupport kafka;

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry r) {
        kafka = KafkaTestSupport.create("outage");
        r.add("inventory.kafka.orders-topic", () -> kafka.ordersTopic);
        r.add("inventory.kafka.dlq-topic", () -> kafka.dlqTopic);
        r.add("inventory.kafka.group-id", () -> kafka.groupId);
        r.add("inventory.kafka.consumer-enabled", () -> "true");
        // Production cap is 30 s; a 2 s cap keeps the test short. Same code path.
        r.add("inventory.kafka.retry-max-ms", () -> "2000");
    }

    @Autowired StockRepository stock;
    @Autowired ReservationRepository reservations;
    @Autowired OutboxRepository outbox;
    @Autowired JdbcClient jdbc;
    @Autowired KafkaListenerEndpointRegistry registry;
    @Autowired com.orderflow.inventory.messaging.in.RetryAttemptObserver retryObserver;

    @AfterAll
    void stop() {
        FlakyDataSourceConfig.DOWN.set(false);
        registry.stop();
        kafka.close();
    }

    @Test
    void retriesWithoutCommittingWhileTheDatabaseIsDownThenProcessesEverythingExactlyOnce() {
        String sku = TestData.sku();
        stock.upsert(sku, 100);
        List<UUID> orders = new ArrayList<>();
        List<UUID> events = new ArrayList<>();
        try {
            // Record every retry: attempt number, time, and WHICH record (partition, offset). While the
            // database is down every record the consumer touches fails, each with its own counter, so
            // the assertions below look at the first of our three records only (Task 31/33: a CI run
            // saw [1, 2, 3, 1] when another record's attempt 1 interleaved).
            List<long[]> allAttempts = java.util.Collections.synchronizedList(new ArrayList<>());
            retryObserver.subscribe((rec, ex, attempt) -> allAttempts.add(new long[] {attempt, System.nanoTime(), rec.partition(), rec.offset()}));

            // The group must be STABLE before the outage starts (Task 35 CI finding, D-72): the three
            // consumers of the container join at different times, and a later join rebalances the
            // partitions. A rebalance hands the failing record to a fresh retry state, so its attempt
            // counter rightly starts again at 1. That is Kafka semantics, not a reset bug. Wait until
            // each consumer owns exactly one partition, twice in a row 500 ms apart.
            java.util.concurrent.atomic.AtomicInteger stableChecks = new java.util.concurrent.atomic.AtomicInteger();
            await("the consumer group is stable: 3 consumers, one partition each", Duration.ofSeconds(60), () -> {
                var c = (org.springframework.kafka.listener.ConcurrentMessageListenerContainer<?, ?>) registry.getListenerContainers().iterator().next();
                var byClient = c.getAssignmentsByClientId();
                boolean stable = byClient != null && byClient.size() == 3
                        && byClient.values().stream().allMatch(p -> p != null && p.size() == 1);
                if (!stable) {
                    stableChecks.set(0);
                    return false;
                }
                if (stableChecks.incrementAndGet() < 2) {
                    sleepMs(500);
                    return false;
                }
                return true;
            });

            FlakyDataSourceConfig.DOWN.set(true);
            int refusedBefore = FlakyDataSourceConfig.REFUSED.get();

            // Three orders on partition 0, in this order.
            RecordMetadata last = null;
            long firstOffset = -1;
            for (int i = 1; i <= 3; i++) {
                UUID o = UUID.randomUUID();
                UUID e = UUID.randomUUID();
                orders.add(o);
                events.add(e);
                last = kafka.send(0, o.toString(), Envelopes.orderCreated(e, o, UUID.randomUUID(), List.of(new Line(sku, i))));
                if (i == 1) {
                    firstOffset = last.offset();
                }
            }
            long endOffset = last.offset() + 1;

            // While down: several retries, nothing written, offset NOT committed past the first record.
            await("at least 3 refused connection attempts", Duration.ofSeconds(30),
                    () -> FlakyDataSourceConfig.REFUSED.get() - refusedBefore >= 3);
            final long first = firstOffset;
            java.util.function.Supplier<List<long[]>> attemptsOfFirst = () -> {
                synchronized (allAttempts) {
                    return allAttempts.stream().filter(a -> a[2] == 0 && a[3] == first).toList();
                }
            };
            await("4 retry attempts of the same record", Duration.ofSeconds(30), () -> attemptsOfFirst.get().size() >= 4);
            assertThat(kafka.committed(0)).as("offset not committed while the database is down").isLessThan(endOffset);
            long committedWhileDown = kafka.committed(0);
            List<long[]> first4 = List.copyOf(attemptsOfFirst.get().subList(0, 4));
            assertThat(first4.stream().map(a -> a[0]).toList()).as("attempt counter grows, it never resets").containsExactly(1L, 2L, 3L, 4L);
            long gap1 = (first4.get(1)[1] - first4.get(0)[1]) / 1_000_000;
            long gap2 = (first4.get(2)[1] - first4.get(1)[1]) / 1_000_000;
            long gap3 = (first4.get(3)[1] - first4.get(2)[1]) / 1_000_000;
            // 500 ms, 1000 ms, 2000 ms (cap 2 s here); allow scheduling slack.
            assertThat(gap1).as("first back-off ~500 ms").isBetween(400L, 1500L);
            assertThat(gap2).as("second back-off ~1000 ms").isBetween(850L, 2500L);
            assertThat(gap3).as("third back-off ~2000 ms (cap)").isBetween(1700L, 3500L);

            FlakyDataSourceConfig.DOWN.set(false);

            await("all three processed and committed", Duration.ofSeconds(60), () -> kafka.committed(0) == endOffset);
            for (int i = 0; i < 3; i++) {
                UUID o = orders.get(i);
                assertThat(outbox.forOrder(o.toString())).as("one event for order %d", i + 1).hasSize(1);
                UUID rid = reservations.findByOrderId(o).orElseThrow().id();
                assertThat(reservations.lines(rid)).containsExactly(new ReservationRepository.Line(sku, i + 1));
            }
            assertThat(stock.available(sku)).as("1 + 2 + 3 taken exactly once").contains(100 - 6);
            // seq order of the outbox rows == partition order of the records: nothing reordered.
            List<Long> seqs = orders.stream().map(o -> outbox.forOrder(o.toString()).get(0).seq()).toList();
            assertThat(seqs).isSorted();
            assertThat(committedWhileDown).isLessThan(endOffset);
        } finally {
            FlakyDataSourceConfig.DOWN.set(false);
            orders.forEach(o -> TestData.deleteOrder(jdbc, o));
            TestData.deleteEvents(jdbc, events.toArray(UUID[]::new));
            TestData.deleteSkus(jdbc, sku);
        }
    }

    private static void sleepMs(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
