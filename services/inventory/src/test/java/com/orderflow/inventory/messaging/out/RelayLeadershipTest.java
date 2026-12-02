package com.orderflow.inventory.messaging.out;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.domain.InventoryEventWriter;
import com.orderflow.inventory.messaging.in.InventoryKafkaProperties;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Two relay instances at once (two threads, two dedicated sessions, two producers), sharing one
 * lock key that only this test uses: one publishes, the other waits; killing the leader's
 * Postgres session hands leadership over within seconds. Counted on the real topic.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class RelayLeadershipTest {

    @Autowired DataSourceProperties ds;
    @Autowired InventoryKafkaProperties kafka;
    @Autowired RelayMetrics metrics;
    @Autowired InventoryEventWriter writer;
    @Autowired PlatformTransactionManager txm;
    @Autowired JdbcClient jdbc;

    private final List<UUID> events = new ArrayList<>();
    private final List<Runnable> stops = new ArrayList<>();

    @AfterEach
    void cleanUp() {
        stops.forEach(Runnable::run);
        RelayTestSupport.deleteRows(jdbc, events);
    }

    private OutboxRelay startRelay(String name, long lockKey) {
        RelayProperties p = new RelayProperties(true, lockKey, 50, 100, 200, 2000, 10, 10_000);
        KafkaOutboxPublisher publisher = new KafkaOutboxPublisher(kafka, p);
        OutboxRelay relay = new OutboxRelay(name, OutboxRelayRunner.dedicatedConnections(ds), publisher, p, Optional.empty(), metrics);
        Thread t = new Thread(relay, "relay-" + name);
        t.start();
        stops.add(() -> {
            relay.stop();
            t.interrupt();
            try {
                t.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            publisher.destroy();
        });
        return relay;
    }

    @Test
    void twoInstancesOnlyOnePublishesAndKillingTheLeaderHandsOver() {
        long lockKey = 9_000_000_000L + (long) (Math.random() * 1_000_000);
        OutboxRelay a = startRelay("A", lockKey);
        OutboxRelay b = startRelay("B", lockKey);
        await("one leader", Duration.ofSeconds(10), () -> a.isLeader() || b.isLeader());
        assertThat(a.isLeader() && b.isLeader()).as("never two leaders").isFalse();

        try (RelayTestSupport.TopicReader reader = new RelayTestSupport.TopicReader()) {
            // 1. 50 rows with both running: each must appear exactly once.
            UUID orderId = UUID.randomUUID();
            List<UUID> first = RelayTestSupport.writeRows(writer, txm, orderId, 50);
            events.addAll(first);
            List<ConsumerRecord<byte[], byte[]>> got = reader.readAndSettle(RelayTestSupport.strings(first), 50, Duration.ofSeconds(60), Duration.ofSeconds(3));
            assertThat(counts(got).values()).as("each row published exactly once").hasSize(50).allMatch(c -> c == 1);
            OutboxRelay leader = a.isLeader() ? a : b;
            OutboxRelay follower = leader == a ? b : a;
            assertThat(follower.published()).as("the follower published nothing").isZero();

            // 2. Kill the leader's session (as if its process or connection died).
            int pid = leader.backendPid();
            assertThat(pid).isPositive();
            long t0 = System.nanoTime();
            Boolean killed = jdbc.sql("SELECT pg_terminate_backend(:pid)").param("pid", pid).query(Boolean.class).single();
            assertThat(killed).isTrue();
            await("the follower takes over", Duration.ofSeconds(10), follower::isLeader);
            long takeoverMs = (System.nanoTime() - t0) / 1_000_000;
            assertThat(takeoverMs).as("takeover within a few seconds").isLessThan(5_000);

            // 3. The new leader publishes new rows, once each.
            List<UUID> second = RelayTestSupport.writeRows(writer, txm, orderId, 10);
            events.addAll(second);
            List<ConsumerRecord<byte[], byte[]>> got2 = reader.readAndSettle(RelayTestSupport.strings(second), 10, Duration.ofSeconds(60), Duration.ofSeconds(3));
            assertThat(counts(got2).values()).hasSize(10).allMatch(c -> c == 1);
            assertThat(follower.published()).isGreaterThanOrEqualTo(10);
            System.out.println("relay takeover after leader session kill: " + takeoverMs + " ms");
        }
    }

    private static Map<String, Integer> counts(List<ConsumerRecord<byte[], byte[]>> records) {
        Map<String, Integer> m = new HashMap<>();
        records.forEach(r -> m.merge(RelayTestSupport.eventIdOf(r.value()), 1, Integer::sum));
        return m;
    }
}
