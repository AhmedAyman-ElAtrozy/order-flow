package com.orderflow.inventory.messaging.out;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.domain.InventoryEventWriter;
import com.orderflow.inventory.messaging.in.InventoryKafkaProperties;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Task 28 (replaces the Task 14 "never skip" poison test, ADR-046): one row fails every send
 * while the broker is reachable. After poison-threshold counted failures it is QUARANTINED (ERROR
 * log, counter, gauge); the relay goes on with OTHER orders; the later rows of the SAME order are
 * held back; once the cause is removed and the row is released, it goes out first and then the
 * held rows, in seq order.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class RelayPoisonRowTest {

    @Autowired DataSourceProperties ds;
    @Autowired InventoryKafkaProperties kafka;
    @Autowired RelayMetrics metrics;
    @Autowired MeterRegistry registry;
    @Autowired InventoryEventWriter writer;
    @Autowired PlatformTransactionManager txm;
    @Autowired JdbcClient jdbc;

    private final List<UUID> events = new ArrayList<>();
    private Runnable stop = () -> {};

    @AfterEach
    void cleanUp() {
        stop.run();
        RelayTestSupport.deleteRows(jdbc, events);
    }

    private boolean quarantined(UUID eventId) {
        return jdbc.sql("SELECT quarantined_at IS NOT NULL FROM outbox WHERE event_id = ?").param(eventId).query(Boolean.class).single();
    }

    private int failureCount(UUID eventId) {
        return jdbc.sql("SELECT failure_count FROM outbox WHERE event_id = ?").param(eventId).query(Integer.class).single();
    }

    @Test
    void aPoisonRowIsQuarantinedOtherOrdersFlowItsOrderIsHeldAndReleaseResumesInOrder() {
        UUID orderA = UUID.randomUUID();
        List<UUID> a = RelayTestSupport.writeRows(writer, txm, orderA, 4);
        UUID orderB = UUID.randomUUID();
        List<UUID> b = RelayTestSupport.writeRows(writer, txm, orderB, 2);
        events.addAll(a);
        events.addAll(b);
        UUID poison = a.get(0);

        AtomicBoolean broken = new AtomicBoolean(true);
        AtomicInteger failures = new AtomicInteger();
        RelayProperties p = new RelayProperties(true, 9_100_000_000L + (long) (Math.random() * 1_000_000), 50, 100, 50, 400, 3, 10_000);
        KafkaOutboxPublisher real = new KafkaOutboxPublisher(kafka, p);
        // Forced failure for one row only, until "the cause is removed". ping() is the real one.
        OutboxPublisher flaky = new OutboxPublisher() {
            @Override
            public void publish(String topic, byte[] key, byte[] value) throws Exception {
                if (broken.get() && poison.toString().equals(RelayTestSupport.eventIdOf(value))) {
                    failures.incrementAndGet();
                    // the real exception type a record the broker can never accept produces (Gate #3)
                    throw new ExecutionException(new RecordTooLargeException("forced: the poison row is larger than the broker accepts"));
                }
                real.publish(topic, key, value);
            }

            @Override
            public void ping() throws Exception {
                real.ping();
            }
        };
        double before = metrics.quarantinedCount();

        try (RelayTestSupport.TopicReader reader = new RelayTestSupport.TopicReader()) {
            OutboxRelay relay = new OutboxRelay("poison", OutboxRelayRunner.dedicatedConnections(ds), flaky, p, Optional.empty(), metrics);
            Thread t = new Thread(relay, "relay-poison");
            t.start();
            stop = () -> {
                relay.stop();
                t.interrupt();
                try {
                    t.join(10_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                real.destroy();
            };

            await("the poison row is quarantined", Duration.ofSeconds(30), () -> quarantined(poison));
            assertThat(failureCount(poison)).isEqualTo(3);
            assertThat(registry.get("inventory.relay.quarantined").counter().count()).isGreaterThanOrEqualTo(before + 1);
            assertThat(registry.get("inventory.outbox.quarantined").gauge().value()).isGreaterThanOrEqualTo(1);

            await("the other order keeps flowing", Duration.ofSeconds(30), () -> RelayTestSupport.unpublished(jdbc, b) == 0);
            sleepMs(1_000); // several relay passes
            assertThat(RelayTestSupport.unpublished(jdbc, a)).as("the poison row and its order's later rows are held").isEqualTo(4);
            assertThat(failures.get()).as("a quarantined row is not sent again until released").isEqualTo(3);

            broken.set(false); // the cause is removed; release it as scripts/outbox.ps1 does
            int released = jdbc.sql("""
                    UPDATE outbox SET quarantined_at = NULL, failure_count = 0
                     WHERE event_id = ? AND quarantined_at IS NOT NULL AND published_at IS NULL""").param(poison).update();
            assertThat(released).isEqualTo(1);

            List<ConsumerRecord<byte[], byte[]>> got = reader.read(RelayTestSupport.strings(a), 4, Duration.ofSeconds(30));
            assertThat(got.stream().sorted((x, y) -> Long.compare(x.offset(), y.offset()))
                    .map(r -> RelayTestSupport.eventIdOf(r.value())).toList())
                    .as("released row first, then the held rows, in seq order")
                    .containsExactlyElementsOf(a.stream().map(UUID::toString).toList());
            await("all marked published", Duration.ofSeconds(10), () -> RelayTestSupport.unpublished(jdbc, a) == 0);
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
