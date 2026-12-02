package com.orderflow.inventory.messaging.out;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.domain.InventoryEventWriter;
import com.orderflow.inventory.messaging.in.InventoryKafkaProperties;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * One row fails every send (a forced failure). The relay reports it as poison (ERROR log, counter,
 * age gauge) but does NOT skip it, so the rows behind it wait; once the cause is removed, the
 * poison row and everything behind it go out, in order.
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

    @Test
    void aPoisonRowRaisesTheMetricBlocksOnlyUntilFixedAndThenEverythingGoesOutInOrder() {
        UUID orderId = UUID.randomUUID();
        List<UUID> ids = RelayTestSupport.writeRows(writer, txm, orderId, 6);
        events.addAll(ids);
        String poisonId = ids.get(0).toString();

        AtomicBoolean broken = new AtomicBoolean(true);
        AtomicInteger failures = new AtomicInteger();
        RelayProperties p = new RelayProperties(true, 9_100_000_000L + (long) (Math.random() * 1_000_000), 50, 100, 50, 400, 3, 10_000);
        KafkaOutboxPublisher real = new KafkaOutboxPublisher(kafka, p);
        // Forced failure for one row only, until "the cause is removed".
        OutboxPublisher flaky = (topic, key, value) -> {
            if (broken.get() && poisonId.equals(RelayTestSupport.eventIdOf(value))) {
                failures.incrementAndGet();
                throw new IllegalStateException("forced failure for the poison test");
            }
            real.publish(topic, key, value);
        };
        double poisonBefore = metrics.poisonCount();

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

            await("the poison threshold is crossed", Duration.ofSeconds(30), () -> metrics.poisonCount() >= poisonBefore + 1);
            assertThat(registry.get("inventory.outbox.poison_total").counter().count()).isGreaterThanOrEqualTo(poisonBefore + 1);
            assertThat(registry.get("inventory.outbox.oldest_unpublished_age_seconds").gauge().value()).as("age gauge sees the stuck row").isGreaterThan(0);
            assertThat(RelayTestSupport.unpublished(jdbc, ids)).as("nothing behind the poison row was published (ordering kept)").isEqualTo(6);
            assertThat(failures.get()).isGreaterThanOrEqualTo(3);

            broken.set(false); // the cause is removed

            List<ConsumerRecord<byte[], byte[]>> got = reader.read(RelayTestSupport.strings(ids), 6, Duration.ofSeconds(30));
            assertThat(got.stream().sorted((x, y) -> Long.compare(x.offset(), y.offset()))
                    .map(r -> new String(r.value(), StandardCharsets.UTF_8))
                    .map(v -> RelayTestSupport.eventIdOf(v.getBytes(StandardCharsets.UTF_8))).toList())
                    .as("poison row first, then the rest, in seq order")
                    .containsExactlyElementsOf(ids.stream().map(UUID::toString).toList());
            await("all marked published", Duration.ofSeconds(10), () -> RelayTestSupport.unpublished(jdbc, ids) == 0);
        }
    }
}
