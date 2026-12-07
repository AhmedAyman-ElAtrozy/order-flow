package com.orderflow.inventory.messaging.out;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.domain.InventoryEventWriter;
import com.orderflow.inventory.messaging.in.InventoryKafkaProperties;
import java.net.ConnectException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Gate #3 (ADR-050): a failed send counts toward quarantine only if its error is PERMANENT and a
 * broker answers. Retriable errors, timeouts, network and unknown errors with a REACHABLE broker
 * are never counted; a record too large for the broker is quarantined by the REAL client.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class RelayTransientErrorTest {

    @Autowired DataSourceProperties ds;
    @Autowired InventoryKafkaProperties kafka;
    @Autowired RelayMetrics metrics;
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

    private RelayProperties props() {
        return new RelayProperties(true, 9_200_000_000L + (long) (Math.random() * 1_000_000), 50, 100, 50, 400, 3, 10_000);
    }

    private void run(OutboxRelay relay, KafkaOutboxPublisher real) {
        Thread t = new Thread(relay, "relay-transient");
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
    }

    @Test
    void retriableErrorsWithABrokerAnsweringAreNeverCountedAndTheRowIsPublishedWhenTheyStop() {
        UUID order = UUID.randomUUID();
        List<UUID> rows = RelayTestSupport.writeRows(writer, txm, order, 1);
        events.addAll(rows);
        UUID row = rows.get(0);
        List<Exception> retriable = List.of(
                new ExecutionException(new LeaderNotAvailableException("There is no leader for this topic-partition")),
                new ExecutionException(new NotEnoughReplicasException("fewer in-sync replicas than required")),
                new ExecutionException(new NotLeaderOrFollowerException("not the leader")),
                new ExecutionException(new TimeoutException("Expiring 1 record(s): 10000 ms has passed")),
                new java.util.concurrent.TimeoutException("no ack within the send timeout"),
                new ExecutionException(new NetworkException("The server disconnected before a response was received")),
                new ExecutionException(new ConnectException("Connection reset")),
                new ExecutionException(new KafkaException("an error nobody classified")));
        AtomicBoolean broken = new AtomicBoolean(true);
        AtomicInteger sends = new AtomicInteger();
        RelayProperties p = props();
        KafkaOutboxPublisher real = new KafkaOutboxPublisher(kafka, p);
        OutboxPublisher flaky = new OutboxPublisher() {
            @Override
            public void publish(String topic, byte[] key, byte[] value) throws Exception {
                if (broken.get() && row.toString().equals(RelayTestSupport.eventIdOf(value))) {
                    throw retriable.get((sends.incrementAndGet() - 1) % retriable.size());
                }
                real.publish(topic, key, value);
            }

            @Override
            public void ping() throws Exception {
                real.ping(); // the broker answers the whole time
            }
        };
        run(new OutboxRelay("transient", OutboxRelayRunner.dedicatedConnections(ds), flaky, p, Optional.empty(), metrics), real);

        int threshold = p.poisonThreshold();
        await("3x the threshold of failed sends, or the row quarantined", Duration.ofSeconds(60),
                () -> sends.get() >= 3 * threshold || quarantined(row));
        assertThat(quarantined(row)).as("retriable errors must never quarantine a row").isFalse();
        assertThat(failureCount(row)).as("retriable errors must never be counted").isZero();
        assertThat(RelayTestSupport.unpublished(jdbc, rows)).isEqualTo(1);

        broken.set(false); // the cluster recovers
        await("the row is published once the errors stop", Duration.ofSeconds(30), () -> RelayTestSupport.unpublished(jdbc, rows) == 0);
        assertThat(failureCount(row)).isZero();
    }

    @Test
    void aRecordTooLargeForTheBrokerIsQuarantinedByTheRealClientWhileOtherOrdersFlow() {
        UUID orderA = UUID.randomUUID();
        List<UUID> a = RelayTestSupport.writeRows(writer, txm, orderA, 1);
        UUID orderB = UUID.randomUUID();
        List<UUID> b = RelayTestSupport.writeRows(writer, txm, orderB, 1);
        events.addAll(a);
        events.addAll(b);
        UUID big = a.get(0);
        // 1.1 MB of padding: larger than the producer's max.request.size (1048576) and the broker's
        // max.message.bytes (1048588) defaults. The client throws RecordTooLargeException; no fake.
        int updated = jdbc.sql("""
                UPDATE outbox SET payload = (left(rtrim(payload::text), -1) ||',"padding":"' || repeat('x', 1100000) || '"}')::json
                 WHERE event_id = ?""").param(big).update();
        assertThat(updated).isEqualTo(1);

        RelayProperties p = props();
        KafkaOutboxPublisher real = new KafkaOutboxPublisher(kafka, p);
        run(new OutboxRelay("oversized", OutboxRelayRunner.dedicatedConnections(ds), real, p, Optional.empty(), metrics), real);

        await("the oversized row is quarantined", Duration.ofSeconds(60), () -> quarantined(big));
        assertThat(failureCount(big)).isEqualTo(p.poisonThreshold());
        await("the other order keeps flowing", Duration.ofSeconds(30), () -> RelayTestSupport.unpublished(jdbc, b) == 0);
        assertThat(RelayTestSupport.unpublished(jdbc, a)).isEqualTo(1);
    }
}
