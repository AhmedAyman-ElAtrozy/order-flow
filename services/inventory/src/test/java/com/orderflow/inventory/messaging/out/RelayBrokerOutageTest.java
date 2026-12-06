package com.orderflow.inventory.messaging.out;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.ContractValidator;
import com.orderflow.inventory.domain.InventoryEventWriter;
import com.orderflow.inventory.messaging.KafkaTestSupport;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * The REAL broker is stopped (docker compose stop kafka) while rows wait in the outbox: nothing is
 * marked published and nothing is lost. When the broker is back, every row is published, in order.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
            "inventory.relay.enabled=true",
            "inventory.relay.poll-interval-ms=100",
            "inventory.relay.retry-backoff-ms=500",
            "inventory.relay.max-backoff-ms=2000",
            "inventory.relay.send-timeout-ms=5000"
        })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class RelayBrokerOutageTest {

    @Autowired InventoryEventWriter writer;
    @Autowired PlatformTransactionManager txm;
    @Autowired JdbcClient jdbc;

    private final List<UUID> events = new ArrayList<>();

    @AfterEach
    void cleanUp() throws Exception {
        compose("start", "kafka"); // never leave the broker down for the next test
        waitForBroker(Duration.ofSeconds(120));
        RelayTestSupport.deleteRows(jdbc, events);
    }

    @Test
    void withTheBrokerStoppedNothingIsMarkedAndNothingIsLostThenAllArePublished() throws Exception {
        UUID orderId = UUID.randomUUID();
        try (RelayTestSupport.TopicReader reader = new RelayTestSupport.TopicReader()) {
            compose("stop", "kafka");
            List<UUID> ids = RelayTestSupport.writeRows(writer, txm, orderId, 10);
            events.addAll(ids);

            // The relay is trying (and failing) all this time.
            Thread.sleep(15_000);
            assertThat(RelayTestSupport.unpublished(jdbc, ids)).as("nothing marked while the broker is down").isEqualTo(10);
            // Task 28 (ADR-046): an outage is no row's fault: nothing counted, nothing quarantined.
            assertThat(jdbc.sql("SELECT count(*) FROM outbox WHERE event_id = ANY(:ids) AND (failure_count > 0 OR quarantined_at IS NOT NULL)")
                    .param("ids", ids.toArray(UUID[]::new)).query(Long.class).single())
                    .as("no failure counted toward quarantine during the outage").isZero();

            compose("start", "kafka");
            waitForBroker(Duration.ofSeconds(120));

            await("all 10 published after the broker returned", Duration.ofSeconds(120), () -> RelayTestSupport.unpublished(jdbc, ids) == 0);
            List<ConsumerRecord<byte[], byte[]>> got = reader.read(RelayTestSupport.strings(ids), 10, Duration.ofSeconds(60));
            List<String> order = got.stream().sorted((x, y) -> Long.compare(x.offset(), y.offset()))
                    .map(r -> RelayTestSupport.eventIdOf(r.value())).distinct().toList();
            assertThat(order).as("all rows on the topic, in seq order").containsExactlyElementsOf(ids.stream().map(UUID::toString).toList());
        }
    }

    static void compose(String... args) throws IOException, InterruptedException {
        Path root = ContractValidator.repoRoot();
        List<String> cmd = new ArrayList<>(List.of("docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.dev.yml"));
        cmd.addAll(List.of(args));
        Process p = new ProcessBuilder(cmd).directory(root.toFile()).redirectErrorStream(true).start();
        p.getInputStream().readAllBytes();
        if (!p.waitFor(120, TimeUnit.SECONDS) || p.exitValue() != 0) {
            throw new IllegalStateException("docker compose " + String.join(" ", args) + " failed");
        }
    }

    static void waitForBroker(Duration timeout) {
        Properties a = new Properties();
        a.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaTestSupport.BROKERS);
        a.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
        a.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
        try (Admin admin = Admin.create(a)) {
            await("broker reachable with topic metadata", timeout, () -> {
                try {
                    return admin.describeTopics(List.of(RelayTestSupport.TOPIC)).allTopicNames().get(5, TimeUnit.SECONDS)
                            .get(RelayTestSupport.TOPIC).partitions().stream().allMatch(pi -> pi.leader() != null);
                } catch (Exception e) {
                    return false;
                }
            });
        }
    }
}
