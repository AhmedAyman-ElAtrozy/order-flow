package com.orderflow.inventory.messaging.out;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.domain.InventoryEventWriter;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * The test hook fails AFTER the broker ack and BEFORE published_at is set. The relay steps down,
 * comes back, sends the row AGAIN (a duplicate on the topic, which consumers deduplicate by
 * eventId) and then marks it. Nothing is lost.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
            "inventory.relay.enabled=true",
            "inventory.relay.poll-interval-ms=50",
            "inventory.relay.retry-backoff-ms=200",
            "inventory.test.fail-between-send-and-mark=true",
            "inventory.test.fail-between-send-and-mark-times=1"
        })
@ActiveProfiles("test")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class FailBetweenSendAndMarkTest {

    @Autowired InventoryEventWriter writer;
    @Autowired PlatformTransactionManager txm;
    @Autowired JdbcClient jdbc;
    @Autowired FailBetweenSendAndMarkHook hook;

    @Test
    void aCrashBetweenSendAndMarkResendsTheRowAndLosesNothing() {
        UUID orderId = UUID.randomUUID();
        List<UUID> ids = List.of();
        try (RelayTestSupport.TopicReader reader = new RelayTestSupport.TopicReader()) {
            ids = RelayTestSupport.writeRows(writer, txm, orderId, 1);
            UUID id = ids.get(0);

            await("row marked published after the retry", Duration.ofSeconds(30), () -> RelayTestSupport.unpublished(jdbc, List.of(id)) == 0);
            List<ConsumerRecord<byte[], byte[]>> got = reader.readAndSettle(RelayTestSupport.strings(List.of(id)), 2, Duration.ofSeconds(30), Duration.ofSeconds(2));
            assertThat(got).as("sent, crashed before the mark, sent again: 2 copies").hasSize(2);
            assertThat(got.get(0).value()).isEqualTo(got.get(1).value());
            assertThat(hook.hits(id)).as("the hook saw the row twice: failed once, passed once").isEqualTo(2);
        } finally {
            RelayTestSupport.deleteRows(jdbc, ids);
        }
    }
}
