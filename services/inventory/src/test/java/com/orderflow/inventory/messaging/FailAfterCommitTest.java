package com.orderflow.inventory.messaging;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.messaging.Envelopes.Line;
import com.orderflow.inventory.messaging.in.FailAfterCommitHook;
import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository;
import com.orderflow.inventory.persistence.StockRepository;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * The offset is committed only AFTER the handler's commit (rule 4). The test hook fails in the
 * window between the two; the consumer is then STOPPED and STARTED again, like a crashed and
 * restarted process. The record is redelivered from the uncommitted offset and the inbox makes the
 * redelivery a no-op: stock is decremented exactly once.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {"inventory.test.fail-after-commit=true", "inventory.test.fail-after-commit-times=1"})
@ActiveProfiles("test")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class FailAfterCommitTest {

    static KafkaTestSupport kafka;

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry r) {
        kafka = KafkaTestSupport.create("hook");
        r.add("inventory.kafka.orders-topic", () -> kafka.ordersTopic);
        r.add("inventory.kafka.dlq-topic", () -> kafka.dlqTopic);
        r.add("inventory.kafka.group-id", () -> kafka.groupId);
        r.add("inventory.kafka.consumer-enabled", () -> "true");
        // A long first back-off, so the window between "failed after commit" and the in-process
        // retry is wide enough to stop the consumer in it.
        r.add("inventory.kafka.retry-initial-ms", () -> "10000");
        r.add("inventory.kafka.retry-max-ms", () -> "10000");
    }

    @Autowired StockRepository stock;
    @Autowired InboxRepository inbox;
    @Autowired OutboxRepository outbox;
    @Autowired JdbcClient jdbc;
    @Autowired KafkaListenerEndpointRegistry registry;
    @Autowired FailAfterCommitHook hook;

    @AfterAll
    void stop() {
        registry.stop();
        kafka.close();
    }

    @Test
    void aCrashBetweenCommitAndAckRedeliversTheRecordAndStockChangesOnce() {
        String sku = TestData.sku();
        stock.upsert(sku, 10);
        UUID orderId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        try {
            RecordMetadata md = kafka.send(null, orderId.toString(),
                    Envelopes.orderCreated(eventId, orderId, UUID.randomUUID(), List.of(new Line(sku, 4))));
            long before = kafka.committed(md.partition());

            // 1. The handler commits, then the hook "crashes" before the ack.
            await("handler committed and hook fired", Duration.ofSeconds(30), () -> hook.failuresFor(eventId) == 1);
            assertThat(inbox.contains(eventId)).as("DB transaction committed").isTrue();
            assertThat(stock.available(sku)).contains(6);
            assertThat(kafka.committed(md.partition())).as("offset NOT committed").isEqualTo(before).isLessThanOrEqualTo(md.offset());

            // 2. "Kill" and restart the consumer (container stop/start = a new consumer session).
            MessageListenerContainer c = registry.getListenerContainer("inventory-orders-listener");
            c.stop();
            assertThat(kafka.committed(md.partition())).as("still not committed after the crash").isLessThanOrEqualTo(md.offset());
            c.start();

            // 3. Redelivered from the uncommitted offset, deduplicated by the inbox, acknowledged.
            await("offset committed past the record", Duration.ofSeconds(60), () -> kafka.committed(md.partition()) >= md.offset() + 1);
            assertThat(stock.available(sku)).as("decremented exactly once").contains(6);
            assertThat(outbox.forOrder(orderId.toString())).as("one InventoryReserved").hasSize(1);
            assertThat(hook.failuresFor(eventId)).as("the redelivery reached the hook again (it was handled), and passed").isEqualTo(2);
        } finally {
            TestData.deleteOrder(jdbc, orderId);
            TestData.deleteEvents(jdbc, eventId);
            TestData.deleteSkus(jdbc, sku);
        }
    }
}
