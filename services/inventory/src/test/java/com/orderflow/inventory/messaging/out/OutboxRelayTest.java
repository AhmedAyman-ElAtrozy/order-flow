package com.orderflow.inventory.messaging.out;

import static com.orderflow.inventory.messaging.KafkaTestSupport.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.TestData;
import com.orderflow.inventory.domain.EventMeta;
import com.orderflow.inventory.domain.InventoryEventWriter;
import com.orderflow.inventory.domain.Item;
import com.orderflow.inventory.domain.ReserveStockHandler;
import com.orderflow.inventory.persistence.OutboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository.Row;
import com.orderflow.inventory.persistence.StockRepository;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.PlatformTransactionManager;

/** The relay as it runs in the app (one instance, the Spring bean), against the real broker. */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"inventory.relay.enabled=true", "inventory.relay.poll-interval-ms=50"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OutboxRelayTest {

    @Autowired ReserveStockHandler reserve;
    @Autowired InventoryEventWriter writer;
    @Autowired OutboxRepository outbox;
    @Autowired StockRepository stock;
    @Autowired JdbcClient jdbc;
    @Autowired PlatformTransactionManager txm;
    @Value("${local.management.port}") int port; // actuator lives on the management port (Task 27)

    private final List<UUID> orders = new ArrayList<>();
    private final List<UUID> events = new ArrayList<>();
    private final List<String> skus = new ArrayList<>();

    @AfterEach
    void cleanUp() {
        orders.forEach(o -> TestData.deleteOrder(jdbc, o));
        TestData.deleteEvents(jdbc, events.toArray(UUID[]::new));
        TestData.deleteSkus(jdbc, skus.toArray(String[]::new));
    }

    @Test
    void reserveAndRejectEventsAppearOnTheTopicKeyedByOrderIdWithTheStoredBytes() throws Exception {
        String sku = TestData.sku();
        skus.add(sku);
        stock.upsert(sku, 5);
        UUID reservedOrder = UUID.randomUUID();
        UUID rejectedOrder = UUID.randomUUID();
        orders.add(reservedOrder);
        orders.add(rejectedOrder);
        UUID e1 = UUID.randomUUID();
        UUID e2 = UUID.randomUUID();
        events.add(e1);
        events.add(e2);

        try (RelayTestSupport.TopicReader reader = new RelayTestSupport.TopicReader()) {
            reserve.handle(new EventMeta(e1, reservedOrder, UUID.randomUUID()), List.of(new Item(sku, 2)));
            reserve.handle(new EventMeta(e2, rejectedOrder, UUID.randomUUID()), List.of(new Item(sku, 99)));
            Row reservedRow = outbox.forOrder(reservedOrder.toString()).get(0);
            Row rejectedRow = outbox.forOrder(rejectedOrder.toString()).get(0);
            assertThat(reservedRow.eventType()).isEqualTo("InventoryReserved");
            assertThat(rejectedRow.eventType()).isEqualTo("InventoryRejected");

            List<ConsumerRecord<byte[], byte[]>> got = reader.readAndSettle(
                    RelayTestSupport.strings(List.of(reservedRow.eventId(), rejectedRow.eventId())), 2, Duration.ofSeconds(60), Duration.ofSeconds(2));

            assertThat(got).hasSize(2);
            for (ConsumerRecord<byte[], byte[]> r : got) {
                Row row = r.key() != null && new String(r.key(), StandardCharsets.UTF_8).equals(reservedOrder.toString()) ? reservedRow : rejectedRow;
                assertThat(new String(r.key(), StandardCharsets.UTF_8)).as("key = orderId").isEqualTo(row.msgKey());
                assertThat(r.value()).as("value = the stored payload, byte for byte").isEqualTo(row.payload().getBytes(StandardCharsets.UTF_8));
                assertThat(r.topic()).isEqualTo("orderflow.inventory.v1");
            }
            await("both rows marked published", Duration.ofSeconds(10),
                    () -> RelayTestSupport.unpublished(jdbc, List.of(reservedRow.eventId(), rejectedRow.eventId())) == 0);
        }
    }

    @Test
    void rowsArePublishedInSeqOrder() {
        UUID orderId = UUID.randomUUID(); // one key = one partition, so offsets show send order
        orders.add(orderId);
        try (RelayTestSupport.TopicReader reader = new RelayTestSupport.TopicReader()) {
            List<UUID> ids = RelayTestSupport.writeRows(writer, txm, orderId, 25);
            events.addAll(ids);

            List<ConsumerRecord<byte[], byte[]>> got = reader.read(RelayTestSupport.strings(ids), 25, Duration.ofSeconds(60));
            assertThat(got).hasSize(25);
            List<String> inOffsetOrder = got.stream()
                    .sorted((x, y) -> Long.compare(x.offset(), y.offset()))
                    .map(r -> RelayTestSupport.eventIdOf(r.value()))
                    .toList();
            assertThat(inOffsetOrder).as("topic order == seq order").containsExactlyElementsOf(ids.stream().map(UUID::toString).toList());

            await("all marked", Duration.ofSeconds(10), () -> RelayTestSupport.unpublished(jdbc, ids) == 0);
            List<OffsetDateTime> publishedAt = jdbc.sql("SELECT published_at FROM outbox WHERE event_id = ANY(:ids) ORDER BY seq")
                    .param("ids", ids.toArray(UUID[]::new)).query(OffsetDateTime.class).list();
            assertThat(publishedAt).as("published_at grows with seq").isSorted();
        }
    }

    @Test
    void relayMetricsAreVisibleAtActuatorMetrics() throws Exception {
        HttpClient http = HttpClient.newHttpClient();
        for (String name : List.of("inventory.relay.quarantined", "inventory.outbox.quarantined", "inventory.outbox.oldest_unpublished_age_seconds")) {
            HttpResponse<String> res = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/actuator/metrics/" + name)).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(res.statusCode()).as(name).isEqualTo(200);
            assertThat(res.body()).contains("\"name\":\"" + name + "\"");
        }
    }
}
