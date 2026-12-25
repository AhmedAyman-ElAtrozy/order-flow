package com.orderflow.inventory.domain;

import static org.assertj.core.api.Assertions.assertThat;

import com.orderflow.inventory.ContractValidator;
import com.orderflow.inventory.TestData;
import com.orderflow.inventory.persistence.InboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository;
import com.orderflow.inventory.persistence.OutboxRepository.Row;
import com.orderflow.inventory.persistence.ReservationRepository;
import com.orderflow.inventory.persistence.ReservationRepository.Status;
import com.orderflow.inventory.persistence.StockRepository;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Handlers called directly (no Kafka yet), against the real Postgres. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class HandlersTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Autowired ReserveStockHandler reserve;
    @Autowired ReleaseReservationHandler release;
    @Autowired CommitReservationHandler commit;
    @Autowired StockRepository stock;
    @Autowired ReservationRepository reservations;
    @Autowired InboxRepository inbox;
    @Autowired OutboxRepository outbox;
    @Autowired JdbcClient jdbc;

    String a;
    String b;
    UUID orderId;
    UUID correlationId;
    final List<UUID> events = new ArrayList<>();

    @BeforeEach
    void setUp() {
        String base = TestData.sku();
        a = base + "-A";
        b = base + "-B";
        orderId = UUID.randomUUID();
        correlationId = UUID.randomUUID();
        stock.upsert(a, 10);
        stock.upsert(b, 10);
    }

    @AfterEach
    void cleanUp() {
        TestData.deleteOrder(jdbc, orderId);
        TestData.deleteEvents(jdbc, events.toArray(UUID[]::new));
        TestData.deleteSkus(jdbc, a, b);
    }

    private EventMeta newEvent() {
        UUID id = UUID.randomUUID();
        events.add(id);
        return new EventMeta(id, orderId, correlationId);
    }

    private List<Row> outboxRows() {
        return outbox.forOrder(orderId.toString());
    }

    private Status status() {
        return reservations.findByOrderId(orderId).orElseThrow().status();
    }

    private static JsonNode parse(Row row) {
        return JSON.readTree(row.payload());
    }

    /** The envelope rules every Inventory* event must follow. */
    private void assertEnvelope(Row row, String type, EventMeta cause) {
        JsonNode e = parse(row);
        assertThat(row.topic()).isEqualTo("orderflow.inventory.v1");
        assertThat(row.msgKey()).as("Kafka key = orderId").isEqualTo(orderId.toString());
        assertThat(row.eventType()).isEqualTo(type);
        assertThat(e.get("eventId").asString()).isEqualTo(row.eventId().toString());
        assertThat(e.get("type").asString()).isEqualTo(type);
        assertThat(e.get("version").asInt()).isEqualTo(1);
        assertThat(e.get("producer").asString()).isEqualTo("inventory");
        assertThat(e.get("orderId").asString()).isEqualTo(orderId.toString());
        assertThat(e.get("correlationId").asString()).as("copied from the incoming event").isEqualTo(cause.correlationId().toString());
        assertThat(e.get("causationId").asString()).as("= incoming eventId").isEqualTo(cause.eventId().toString());
        assertThat(e.get("occurredAt").asString()).matches("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{3}Z");
    }

    // --- Reserve -------------------------------------------------------------

    @Test
    void reserveWritesInboxStockReservationAndInventoryReservedTogether() throws Exception {
        EventMeta ev = newEvent();
        HandlerOutcome out = reserve.handle(ev, List.of(new Item(b, 2), new Item(a, 3)));

        assertThat(out).isEqualTo(HandlerOutcome.RESERVED);
        assertThat(inbox.contains(ev.eventId())).isTrue();
        assertThat(stock.available(a)).contains(7);
        assertThat(stock.available(b)).contains(8);
        assertThat(status()).isEqualTo(Status.RESERVED);

        List<Row> rows = outboxRows();
        assertThat(rows).hasSize(1);
        assertEnvelope(rows.get(0), "InventoryReserved", ev);
        JsonNode items = parse(rows.get(0)).get("data").get("items");
        assertThat(items.size()).isEqualTo(2);
        assertThat(items.get(0).get("sku").asString()).isEqualTo(a);
        assertThat(items.get(0).get("quantity").asInt()).isEqualTo(3);
        ContractValidator.validate(List.of(rows.get(0).payload()));
    }

    @Test
    void rejectionWritesInventoryRejectedAndChangesNoStock() throws Exception {
        stock.upsert(b, 1);
        EventMeta ev = newEvent();
        HandlerOutcome out = reserve.handle(ev, List.of(new Item(a, 3), new Item(b, 2)));

        assertThat(out).isEqualTo(HandlerOutcome.REJECTED);
        assertThat(inbox.contains(ev.eventId())).isTrue();
        assertThat(stock.available(a)).as("no partial decrement").contains(10);
        assertThat(stock.available(b)).contains(1);
        assertThat(status()).isEqualTo(Status.REJECTED);

        List<Row> rows = outboxRows();
        assertThat(rows).hasSize(1);
        assertEnvelope(rows.get(0), "InventoryRejected", ev);
        JsonNode data = parse(rows.get(0)).get("data");
        assertThat(data.get("reason").asString()).isEqualTo("OUT_OF_STOCK");
        assertThat(data.get("sku").asString()).isEqualTo(b);
        ContractValidator.validate(List.of(rows.get(0).payload()));
    }

    @Test
    void unknownSkuIsRejectedWithItsReason() throws Exception {
        String ghost = TestData.sku();
        EventMeta ev = newEvent();
        assertThat(reserve.handle(ev, List.of(new Item(ghost, 1)))).isEqualTo(HandlerOutcome.REJECTED);
        JsonNode data = parse(outboxRows().get(0)).get("data");
        assertThat(data.get("reason").asString()).isEqualTo("UNKNOWN_SKU");
        assertThat(data.get("sku").asString()).isEqualTo(ghost);
        ContractValidator.validate(List.of(outboxRows().get(0).payload()));
    }

    @Test
    void duplicateEventIdIsANoOp() {
        EventMeta ev = newEvent();
        assertThat(reserve.handle(ev, List.of(new Item(a, 2)))).isEqualTo(HandlerOutcome.RESERVED);
        assertThat(reserve.handle(ev, List.of(new Item(a, 2)))).isEqualTo(HandlerOutcome.DUPLICATE_EVENT);

        assertThat(stock.available(a)).as("decremented once").contains(8);
        assertThat(outboxRows()).as("one event").hasSize(1);
        assertThat(status()).isEqualTo(Status.RESERVED);
    }

    // --- Release -------------------------------------------------------------

    @Test
    void releaseReturnsStockOnceAndEmitsInventoryReleasedOnce() throws Exception {
        reserve.handle(newEvent(), List.of(new Item(a, 4), new Item(b, 1)));
        EventMeta cancel1 = newEvent();
        EventMeta cancel2 = newEvent(); // a second OrderCancelled with a different eventId

        assertThat(release.handle(cancel1)).isEqualTo(HandlerOutcome.RELEASED);
        assertThat(release.handle(cancel2)).isEqualTo(HandlerOutcome.NOTHING_TO_RELEASE);
        assertThat(release.handle(cancel1)).isEqualTo(HandlerOutcome.DUPLICATE_EVENT);

        assertThat(stock.available(a)).as("restored exactly once").contains(10);
        assertThat(stock.available(b)).contains(10);
        assertThat(status()).isEqualTo(Status.RELEASED);

        List<Row> released = outboxRows().stream().filter(r -> r.eventType().equals("InventoryReleased")).toList();
        assertThat(released).hasSize(1);
        assertEnvelope(released.get(0), "InventoryReleased", cancel1);
        assertThat(parse(released.get(0)).get("data").size()).as("data is {}").isZero();
        ContractValidator.validate(outboxRows().stream().map(Row::payload).toList());
    }

    @Test
    void releasingAnOrderWithNoReservationEmitsNothingAndKeepsATombstone() {
        EventMeta ev = newEvent();
        assertThat(release.handle(ev)).isEqualTo(HandlerOutcome.NOTHING_TO_RELEASE);
        assertThat(inbox.contains(ev.eventId())).as("still recorded, so a redelivery is a duplicate").isTrue();
        assertThat(outboxRows()).isEmpty();
        assertThat(status()).as("blocks a late OrderCreated (D-82)").isEqualTo(Status.REJECTED);
    }

    /** D-82: OrderCreated went to the DLQ, the order was cancelled, then the OrderCreated was replayed. */
    @Test
    void orderCreatedAppliedAfterTheCancelTakesNoStockAndEmitsNothing() {
        EventMeta cancel = newEvent();
        EventMeta lateCreated = newEvent();
        assertThat(release.handle(cancel)).isEqualTo(HandlerOutcome.NOTHING_TO_RELEASE);

        assertThat(reserve.handle(lateCreated, List.of(new Item(a, 3), new Item(b, 2)))).isEqualTo(HandlerOutcome.ALREADY_ANSWERED);

        assertThat(stock.available(a)).as("no stock taken").contains(10);
        assertThat(stock.available(b)).as("no stock taken").contains(10);
        assertThat(status()).isEqualTo(Status.REJECTED);
        assertThat(outboxRows()).as("no InventoryReserved, InventoryRejected or InventoryReleased").isEmpty();
        assertThat(inbox.contains(lateCreated.eventId())).as("recorded, so a second replay is a duplicate").isTrue();

        // Replays of either event, with the same or a new eventId, still change nothing.
        assertThat(release.handle(cancel)).isEqualTo(HandlerOutcome.DUPLICATE_EVENT);
        assertThat(release.handle(newEvent())).isEqualTo(HandlerOutcome.NOTHING_TO_RELEASE);
        assertThat(reserve.handle(lateCreated, List.of(new Item(a, 3)))).isEqualTo(HandlerOutcome.DUPLICATE_EVENT);
        assertThat(stock.available(a)).contains(10);
        assertThat(outboxRows()).isEmpty();
    }

    @Test
    void createdThenCancelledPutsTheStockBackToItsStartAndAReplayedCancelReleasesNothingMore() {
        assertThat(reserve.handle(newEvent(), List.of(new Item(a, 3), new Item(b, 2)))).isEqualTo(HandlerOutcome.RESERVED);
        assertThat(stock.available(a)).contains(7);
        assertThat(stock.available(b)).contains(8);
        EventMeta cancel = newEvent();
        assertThat(release.handle(cancel)).isEqualTo(HandlerOutcome.RELEASED);

        // The same OrderCancelled again: first stopped by the inbox, then (inbox row pruned) by the status guard.
        assertThat(release.handle(cancel)).isEqualTo(HandlerOutcome.DUPLICATE_EVENT);
        TestData.deleteInboxRow(jdbc, cancel.eventId());
        assertThat(release.handle(cancel)).isEqualTo(HandlerOutcome.NOTHING_TO_RELEASE);

        assertThat(stock.available(a)).as("back to the start, once").contains(10);
        assertThat(stock.available(b)).as("back to the start, once").contains(10);
        assertThat(status()).as("the tombstone never overwrites an existing row").isEqualTo(Status.RELEASED);
        assertThat(outboxRows()).extracting(Row::eventType).containsExactly("InventoryReserved", "InventoryReleased");
    }

    @Test
    void releasingARejectedOrderIsANoOp() {
        stock.upsert(a, 0);
        reserve.handle(newEvent(), List.of(new Item(a, 1)));
        assertThat(release.handle(newEvent())).isEqualTo(HandlerOutcome.NOTHING_TO_RELEASE);
        assertThat(stock.available(a)).contains(0);
        assertThat(outboxRows()).extracting(Row::eventType).containsExactly("InventoryRejected");
    }

    // --- Commit --------------------------------------------------------------

    @Test
    void commitMovesReservedToCommittedWithoutAnEvent() {
        reserve.handle(newEvent(), List.of(new Item(a, 2)));
        assertThat(commit.handle(newEvent())).isEqualTo(HandlerOutcome.COMMITTED);
        assertThat(status()).isEqualTo(Status.COMMITTED);
        assertThat(stock.available(a)).as("units stay taken").contains(8);
        assertThat(outboxRows()).extracting(Row::eventType).containsExactly("InventoryReserved");
    }

    @Test
    void releaseAfterCommitIsANoOp() {
        reserve.handle(newEvent(), List.of(new Item(a, 2)));
        commit.handle(newEvent());
        assertThat(release.handle(newEvent())).isEqualTo(HandlerOutcome.NOTHING_TO_RELEASE);
        assertThat(stock.available(a)).as("committed units are not returned").contains(8);
        assertThat(status()).isEqualTo(Status.COMMITTED);
        assertThat(outboxRows()).extracting(Row::eventType).containsExactly("InventoryReserved");
    }

    @Test
    void commitAfterReleaseIsANoOp() {
        reserve.handle(newEvent(), List.of(new Item(a, 2)));
        release.handle(newEvent());
        assertThat(commit.handle(newEvent())).isEqualTo(HandlerOutcome.NOTHING_TO_COMMIT);
        assertThat(status()).isEqualTo(Status.RELEASED);
        assertThat(stock.available(a)).contains(10);
    }

    // --- ADR-028: answer once ------------------------------------------------

    @Test
    void duplicateOrderCreatedWithANewEventIdAfterReleaseDoesNotReReserve() {
        reserve.handle(newEvent(), List.of(new Item(a, 3)));
        release.handle(newEvent());
        int eventsBefore = outboxRows().size();

        EventMeta replay = newEvent(); // same order, NEW eventId
        assertThat(reserve.handle(replay, List.of(new Item(a, 3)))).isEqualTo(HandlerOutcome.ALREADY_ANSWERED);

        assertThat(stock.available(a)).as("not re-reserved").contains(10);
        assertThat(status()).isEqualTo(Status.RELEASED);
        assertThat(outboxRows()).as("nothing emitted").hasSize(eventsBefore);
        assertThat(inbox.contains(replay.eventId())).as("recorded, so its own redelivery is a duplicate").isTrue();
    }

    @Test
    void duplicateOrderCreatedWithANewEventIdAfterRejectionDoesNotReserveEvenWithStock() {
        stock.upsert(a, 0);
        reserve.handle(newEvent(), List.of(new Item(a, 1)));
        stock.upsert(a, 10); // stock arrives later

        assertThat(reserve.handle(newEvent(), List.of(new Item(a, 1)))).isEqualTo(HandlerOutcome.ALREADY_ANSWERED);
        assertThat(stock.available(a)).contains(10);
        assertThat(status()).isEqualTo(Status.REJECTED);
        assertThat(outboxRows()).extracting(Row::eventType).containsExactly("InventoryRejected");
    }

    @Test
    void duplicateOrderCreatedWithANewEventIdWhileReservedChangesNothing() {
        reserve.handle(newEvent(), List.of(new Item(a, 3)));
        assertThat(reserve.handle(newEvent(), List.of(new Item(a, 3)))).isEqualTo(HandlerOutcome.ALREADY_ANSWERED);
        assertThat(stock.available(a)).contains(7);
        assertThat(outboxRows()).hasSize(1);
    }
}
