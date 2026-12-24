package com.orderflow.inventory;

import java.util.Locale;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Helpers for integration tests against the real compose Postgres. Every test uses fresh SKUs
 * and ids, and deletes what it created, so tests never see each other's rows.
 */
public final class TestData {

    private TestData() {}

    /** A fresh SKU matching the contract pattern, e.g. T-3FA2B1C9D0E4. */
    public static String sku() {
        return "T-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12).toUpperCase(Locale.ROOT);
    }

    public static void deleteOrder(JdbcClient jdbc, UUID orderId) {
        jdbc.sql("DELETE FROM reservation_items WHERE reservation_id IN (SELECT id FROM reservations WHERE order_id = :o)")
                .param("o", orderId)
                .update();
        jdbc.sql("DELETE FROM reservations WHERE order_id = :o").param("o", orderId).update();
        jdbc.sql("DELETE FROM outbox WHERE msg_key = :k").param("k", orderId.toString()).update();
    }

    public static void deleteSkus(JdbcClient jdbc, String... skus) {
        for (String s : skus) {
            jdbc.sql("DELETE FROM reservation_items WHERE sku = :s").param("s", s).update();
            jdbc.sql("DELETE FROM stock WHERE sku = :s").param("s", s).update();
        }
    }

    /** Only the inbox row, as retention does: the event's outbox rows stay. */
    public static void deleteInboxRow(JdbcClient jdbc, UUID eventId) {
        jdbc.sql("DELETE FROM processed_events WHERE event_id = :id").param("id", eventId).update();
    }

    public static void deleteEvents(JdbcClient jdbc, UUID... eventIds) {
        for (UUID id : eventIds) {
            jdbc.sql("DELETE FROM processed_events WHERE event_id = :id").param("id", id).update();
            jdbc.sql("DELETE FROM outbox WHERE event_id = :id").param("id", id).update();
        }
    }
}
