package com.orderflow.inventory.persistence;

import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * The transactional outbox (rule 2). Handlers insert rows in the same transaction as the state
 * change; the relay (Task 14) publishes them in {@code seq} order.
 */
@Repository
public class OutboxRepository {

    public static final String TOPIC = "orderflow.inventory.v1";

    public record Row(long seq, UUID eventId, String topic, String msgKey, String eventType, String payload) {}

    private final JdbcClient jdbc;

    public OutboxRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * @param msgKey the orderId: the Kafka key, never anything else (rule 8)
     * @param payload the serialized envelope; stored as {@code json}, so these exact bytes are
     *     what gets published
     * @return the row's seq
     */
    public long insert(UUID eventId, String msgKey, String eventType, String payload) {
        return jdbc.sql("""
                INSERT INTO outbox (event_id, topic, msg_key, event_type, payload)
                VALUES (:eventId, :topic, :key, :type, CAST(:payload AS json))
                RETURNING seq
                """)
                .param("eventId", eventId)
                .param("topic", TOPIC)
                .param("key", msgKey)
                .param("type", eventType)
                .param("payload", payload)
                .query(Long.class)
                .single();
    }

    /**
     * The database clock of the current transaction, as ISO-8601 UTC with milliseconds and a Z
     * (contracts/events.md: occurredAt). The same clock as the state change it announces.
     */
    public String transactionTimeUtc() {
        return jdbc.sql("SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')")
                .query(String.class)
                .single();
    }

    /** Unpublished rows, oldest first. Served by the partial index on {@code published_at IS NULL}. */
    public List<Row> unpublished(int limit) {
        return jdbc.sql("""
                SELECT seq, event_id, topic, msg_key, event_type, payload::text AS payload
                  FROM outbox WHERE published_at IS NULL ORDER BY seq LIMIT :limit
                """)
                .param("limit", limit)
                .query((rs, n) -> new Row(
                        rs.getLong("seq"),
                        rs.getObject("event_id", UUID.class),
                        rs.getString("topic"),
                        rs.getString("msg_key"),
                        rs.getString("event_type"),
                        rs.getString("payload")))
                .list();
    }

    /** Marks a row published, only once (after the broker ack). */
    public boolean markPublished(long seq) {
        return jdbc.sql("UPDATE outbox SET published_at = now() WHERE seq = :seq AND published_at IS NULL")
                .param("seq", seq)
                .update() == 1;
    }

    public List<Row> forOrder(String orderId) {
        return jdbc.sql("""
                SELECT seq, event_id, topic, msg_key, event_type, payload::text AS payload
                  FROM outbox WHERE msg_key = :key ORDER BY seq
                """)
                .param("key", orderId)
                .query((rs, n) -> new Row(
                        rs.getLong("seq"),
                        rs.getObject("event_id", UUID.class),
                        rs.getString("topic"),
                        rs.getString("msg_key"),
                        rs.getString("event_type"),
                        rs.getString("payload")))
                .list();
    }
}
