package com.orderflow.inventory.persistence;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * The inbox ({@code processed_events}). Rule 3: a handler inserts the incoming eventId FIRST,
 * in the same transaction as its effect. A duplicate insert means "already applied".
 */
@Repository
public class InboxRepository {

    private final JdbcClient jdbc;

    public InboxRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * @return true if this eventId is new (the caller applies the effect), false if it was
     *     already processed (the caller does nothing). ON CONFLICT DO NOTHING instead of catching
     *     a unique violation, so the surrounding transaction is not aborted.
     */
    public boolean tryInsert(UUID eventId) {
        int rows = jdbc.sql("INSERT INTO processed_events (event_id) VALUES (:id) ON CONFLICT (event_id) DO NOTHING")
                .param("id", eventId)
                .update();
        return rows == 1;
    }

    public boolean contains(UUID eventId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = :id)")
                .param("id", eventId)
                .query(Boolean.class)
                .single();
    }
}
