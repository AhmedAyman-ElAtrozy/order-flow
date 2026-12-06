package com.orderflow.inventory.persistence;

import java.time.Duration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Retention deletes (Task 28, ADR-048), ONE rule: a PUBLISHED, non-quarantined outbox row goes
 * once it is older than the outbox retention (an unpublished or quarantined row can never be
 * selected); an inbox row goes once older than the inbox retention (at least twice the topic
 * retention). Each call deletes at most {@code limit} rows, oldest first, in one short statement.
 */
@Repository
public class RetentionRepository {

    private final JdbcClient jdbc;

    public RetentionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public int pruneOutbox(Duration olderThan, int limit) {
        return jdbc.sql("""
                DELETE FROM outbox WHERE seq IN (
                    SELECT seq FROM outbox
                     WHERE published_at IS NOT NULL AND quarantined_at IS NULL
                       AND published_at < now() - make_interval(secs => :secs)
                     ORDER BY published_at LIMIT :limit)""")
                .param("secs", (double) olderThan.toSeconds()).param("limit", limit).update();
    }

    public int pruneProcessedEvents(Duration olderThan, int limit) {
        return jdbc.sql("""
                DELETE FROM processed_events WHERE event_id IN (
                    SELECT event_id FROM processed_events
                     WHERE processed_at < now() - make_interval(secs => :secs)
                     ORDER BY processed_at LIMIT :limit)""")
                .param("secs", (double) olderThan.toSeconds()).param("limit", limit).update();
    }
}
