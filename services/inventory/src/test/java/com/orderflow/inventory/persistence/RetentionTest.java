package com.orderflow.inventory.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Task 28 (ADR-048): only PUBLISHED, non-quarantined outbox rows older than the horizon are
 * deleted; unpublished and quarantined rows survive however old; inbox rows older than the horizon
 * go, younger ones stay; small batches. The test's rows are backdated ~400 days and pruned with a
 * 399-day horizon, so the dev database's real rows are never touched.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class RetentionTest {

    private static final Duration HORIZON = Duration.ofDays(399);

    @Autowired JdbcClient jdbc;
    @Autowired RetentionJob job;

    private final List<UUID> outboxIds = new java.util.ArrayList<>();
    private final List<UUID> inboxIds = new java.util.ArrayList<>();

    @AfterEach
    void cleanUp() {
        // never leave rows for the dev relay to send
        jdbc.sql("DELETE FROM outbox WHERE event_id = ANY(:ids)").param("ids", outboxIds.toArray(UUID[]::new)).update();
        jdbc.sql("DELETE FROM processed_events WHERE event_id = ANY(:ids)").param("ids", inboxIds.toArray(UUID[]::new)).update();
    }

    private UUID outbox(OffsetDateTime created, OffsetDateTime published, OffsetDateTime quarantined) {
        UUID id = UUID.randomUUID();
        outboxIds.add(id);
        jdbc.sql("""
                INSERT INTO outbox (event_id, topic, msg_key, event_type, payload, created_at, published_at, quarantined_at, failure_count)
                VALUES (:id, 'orderflow.inventory.v1', :key, 'InventoryReleased', '{}'::json, :created, :published, :quarantined, :failures)""")
                .param("id", id).param("key", UUID.randomUUID().toString()).param("created", created)
                .param("published", published).param("quarantined", quarantined).param("failures", quarantined == null ? 0 : 10)
                .update();
        return id;
    }

    private UUID inbox(OffsetDateTime at) {
        UUID id = UUID.randomUUID();
        inboxIds.add(id);
        jdbc.sql("INSERT INTO processed_events (event_id, processed_at) VALUES (:id, :at)").param("id", id).param("at", at).update();
        return id;
    }

    private boolean exists(String table, UUID id) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM " + table + " WHERE event_id = :id)").param("id", id).query(Boolean.class).single();
    }

    @Test
    void onlyOldPublishedOutboxRowsAndOldInboxRowsAreDeleted() {
        OffsetDateTime old = OffsetDateTime.now().minusDays(400);
        OffsetDateTime now = OffsetDateTime.now();
        UUID oldPublished1 = outbox(old, old, null);
        UUID oldPublished2 = outbox(old, old, null);
        UUID oldPublished3 = outbox(old, old, null);
        UUID recentPublished = outbox(now, now, null);
        UUID oldUnpublished = outbox(old, null, null);
        UUID oldQuarantined = outbox(old, null, old);
        UUID oldInbox = inbox(old);
        UUID recentInbox = inbox(now);

        RetentionJob.Result r = job.runOnce(HORIZON, HORIZON, 1); // batches of one row
        assertThat(r.outbox()).isGreaterThanOrEqualTo(3);
        assertThat(r.processedEvents()).isGreaterThanOrEqualTo(1);

        assertThat(List.of(oldPublished1, oldPublished2, oldPublished3)).noneMatch(id -> exists("outbox", id));
        assertThat(exists("outbox", recentPublished)).as("recent published row stays").isTrue();
        assertThat(exists("outbox", oldUnpublished)).as("an UNPUBLISHED row is never deleted").isTrue();
        assertThat(exists("outbox", oldQuarantined)).as("a QUARANTINED row is never deleted").isTrue();
        assertThat(exists("processed_events", oldInbox)).as("old inbox row deleted").isFalse();
        assertThat(exists("processed_events", recentInbox)).as("recent inbox row stays").isTrue();
    }

    @Test
    void anInboxRetentionUnderTwiceTheTopicRetentionIsRejected() {
        assertThatThrownBy(() -> new RetentionProperties(true, 1000, 10, 168, 168, 335))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("twice");
        assertThat(new RetentionProperties(true, 1000, 10, 168, 168, 336).inboxRetentionHours()).isEqualTo(336);
    }
}
