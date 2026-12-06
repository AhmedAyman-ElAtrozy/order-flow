package com.orderflow.inventory.messaging.out;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Relay health, visible at /actuator/metrics (ADR-031):
 *
 * <ul>
 *   <li>{@code inventory.relay.quarantined}: rows quarantined after {@code poison-threshold}
 *       counted send failures (ADR-046); {@code inventory.outbox.quarantined}: rows quarantined and
 *       not released (each holds back the later rows of its order);
 *   <li>{@code inventory.outbox.oldest_unpublished_age_seconds}: age of the oldest unpublished row,
 *       0 when the outbox is drained. A stuck row makes this grow without bound: alert on it.
 * </ul>
 */
@Component
public class RelayMetrics {

    private final Counter quarantined;
    private final Counter publishErrors;
    private final AtomicInteger leader = new AtomicInteger();

    public RelayMetrics(MeterRegistry registry, JdbcClient jdbc) {
        // Task 27: same meaning as the Orchestrator's orchestrator_relay_* and outbox_* metrics.
        this.publishErrors = Counter.builder("inventory.relay.publish_errors")
                .description("Outbox relay send failures (the row stays unpublished and is retried)")
                .register(registry);
        Gauge.builder("inventory.relay.leader", leader, AtomicInteger::get)
                .description("1 while this instance holds the relay advisory lock; summed over instances it must be 1")
                .register(registry);
        Gauge.builder("inventory.outbox.unpublished", jdbc, RelayMetrics::unpublished)
                .description("Outbox rows not yet published (NaN if the database cannot be reached)")
                .register(registry);
        this.quarantined = Counter.builder("inventory.relay.quarantined")
                .description("Outbox rows quarantined after poison-threshold counted send failures (ADR-046)")
                .register(registry);
        Gauge.builder("inventory.outbox.quarantined", jdbc, RelayMetrics::quarantinedRows)
                .description("Outbox rows quarantined and not released (NaN if the database cannot be reached)")
                .register(registry);
        Gauge.builder("inventory.outbox.oldest_unpublished_age_seconds", jdbc, RelayMetrics::oldestAge)
                .description("Age in seconds of the oldest unpublished outbox row (0 if none)")
                .baseUnit("seconds")
                .register(registry);
    }

    public void publishError() {
        publishErrors.increment();
    }

    public void leader(boolean isLeader) {
        leader.set(isLeader ? 1 : 0);
    }

    static double unpublished(JdbcClient jdbc) {
        try {
            Long n = jdbc.sql("SELECT count(*) FROM outbox WHERE published_at IS NULL").query(Long.class).single();
            return n == null ? 0 : n;
        } catch (RuntimeException e) {
            return Double.NaN;
        }
    }

    public void quarantined() {
        quarantined.increment();
    }

    public double quarantinedCount() {
        return quarantined.count();
    }

    static double quarantinedRows(JdbcClient jdbc) {
        try {
            Long n = jdbc.sql("SELECT count(*) FROM outbox WHERE quarantined_at IS NOT NULL AND published_at IS NULL").query(Long.class).single();
            return n == null ? 0 : n;
        } catch (RuntimeException e) {
            return Double.NaN;
        }
    }

    /** Served by the partial index on unpublished rows. NaN if the database cannot be reached. */
    static double oldestAge(JdbcClient jdbc) {
        try {
            Double age = jdbc.sql("""
                    SELECT COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0)::float8
                      FROM outbox WHERE published_at IS NULL
                    """).query(Double.class).single();
            return age == null ? 0 : age;
        } catch (RuntimeException e) {
            return Double.NaN;
        }
    }
}
