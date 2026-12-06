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
 *   <li>{@code inventory.outbox.poison_total}: rows that failed {@code poison-threshold} times in a
 *       row (counted once per row each time it crosses the threshold);
 *   <li>{@code inventory.outbox.oldest_unpublished_age_seconds}: age of the oldest unpublished row,
 *       0 when the outbox is drained. A stuck row makes this grow without bound: alert on it.
 * </ul>
 */
@Component
public class RelayMetrics {

    private final Counter poison;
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
        this.poison = Counter.builder("inventory.outbox.poison_total")
                .description("Outbox rows that failed to publish poison-threshold times in a row")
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

    public void poisonRow() {
        poison.increment();
    }

    public double poisonCount() {
        return poison.count();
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
