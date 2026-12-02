package com.orderflow.inventory.messaging.out;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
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

    public RelayMetrics(MeterRegistry registry, JdbcClient jdbc) {
        this.poison = Counter.builder("inventory.outbox.poison_total")
                .description("Outbox rows that failed to publish poison-threshold times in a row")
                .register(registry);
        Gauge.builder("inventory.outbox.oldest_unpublished_age_seconds", jdbc, RelayMetrics::oldestAge)
                .description("Age in seconds of the oldest unpublished outbox row (0 if none)")
                .baseUnit("seconds")
                .register(registry);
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
