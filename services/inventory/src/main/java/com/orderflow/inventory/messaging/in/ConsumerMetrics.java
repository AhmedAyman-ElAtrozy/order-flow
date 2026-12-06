package com.orderflow.inventory.messaging.in;

import com.orderflow.inventory.domain.HandlerOutcome;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.EnumMap;
import java.util.Map;
import org.springframework.stereotype.Component;

/**
 * Orders-topic consumer metrics (Task 27), exposed on the management port as
 * {@code inventory_kafka_records_total{outcome}} and {@code inventory_dlq_forwards_total}.
 * Outcomes: applied, duplicate, skipped, dlq, retry. Low-cardinality labels only.
 */
@Component
public class ConsumerMetrics {

    private final Map<String, Counter> records = new java.util.HashMap<>();
    private final Counter dlqForwards;
    private final Map<HandlerOutcome, String> outcomeLabel = new EnumMap<>(HandlerOutcome.class);

    public ConsumerMetrics(MeterRegistry registry) {
        for (String o : new String[] {"applied", "duplicate", "skipped", "dlq", "retry"}) {
            records.put(o, Counter.builder("inventory.kafka.records")
                    .description("Orders-topic records handled, by outcome")
                    .tag("outcome", o)
                    .register(registry));
        }
        dlqForwards = Counter.builder("inventory.dlq.forwards")
                .description("Poison records forwarded to orderflow.orders.v1.dlq")
                .register(registry);
        for (HandlerOutcome h : HandlerOutcome.values()) {
            outcomeLabel.put(h, switch (h) {
                case DUPLICATE_EVENT -> "duplicate";
                // nothing changed: an order already answered, nothing to release or commit
                case ALREADY_ANSWERED, NOTHING_TO_RELEASE, NOTHING_TO_COMMIT -> "skipped";
                default -> "applied";
            });
        }
    }

    public void handled(HandlerOutcome outcome) {
        records.get(outcomeLabel.get(outcome)).increment();
    }

    public void skippedUnknown() {
        records.get("skipped").increment();
    }

    public void deadLettered() {
        dlqForwards.increment();
        records.get("dlq").increment();
    }

    public void retried() {
        records.get("retry").increment();
    }
}
