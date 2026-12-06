package com.orderflow.inventory.persistence;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Retention (Task 28, ADR-048), application.yml, env overridable.
 *
 * @param enabled INVENTORY_RETENTION_ENABLED, default true (tests turn it off)
 * @param intervalMs INVENTORY_RETENTION_INTERVAL_MS, default 3600000 (1 h)
 * @param batch INVENTORY_RETENTION_BATCH, rows per DELETE, default 500
 * @param topicRetentionHours TOPIC_RETENTION_HOURS, default 168: the topics' retention.ms
 * @param outboxRetentionHours INVENTORY_OUTBOX_RETENTION_HOURS, default 168 (published rows only)
 * @param inboxRetentionHours INVENTORY_INBOX_RETENTION_HOURS, default 336; at least twice the
 *     topic retention, or the application does not start
 */
@ConfigurationProperties("inventory.retention")
public record RetentionProperties(
        boolean enabled,
        long intervalMs,
        int batch,
        long topicRetentionHours,
        long outboxRetentionHours,
        long inboxRetentionHours) {

    public RetentionProperties {
        if (inboxRetentionHours < 2 * topicRetentionHours) {
            throw new IllegalStateException("inventory.retention.inbox-retention-hours (" + inboxRetentionHours
                    + ") must be at least twice topic-retention-hours (" + topicRetentionHours
                    + "): a record still on a topic must find its inbox row (ADR-048)");
        }
        if (batch <= 0 || outboxRetentionHours <= 0 || intervalMs <= 0) {
            throw new IllegalStateException("inventory.retention: batch, interval-ms and outbox-retention-hours must be positive");
        }
    }
}
