package com.orderflow.inventory.messaging.out;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Outbox relay settings (application.yml, env overridable). ADR-031.
 *
 * @param enabled INVENTORY_RELAY_ENABLED, default true (tests turn it off unless they test it)
 * @param lockKey advisory lock id, default 7351662140022 (the Orchestrator uses ...021)
 * @param pollIntervalMs idle wait when nothing is unpublished, default 250
 * @param batchSize rows read per query, default 100
 * @param retryBackoffMs first wait after a failure, default 1000; doubles per consecutive failure
 * @param maxBackoffMs back-off cap, default 30000
 * @param poisonThreshold counted send failures of ONE row (counted only while a broker answers)
 *     before the row is QUARANTINED and the relay goes on with other orders, default 10 (ADR-046)
 * @param sendTimeoutMs how long one synchronous send may take before it counts as failed, default 30000
 */
@ConfigurationProperties("inventory.relay")
public record RelayProperties(
        boolean enabled,
        long lockKey,
        long pollIntervalMs,
        int batchSize,
        long retryBackoffMs,
        long maxBackoffMs,
        int poisonThreshold,
        long sendTimeoutMs) {}
