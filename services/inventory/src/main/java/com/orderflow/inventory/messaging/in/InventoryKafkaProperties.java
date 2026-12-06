package com.orderflow.inventory.messaging.in;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Kafka settings for the orders consumer (application.yml, env overridable).
 *
 * @param bootstrapServers KAFKA_BROKERS, default 127.0.0.1:9092 (in compose: kafka:19092)
 * @param groupId INVENTORY_KAFKA_GROUP_ID, default inventory-orders (contracts/topics.md)
 * @param ordersTopic default orderflow.orders.v1 (tests use unique temporary topics)
 * @param dlqTopic default orderflow.orders.v1.dlq
 * @param consumerEnabled INVENTORY_CONSUMER_ENABLED, default true (tests that do not need Kafka turn it off)
 * @param concurrency listener threads, default 3 = one per partition
 * @param retryInitialMs first back-off for a transient failure, default 500
 * @param retryMaxMs back-off cap, default 30000 (no maximum number of attempts)
 * @param permanentMaxAttempts a PERMANENT handler failure is tried this many times, then the
 *     record goes to the DLQ and is committed (INVENTORY_PERMANENT_MAX_ATTEMPTS, default 5)
 * @param permanentRetryInitialMs first back-off between those attempts, doubling
 *     (INVENTORY_PERMANENT_RETRY_INITIAL_MS, default 500)
 */
@ConfigurationProperties("inventory.kafka")
public record InventoryKafkaProperties(
        String bootstrapServers,
        String groupId,
        String ordersTopic,
        String dlqTopic,
        boolean consumerEnabled,
        int concurrency,
        long retryInitialMs,
        long retryMaxMs,
        int permanentMaxAttempts,
        long permanentRetryInitialMs) {}
