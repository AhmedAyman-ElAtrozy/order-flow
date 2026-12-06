package com.orderflow.inventory.messaging.out;

/**
 * Sends one outbox row to Kafka and returns only after the broker acknowledged it (acks=all).
 * Throws on any failure; the relay then retries the same row.
 */
public interface OutboxPublisher {
    void publish(String topic, byte[] key, byte[] value) throws Exception;

    /**
     * Throws if no broker answers. A failed send counts toward quarantine only while a broker
     * answers: during an outage every row fails and none is at fault (ADR-046). The default
     * (test publishers) is "reachable".
     */
    default void ping() throws Exception {}
}
