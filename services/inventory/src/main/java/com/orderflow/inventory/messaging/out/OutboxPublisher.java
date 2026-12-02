package com.orderflow.inventory.messaging.out;

/**
 * Sends one outbox row to Kafka and returns only after the broker acknowledged it (acks=all).
 * Throws on any failure; the relay then retries the same row.
 */
public interface OutboxPublisher {
    void publish(String topic, byte[] key, byte[] value) throws Exception;
}
