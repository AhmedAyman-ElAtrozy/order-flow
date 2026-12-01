package com.orderflow.inventory.domain;

import java.util.Objects;
import java.util.UUID;

/**
 * The parts of an incoming envelope a handler needs. Task 13's listener builds it from the
 * validated Kafka message; tests build it directly.
 *
 * @param eventId the incoming event's id: the inbox key, and the causationId of what we emit
 * @param orderId the order (and the Kafka key of what we emit)
 * @param correlationId copied unchanged onto what we emit
 */
public record EventMeta(UUID eventId, UUID orderId, UUID correlationId) {
    public EventMeta {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(correlationId, "correlationId");
    }
}
