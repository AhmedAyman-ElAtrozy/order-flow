package com.orderflow.inventory.messaging.in;

import java.util.UUID;
import tools.jackson.databind.JsonNode;

/** A structurally valid envelope (contracts/events.md). {@code data} is checked per type by the parser. */
public record IncomingEnvelope(
        UUID eventId,
        String type,
        int version,
        UUID orderId,
        UUID correlationId,
        UUID causationId,
        String producer,
        JsonNode data) {}
