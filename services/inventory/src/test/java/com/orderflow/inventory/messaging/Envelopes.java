package com.orderflow.inventory.messaging;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import tools.jackson.databind.json.JsonMapper;

/** Builds Order* envelopes as the Orchestrator writes them (contracts/events.md). */
public final class Envelopes {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private Envelopes() {}

    public record Line(String sku, int quantity) {}

    public static Map<String, Object> base(String type, UUID eventId, UUID orderId, UUID correlationId) {
        Map<String, Object> e = new LinkedHashMap<>();
        e.put("eventId", eventId.toString());
        e.put("type", type);
        e.put("version", 1);
        e.put("occurredAt", "2026-12-02T10:15:30.123Z");
        e.put("orderId", orderId.toString());
        e.put("correlationId", correlationId.toString());
        e.put("causationId", correlationId.toString());
        e.put("producer", "order-orchestrator");
        return e;
    }

    public static String orderCreated(UUID eventId, UUID orderId, UUID correlationId, List<Line> lines) {
        Map<String, Object> e = base("OrderCreated", eventId, orderId, correlationId);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("customerId", "3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01");
        data.put("items", lines.stream().map(l -> Map.of("sku", l.sku(), "quantity", l.quantity())).toList());
        data.put("totalMinor", 1000);
        data.put("currency", "EGP");
        e.put("data", data);
        return JSON.writeValueAsString(e);
    }

    public static String orderCancelled(UUID eventId, UUID orderId, UUID correlationId, String reason) {
        Map<String, Object> e = base("OrderCancelled", eventId, orderId, correlationId);
        e.put("data", Map.of("reason", reason));
        return JSON.writeValueAsString(e);
    }

    public static String orderConfirmed(UUID eventId, UUID orderId, UUID correlationId) {
        Map<String, Object> e = base("OrderConfirmed", eventId, orderId, correlationId);
        e.put("data", Map.of());
        return JSON.writeValueAsString(e);
    }

    public static String of(Map<String, Object> envelope) {
        return JSON.writeValueAsString(envelope);
    }
}
