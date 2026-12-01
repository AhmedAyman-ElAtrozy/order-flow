package com.orderflow.inventory.domain;

import com.orderflow.inventory.domain.ReserveResult.RejectReason;
import com.orderflow.inventory.persistence.OutboxRepository;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Builds Inventory* envelopes (contracts/events.md) and writes them to the outbox. It must be
 * called inside the handler's transaction, so the event exists if and only if the state change
 * it announces committed (rule 2).
 *
 * <ul>
 *   <li>producer {@code inventory}, version 1, a fresh eventId;
 *   <li>key = orderId (rule 8);
 *   <li>correlationId copied unchanged from the incoming event; causationId = the incoming eventId;
 *   <li>occurredAt = the database clock of the transaction.
 * </ul>
 */
@Component
public class InventoryEventWriter {

    public static final String PRODUCER = "inventory";

    // Plain mapper: every value written is a string, number, list or map, so no Boot-specific
    // settings can change the bytes.
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final OutboxRepository outbox;

    public InventoryEventWriter(OutboxRepository outbox) {
        this.outbox = outbox;
    }

    public UUID reserved(EventMeta cause, List<Item> items) {
        List<Map<String, Object>> lines = items.stream()
                .map(i -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("sku", i.sku());
                    m.put("quantity", i.quantity());
                    return m;
                })
                .toList();
        return write(cause, "InventoryReserved", Map.of("items", lines));
    }

    public UUID rejected(EventMeta cause, RejectReason reason, String sku) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("reason", reason.name());
        data.put("sku", sku);
        return write(cause, "InventoryRejected", data);
    }

    public UUID released(EventMeta cause) {
        return write(cause, "InventoryReleased", Map.of());
    }

    private UUID write(EventMeta cause, String type, Map<String, Object> data) {
        UUID eventId = UUID.randomUUID();
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("eventId", eventId.toString());
        envelope.put("type", type);
        envelope.put("version", 1);
        envelope.put("occurredAt", outbox.transactionTimeUtc());
        envelope.put("orderId", cause.orderId().toString());
        envelope.put("correlationId", cause.correlationId().toString());
        envelope.put("causationId", cause.eventId().toString());
        envelope.put("producer", PRODUCER);
        envelope.put("data", data);
        outbox.insert(eventId, cause.orderId().toString(), type, JSON.writeValueAsString(envelope));
        return eventId;
    }
}
