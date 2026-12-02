package com.orderflow.inventory.messaging.in;

import com.orderflow.inventory.domain.Item;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Structural validation of incoming records, in Java, mirroring contracts/schemas (ADR-030).
 *
 * <ol>
 *   <li>The value must be one JSON object (else NOT_JSON).
 *   <li>The envelope (all nine fields, formats) must be valid even for a type we do not know
 *       (else ENVELOPE_INVALID): an invalid envelope is poison, an unknown type is not.
 *   <li>The record key must equal the envelope orderId (else KEY_MISMATCH, rule 8).
 *   <li>For a known (type, version), {@code data} must match that event's schema (else DATA_INVALID).
 * </ol>
 *
 * <p>Tolerant reader (contracts/events.md): fields we do not know are ignored, so a producer
 * adding an optional field never sends our records to the DLQ.
 */
@Component
public class EnvelopeParser {

    public static final String ORDER_CREATED = "OrderCreated";
    public static final String ORDER_CANCELLED = "OrderCancelled";
    public static final String ORDER_CONFIRMED = "OrderConfirmed";
    static final String ORDERS_PRODUCER = "order-orchestrator";

    private static final Pattern UUID_RE =
            Pattern.compile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
    private static final Pattern TYPE_RE = Pattern.compile("^[A-Z][A-Za-z0-9]{2,63}$");
    private static final Pattern UTC_RE = Pattern.compile("^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?Z$");
    private static final Pattern SKU_RE = Pattern.compile("^[A-Z0-9][A-Z0-9-]{1,63}$");
    private static final Pattern CURRENCY_RE = Pattern.compile("^[A-Z]{3}$");
    private static final Set<String> PRODUCERS = Set.of("order-orchestrator", "inventory");
    private static final Set<String> CANCEL_REASONS = Set.of("CUSTOMER", "EXPIRED", "PAYMENT_FAILED", "OPS");
    private static final long MAX_MINOR = 9_007_199_254_740_991L;

    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    /** Parses and validates the envelope; known types get their data checked too. */
    public IncomingEnvelope parse(byte[] key, byte[] value) {
        JsonNode root;
        try {
            root = value == null ? null : JSON.readTree(value);
        } catch (JacksonException e) {
            throw new PoisonMessageException("NOT_JSON", "value is not valid JSON");
        }
        if (root == null || !root.isObject()) {
            throw new PoisonMessageException("NOT_JSON", "value is not a JSON object");
        }

        UUID eventId = uuid(root, "eventId");
        String type = string(root, "type");
        if (!TYPE_RE.matcher(type).matches()) {
            throw envelope("type is not a PascalCase event name");
        }
        JsonNode v = root.get("version");
        if (v == null || !v.isIntegralNumber() || !v.canConvertToInt() || v.intValue() < 1) {
            throw envelope("version must be an integer >= 1");
        }
        String occurredAt = string(root, "occurredAt");
        if (!UTC_RE.matcher(occurredAt).matches()) {
            throw envelope("occurredAt must be an ISO-8601 UTC timestamp ending in Z");
        }
        try {
            Instant.parse(occurredAt);
        } catch (DateTimeParseException e) {
            throw envelope("occurredAt is not a valid date-time");
        }
        UUID orderId = uuid(root, "orderId");
        UUID correlationId = uuid(root, "correlationId");
        UUID causationId = uuid(root, "causationId");
        String producer = string(root, "producer");
        if (!PRODUCERS.contains(producer)) {
            throw envelope("producer must be order-orchestrator or inventory");
        }
        JsonNode data = root.get("data");
        if (data == null || !data.isObject()) {
            throw envelope("data must be an object");
        }

        String keyText = key == null ? null : new String(key, StandardCharsets.UTF_8);
        if (!orderId.toString().equalsIgnoreCase(keyText == null ? "" : keyText)) {
            throw new PoisonMessageException("KEY_MISMATCH", "record key does not equal the envelope orderId");
        }

        IncomingEnvelope env = new IncomingEnvelope(eventId, type, v.intValue(), orderId, correlationId, causationId, producer, data);
        if (isKnown(env)) {
            if (!ORDERS_PRODUCER.equals(producer)) {
                throw new PoisonMessageException("DATA_INVALID", type + " must come from order-orchestrator");
            }
            validateData(env);
        }
        return env;
    }

    /** The (type, version) pairs this consumer understands. Anything else is skipped, not dead-lettered. */
    public static boolean isKnown(IncomingEnvelope env) {
        return env.version() == 1
                && (ORDER_CREATED.equals(env.type()) || ORDER_CANCELLED.equals(env.type()) || ORDER_CONFIRMED.equals(env.type()));
    }

    /** OrderCreated v1 lines. Call only after {@link #parse} accepted the record. */
    public List<Item> items(IncomingEnvelope env) {
        List<Item> items = new ArrayList<>();
        for (JsonNode line : env.data().get("items")) {
            items.add(new Item(line.get("sku").asString(), line.get("quantity").intValue()));
        }
        return items;
    }

    /**
     * Best effort, for log lines about a record that may be broken: never throws.
     * Returns {orderId, correlationId}, either possibly "-".
     */
    public static String[] peekIds(byte[] value) {
        try {
            JsonNode root = JSON.readTree(value);
            return new String[] {text(root.get("orderId")), text(root.get("correlationId"))};
        } catch (RuntimeException e) {
            return new String[] {"-", "-"};
        }
    }

    private static String text(JsonNode n) {
        return n != null && n.isString() ? n.asString() : "-";
    }

    private void validateData(IncomingEnvelope env) {
        JsonNode d = env.data();
        switch (env.type()) {
            case ORDER_CREATED -> {
                dataUuid(d, "customerId");
                JsonNode items = d.get("items");
                if (items == null || !items.isArray() || items.size() < 1 || items.size() > 50) {
                    throw data("items must be an array of 1 to 50 lines");
                }
                for (JsonNode line : items) {
                    if (line == null || !line.isObject()) {
                        throw data("each item must be an object");
                    }
                    JsonNode sku = line.get("sku");
                    if (sku == null || !sku.isString() || !SKU_RE.matcher(sku.asString()).matches()) {
                        throw data("item sku must match ^[A-Z0-9][A-Z0-9-]{1,63}$");
                    }
                    JsonNode q = line.get("quantity");
                    if (q == null || !q.isIntegralNumber() || !q.canConvertToInt() || q.intValue() < 1 || q.intValue() > 1000) {
                        throw data("item quantity must be an integer 1 to 1000");
                    }
                }
                JsonNode total = d.get("totalMinor");
                if (total == null || !total.isIntegralNumber() || !total.canConvertToLong() || total.longValue() < 1 || total.longValue() > MAX_MINOR) {
                    throw data("totalMinor must be an integer 1 to 2^53-1");
                }
                JsonNode currency = d.get("currency");
                if (currency == null || !currency.isString() || !CURRENCY_RE.matcher(currency.asString()).matches()) {
                    throw data("currency must be an ISO-4217 code");
                }
            }
            case ORDER_CANCELLED -> {
                JsonNode reason = d.get("reason");
                if (reason == null || !reason.isString() || !CANCEL_REASONS.contains(reason.asString())) {
                    throw data("reason must be CUSTOMER, EXPIRED, PAYMENT_FAILED or OPS");
                }
            }
            case ORDER_CONFIRMED -> {
                // data is {}: nothing required. Extra fields are tolerated (tolerant reader).
            }
            default -> throw new IllegalStateException("not a known type: " + env.type());
        }
    }

    private static UUID uuid(JsonNode root, String field) {
        String s = string(root, field);
        if (!UUID_RE.matcher(s).matches()) {
            throw envelope(field + " must be a UUID");
        }
        return UUID.fromString(s);
    }

    private static void dataUuid(JsonNode d, String field) {
        JsonNode n = d.get(field);
        if (n == null || !n.isString() || !UUID_RE.matcher(n.asString()).matches()) {
            throw data(field + " must be a UUID");
        }
    }

    private static String string(JsonNode root, String field) {
        JsonNode n = root.get(field);
        if (n == null || !n.isString()) {
            throw envelope(field + " is required and must be a string");
        }
        return n.asString();
    }

    private static PoisonMessageException envelope(String msg) {
        return new PoisonMessageException("ENVELOPE_INVALID", msg);
    }

    private static PoisonMessageException data(String msg) {
        return new PoisonMessageException("DATA_INVALID", msg);
    }
}
