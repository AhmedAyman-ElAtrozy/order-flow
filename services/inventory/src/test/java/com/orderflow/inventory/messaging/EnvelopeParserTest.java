package com.orderflow.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.orderflow.inventory.domain.Item;
import com.orderflow.inventory.messaging.Envelopes.Line;
import com.orderflow.inventory.messaging.in.EnvelopeParser;
import com.orderflow.inventory.messaging.in.IncomingEnvelope;
import com.orderflow.inventory.messaging.in.PoisonMessageException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Unit tests: the Java structural validation mirrors contracts/schemas (ADR-030). */
class EnvelopeParserTest {

    private final EnvelopeParser parser = new EnvelopeParser();
    private final UUID orderId = UUID.randomUUID();

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private IncomingEnvelope parse(String value) {
        return parser.parse(b(orderId.toString()), b(value));
    }

    private String created() {
        return Envelopes.orderCreated(UUID.randomUUID(), orderId, UUID.randomUUID(), List.of(new Line("SKU-A1", 2), new Line("SKU-B2", 1)));
    }

    private String mutate(Consumer<Map<String, Object>> change) {
        Map<String, Object> e = Envelopes.base("OrderCreated", UUID.randomUUID(), orderId, UUID.randomUUID());
        e.put("data", new java.util.LinkedHashMap<>(Map.of(
                "customerId", UUID.randomUUID().toString(),
                "items", List.of(Map.of("sku", "SKU-A1", "quantity", 1)),
                "totalMinor", 100,
                "currency", "EGP")));
        change.accept(e);
        return Envelopes.of(e);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> data(Map<String, Object> e) {
        return (Map<String, Object>) e.get("data");
    }

    @Test
    void acceptsAValidOrderCreatedAndReadsItsItems() {
        IncomingEnvelope env = parse(created());
        assertThat(env.type()).isEqualTo("OrderCreated");
        assertThat(env.orderId()).isEqualTo(orderId);
        assertThat(parser.items(env)).containsExactly(new Item("SKU-A1", 2), new Item("SKU-B2", 1));
    }

    @Test
    void toleratesUnknownExtraFields() {
        assertThat(parse(mutate(e -> {
            e.put("traceparent", "x");
            data(e).put("note", "new optional field");
        })).type()).isEqualTo("OrderCreated");
    }

    @Test
    void acceptsAnUnknownTypeWithAValidEnvelope() {
        Map<String, Object> e = Envelopes.base("OrderShipped", UUID.randomUUID(), orderId, UUID.randomUUID());
        e.put("data", Map.of("whatever", 1));
        IncomingEnvelope env = parse(Envelopes.of(e));
        assertThat(EnvelopeParser.isKnown(env)).isFalse();
    }

    static List<Object[]> poison() {
        return List.of(
                new Object[] {"not json", "NOT_JSON"},
                new Object[] {"[1,2]", "NOT_JSON"},
                new Object[] {"{\"a\":1} {\"b\":2}", "NOT_JSON"},
                new Object[] {"{\"a\":1,\"a\":2}", "NOT_JSON"});
    }

    @ParameterizedTest
    @MethodSource("poison")
    void rejectsValuesThatAreNotOneJsonObject(String value, String reason) {
        assertThatThrownBy(() -> parse(value)).isInstanceOfSatisfying(PoisonMessageException.class, p -> assertThat(p.reason()).isEqualTo(reason));
    }

    @Test
    void rejectsInvalidUtf8AsNotJson() {
        byte[] bad = {'{', '"', 'a', '"', ':', '"', (byte) 0xC3, (byte) 0x28, '"', '}'};
        assertThatThrownBy(() -> parser.parse(b(orderId.toString()), bad))
                .isInstanceOfSatisfying(PoisonMessageException.class, p -> assertThat(p.reason()).isEqualTo("NOT_JSON"));
    }

    static List<Object[]> envelopeBreakers() {
        return List.of(
                new Object[] {"missing eventId", (Consumer<Map<String, Object>>) e -> e.remove("eventId")},
                new Object[] {"eventId not a uuid", (Consumer<Map<String, Object>>) e -> e.put("eventId", "abc")},
                new Object[] {"version string", (Consumer<Map<String, Object>>) e -> e.put("version", "1")},
                new Object[] {"version 0", (Consumer<Map<String, Object>>) e -> e.put("version", 0)},
                new Object[] {"version 1.5", (Consumer<Map<String, Object>>) e -> e.put("version", 1.5)},
                new Object[] {"occurredAt with offset", (Consumer<Map<String, Object>>) e -> e.put("occurredAt", "2026-12-02T10:15:30+02:00")},
                new Object[] {"bad producer", (Consumer<Map<String, Object>>) e -> e.put("producer", "payment-adapter")},
                new Object[] {"data not an object", (Consumer<Map<String, Object>>) e -> e.put("data", List.of())},
                new Object[] {"missing correlationId", (Consumer<Map<String, Object>>) e -> e.remove("correlationId")},
                new Object[] {"lowercase type", (Consumer<Map<String, Object>>) e -> e.put("type", "orderCreated")});
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("envelopeBreakers")
    void rejectsAnInvalidEnvelope(String name, Consumer<Map<String, Object>> breaker) {
        assertThatThrownBy(() -> parse(mutate(breaker)))
                .isInstanceOfSatisfying(PoisonMessageException.class, p -> assertThat(p.reason()).isEqualTo("ENVELOPE_INVALID"));
    }

    static List<Object[]> dataBreakers() {
        return List.of(
                new Object[] {"no items", (Consumer<Map<String, Object>>) e -> data(e).put("items", List.of())},
                new Object[] {"51 items", (Consumer<Map<String, Object>>) e -> data(e).put("items",
                        java.util.stream.IntStream.range(0, 51).mapToObj(i -> Map.of("sku", "SKU-" + i, "quantity", 1)).toList())},
                new Object[] {"quantity as string", (Consumer<Map<String, Object>>) e -> data(e).put("items", List.of(Map.of("sku", "SKU-A1", "quantity", "2")))},
                new Object[] {"quantity 0", (Consumer<Map<String, Object>>) e -> data(e).put("items", List.of(Map.of("sku", "SKU-A1", "quantity", 0)))},
                new Object[] {"lowercase sku", (Consumer<Map<String, Object>>) e -> data(e).put("items", List.of(Map.of("sku", "sku-a1", "quantity", 1)))},
                new Object[] {"missing customerId", (Consumer<Map<String, Object>>) e -> data(e).remove("customerId")},
                new Object[] {"bad currency", (Consumer<Map<String, Object>>) e -> data(e).put("currency", "egp")},
                new Object[] {"wrong producer for OrderCreated", (Consumer<Map<String, Object>>) e -> e.put("producer", "inventory")});
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("dataBreakers")
    void rejectsInvalidOrderCreatedData(String name, Consumer<Map<String, Object>> breaker) {
        assertThatThrownBy(() -> parse(mutate(breaker)))
                .isInstanceOfSatisfying(PoisonMessageException.class, p -> assertThat(p.reason()).isEqualTo("DATA_INVALID"));
    }

    @Test
    void rejectsAKeyThatIsNotTheOrderId() {
        assertThatThrownBy(() -> parser.parse(b(UUID.randomUUID().toString()), b(created())))
                .isInstanceOfSatisfying(PoisonMessageException.class, p -> assertThat(p.reason()).isEqualTo("KEY_MISMATCH"));
        assertThatThrownBy(() -> parser.parse(null, b(created())))
                .isInstanceOfSatisfying(PoisonMessageException.class, p -> assertThat(p.reason()).isEqualTo("KEY_MISMATCH"));
    }

    @Test
    void validatesOrderCancelledReason() {
        assertThat(parse(Envelopes.orderCancelled(UUID.randomUUID(), orderId, UUID.randomUUID(), "EXPIRED")).type()).isEqualTo("OrderCancelled");
        assertThatThrownBy(() -> parse(Envelopes.orderCancelled(UUID.randomUUID(), orderId, UUID.randomUUID(), "OUT_OF_STOCK")))
                .isInstanceOfSatisfying(PoisonMessageException.class, p -> assertThat(p.reason()).isEqualTo("DATA_INVALID"));
    }
}
