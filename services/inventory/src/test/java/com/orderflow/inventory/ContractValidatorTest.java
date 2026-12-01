package com.orderflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Negative control: proves the validator used by HandlersTest really rejects a bad envelope. */
class ContractValidatorTest {

    private static final String VALID = """
            {"eventId":"0b8f2c4e-6a1d-4f3b-9c5e-7d9f1a3b5c71","type":"InventoryReleased","version":1,
             "occurredAt":"2026-12-01T10:00:00.000Z","orderId":"7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14",
             "correlationId":"c0a8f1e2-4b3d-4c5e-8f6a-7b9c0d1e2f30","causationId":"1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
             "producer":"inventory","data":{}}""";

    @Test
    void acceptsAValidInventoryEnvelope() throws Exception {
        assertThat(ContractValidator.validate(List.of(VALID))).contains("PASS");
    }

    @Test
    void rejectsTheWrongProducer() {
        String bad = VALID.replace("\"producer\":\"inventory\"", "\"producer\":\"order-orchestrator\"");
        assertThatThrownBy(() -> ContractValidator.validate(List.of(bad))).hasMessageContaining("do not match contracts");
    }

    @Test
    void rejectsAnExtraTopLevelField() {
        String bad = VALID.replace("\"data\":{}", "\"data\":{},\"orderID\":\"x\"");
        assertThatThrownBy(() -> ContractValidator.validate(List.of(bad))).hasMessageContaining("do not match contracts");
    }
}
