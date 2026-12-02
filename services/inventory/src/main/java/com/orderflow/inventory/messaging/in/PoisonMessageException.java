package com.orderflow.inventory.messaging.in;

/**
 * A record that retrying can never fix (contracts/topics.md, "Dead-letter topics"). The listener
 * sends it to the DLQ unchanged, then acknowledges it.
 *
 * <p>{@code reason} becomes the {@code x-dlq-reason} header: NOT_JSON, ENVELOPE_INVALID,
 * DATA_INVALID, KEY_MISMATCH or HANDLER_FAILED.
 */
public class PoisonMessageException extends RuntimeException {

    private final String reason;

    public PoisonMessageException(String reason, String message) {
        super(message);
        this.reason = reason;
    }

    public PoisonMessageException(String reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    public String reason() {
        return reason;
    }
}
