package com.orderflow.inventory.messaging.out;

import java.util.UUID;

/**
 * Called after the broker acknowledged a row and BEFORE {@code published_at} is set. Only the
 * test-profile {@link FailBetweenSendAndMarkHook} implements it; production has no bean.
 */
public interface AfterSendHook {
    void afterSend(long seq, UUID eventId);
}
