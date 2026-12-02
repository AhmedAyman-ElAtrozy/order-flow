package com.orderflow.inventory.messaging.in;

import java.util.UUID;

/**
 * Called after a handler's transaction committed and BEFORE the record is acknowledged. The only
 * implementation is the test-profile {@link FailAfterCommitHook}; in production no bean exists and
 * the listener goes straight to the acknowledgement.
 */
public interface AfterCommitHook {
    void afterCommit(UUID eventId);
}
