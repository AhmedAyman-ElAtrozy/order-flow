package com.orderflow.inventory.messaging.in;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

/**
 * TEST PROFILE ONLY (Task 13, used by Task 18): simulates a crash in the window between "the
 * handler's transaction committed" and "the offset was committed". Both conditions are required:
 * the {@code test} profile AND {@code inventory.test.fail-after-commit=true}. In the default
 * profile the bean does not exist even if the property is set (a test proves it).
 *
 * <ul>
 *   <li>{@code inventory.test.fail-after-commit-mode=throw} (default): throw on the first
 *       {@code inventory.test.fail-after-commit-times} (default 1) deliveries of each eventId. The
 *       record is not acknowledged and is redelivered; the inbox makes the redelivery a no-op.
 *   <li>{@code ...-mode=halt}: {@code Runtime.halt} the JVM, like a kill -9 at that instant.
 *       Restart WITHOUT the hook; the record is redelivered from the uncommitted offset.
 * </ul>
 */
@Component
@Profile("test")
@ConditionalOnProperty(name = "inventory.test.fail-after-commit", havingValue = "true")
public class FailAfterCommitHook implements AfterCommitHook {

    private static final Logger log = LoggerFactory.getLogger(FailAfterCommitHook.class);

    private final String mode;
    private final int times;
    private final Map<UUID, AtomicInteger> failures = new ConcurrentHashMap<>();

    public FailAfterCommitHook(
            @Value("${inventory.test.fail-after-commit-mode:throw}") String mode,
            @Value("${inventory.test.fail-after-commit-times:1}") int times) {
        this.mode = mode;
        this.times = times;
    }

    @Override
    public void afterCommit(UUID eventId) {
        int n = failures.computeIfAbsent(eventId, k -> new AtomicInteger()).incrementAndGet();
        if (n > times) {
            return;
        }
        if ("halt".equals(mode)) {
            log.error("TEST HOOK: halting the JVM after commit, before ack eventId={}", eventId);
            Runtime.getRuntime().halt(99);
        }
        log.warn("TEST HOOK: failing after commit, before ack eventId={} failure={}/{}", eventId, n, times);
        throw new SimulatedCrashException("simulated crash after commit, before ack (test hook)");
    }

    public int failuresFor(UUID eventId) {
        AtomicInteger n = failures.get(eventId);
        return n == null ? 0 : n.get();
    }

    /** Distinct type, so it is clearly a test failure in the logs. Treated as transient. */
    public static class SimulatedCrashException extends RuntimeException {
        public SimulatedCrashException(String message) {
            super(message);
        }
    }
}
