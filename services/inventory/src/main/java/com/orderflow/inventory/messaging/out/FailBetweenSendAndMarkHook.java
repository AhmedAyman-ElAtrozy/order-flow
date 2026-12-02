package com.orderflow.inventory.messaging.out;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * TEST PROFILE ONLY (Task 14, used by Task 18): a crash in the window between "the broker
 * acknowledged the row" and "published_at was set". Requires the {@code test} profile AND
 * {@code inventory.test.fail-between-send-and-mark=true}; absent in the default profile.
 *
 * <ul>
 *   <li>mode {@code throw} (default): fail the first N (default 1) times each row reaches the
 *       window. The relay steps down and comes back; the row is sent AGAIN (a duplicate on the
 *       topic, which consumers deduplicate by eventId) and then marked.
 *   <li>mode {@code halt}: {@code Runtime.halt}, like kill -9 at that instant.
 * </ul>
 */
@Component
@Profile("test")
@ConditionalOnProperty(name = "inventory.test.fail-between-send-and-mark", havingValue = "true")
public class FailBetweenSendAndMarkHook implements AfterSendHook {

    private static final Logger log = LoggerFactory.getLogger(FailBetweenSendAndMarkHook.class);

    private final String mode;
    private final int times;
    private final Map<UUID, AtomicInteger> hits = new ConcurrentHashMap<>();

    private final long startSeq;

    public FailBetweenSendAndMarkHook(
            @Value("${inventory.test.fail-between-send-and-mark-mode:throw}") String mode,
            @Value("${inventory.test.fail-between-send-and-mark-times:1}") int times,
            JdbcClient jdbc) {
        this.mode = mode;
        this.times = times;
        // Only rows written AFTER the hook exists are targeted: a backlog left from earlier runs is
        // published normally, so the crash lands on the work the test (or scenario) creates.
        this.startSeq = jdbc.sql("SELECT COALESCE(max(seq), 0) FROM outbox").query(Long.class).single();
    }

    @Override
    public void afterSend(long seq, UUID eventId) {
        if (seq <= startSeq) {
            return;
        }
        int n = hits.computeIfAbsent(eventId, k -> new AtomicInteger()).incrementAndGet();
        if (n > times) {
            return;
        }
        if ("halt".equals(mode)) {
            log.error("TEST HOOK: halting the JVM between send and mark seq={} eventId={}", seq, eventId);
            Runtime.getRuntime().halt(98);
        }
        log.warn("TEST HOOK: failing between send and mark seq={} eventId={} hit={}/{}", seq, eventId, n, times);
        throw new IllegalStateException("simulated crash between send and mark (test hook)");
    }

    public int hits(UUID eventId) {
        AtomicInteger n = hits.get(eventId);
        return n == null ? 0 : n.get();
    }
}
