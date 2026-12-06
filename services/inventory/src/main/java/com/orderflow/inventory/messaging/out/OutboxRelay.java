package com.orderflow.inventory.messaging.out;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * The inventory outbox relay (rule 7), a Java mirror of the Orchestrator's Go relay (ADR-020,
 * ADR-031).
 *
 * <ol>
 *   <li><b>One leader:</b> {@code pg_try_advisory_lock(lockKey)} on a DEDICATED JDBC connection
 *       (not from the pool) that stays open while leading. The lock belongs to that session, and
 *       every outbox read and update runs on the same connection. If the session dies, the lock is
 *       released AND the next statement fails, so the relay steps down instead of publishing as a
 *       "ghost leader". Followers retry the lock every 4 poll intervals.
 *   <li><b>Order:</b> unpublished rows {@code ORDER BY seq}, one at a time.
 *   <li><b>Synchronous send, then mark:</b> {@code published_at} is set only after the broker
 *       acknowledged (acks=all). A crash between the two re-sends that row: at-least-once, and
 *       consumers deduplicate by eventId.
 *   <li><b>Never skip:</b> a row that fails is retried, with exponential back-off capped at
 *       {@code maxBackoffMs}, while it stays first in line. After {@code poisonThreshold}
 *       consecutive failures it is logged at ERROR and counted as poison, but still not skipped:
 *       skipping would break per-order ordering. Once the cause is fixed it goes out, followed by
 *       everything queued behind it.
 * </ol>
 */
public class OutboxRelay implements Runnable {

    /** Opens a fresh, dedicated, auto-commit connection. */
    @FunctionalInterface
    public interface ConnectionSource {
        Connection open() throws SQLException;
    }

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private static final java.util.concurrent.Executor NET_TIMEOUT_EXECUTOR = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "relay-net-timeout");
        t.setDaemon(true);
        return t;
    });

    private final String name;
    private final ConnectionSource connections;
    private final OutboxPublisher publisher;
    private final RelayProperties cfg;
    private final Optional<AfterSendHook> afterSend;
    private final RelayMetrics metrics;

    private volatile boolean running = true;
    private volatile boolean leader = false;
    private volatile int backendPid = -1;
    private final AtomicLong published = new AtomicLong();

    // Consecutive-failure tracking for the row at the head of the queue.
    private long failingSeq = -1;
    private int consecutiveFailures = 0;

    public OutboxRelay(String name, ConnectionSource connections, OutboxPublisher publisher, RelayProperties cfg,
            Optional<AfterSendHook> afterSend, RelayMetrics metrics) {
        this.name = name;
        this.connections = connections;
        this.publisher = publisher;
        this.cfg = cfg;
        this.afterSend = afterSend;
        this.metrics = metrics;
    }

    public boolean isLeader() {
        return leader;
    }

    /** The Postgres backend pid of the leader session, or -1 (tests use it to kill the session). */
    public int backendPid() {
        return leader ? backendPid : -1;
    }

    public long published() {
        return published.get();
    }

    /** Ask the loop to stop; it releases the lock by closing its connection. */
    public void stop() {
        running = false;
    }

    @Override
    public void run() {
        while (running) {
            long wait;
            try {
                lead();
                wait = cfg.pollIntervalMs();
            } catch (NotLeaderException e) {
                wait = cfg.pollIntervalMs() * 4;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                if (!running) {
                    return;
                }
                log.warn("relay {} stepped down: {}", name, oneLine(e));
                wait = cfg.retryBackoffMs();
            }
            if (!running || !sleep(wait)) {
                return;
            }
        }
    }

    private void lead() throws Exception {
        try (Connection conn = connections.open()) {
            conn.setAutoCommit(true);
            // A half-open TCP connection must not hang the leader forever.
            conn.setNetworkTimeout(NET_TIMEOUT_EXECUTOR, 15_000);
            backendPid = querySingleInt(conn, "SELECT pg_backend_pid()");
            if (!tryLock(conn)) {
                throw new NotLeaderException();
            }
            leader = true;
            metrics.leader(true);
            log.info("relay {} is leader lockKey={} backendPid={}", name, cfg.lockKey(), backendPid);
            try {
                while (running) {
                    int n = publishBatch(conn);
                    if (n == 0 && !sleep(cfg.pollIntervalMs())) {
                        return;
                    }
                }
            } finally {
                leader = false;
                metrics.leader(false);
                // Closing the connection (try-with-resources) releases the session lock; this is
                // only a courtesy for a still-healthy session.
                try (PreparedStatement ps = conn.prepareStatement("SELECT pg_advisory_unlock(?)")) {
                    ps.setLong(1, cfg.lockKey());
                    ps.execute();
                } catch (SQLException ignored) {
                    // the session is gone: the lock went with it
                }
            }
        }
    }

    private boolean tryLock(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
            ps.setLong(1, cfg.lockKey());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    private record Row(long seq, UUID eventId, String topic, String key, String payload) {}

    /**
     * Publishes up to batchSize rows in seq order. Returns how many were published. A send failure
     * returns early (after a back-off) WITHOUT advancing: the same row is first again next time.
     * A database failure throws: the caller steps down.
     */
    private int publishBatch(Connection conn) throws Exception {
        List<Row> batch = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("""
                SELECT seq, event_id, topic, msg_key, payload::text
                  FROM outbox WHERE published_at IS NULL ORDER BY seq LIMIT ?""")) {
            ps.setInt(1, cfg.batchSize());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    batch.add(new Row(rs.getLong(1), rs.getObject(2, UUID.class), rs.getString(3), rs.getString(4), rs.getString(5)));
                }
            }
        }
        int done = 0;
        for (Row row : batch) {
            if (!running) {
                return done;
            }
            MDC.put("orderId", row.key());
            try {
                try {
                    publisher.publish(row.topic(), row.key().getBytes(StandardCharsets.UTF_8), row.payload().getBytes(StandardCharsets.UTF_8));
                } catch (InterruptedException e) {
                    throw e;
                } catch (Exception e) {
                    onSendFailure(row, e);
                    return done; // keep the lock; retry the same row (it is still first in seq order)
                }
                // Test-profile only: the window between the broker ack and the mark.
                afterSend.ifPresent(h -> h.afterSend(row.seq(), row.eventId()));
                try (PreparedStatement ps = conn.prepareStatement(
                        "UPDATE outbox SET published_at = now() WHERE seq = ? AND published_at IS NULL")) {
                    ps.setLong(1, row.seq());
                    ps.executeUpdate();
                }
                if (row.seq() == failingSeq) {
                    log.info("relay {} row recovered seq={} eventId={} after {} failed attempts", name, row.seq(), row.eventId(), consecutiveFailures);
                    failingSeq = -1;
                    consecutiveFailures = 0;
                }
                published.incrementAndGet();
                done++;
                log.debug("published seq={} eventId={} topic={}", row.seq(), row.eventId(), row.topic());
            } finally {
                MDC.remove("orderId");
            }
        }
        return done;
    }

    private void onSendFailure(Row row, Exception e) throws InterruptedException {
        metrics.publishError();
        if (row.seq() == failingSeq) {
            consecutiveFailures++;
        } else {
            failingSeq = row.seq();
            consecutiveFailures = 1;
        }
        if (consecutiveFailures == cfg.poisonThreshold()) {
            metrics.poisonRow();
        }
        if (consecutiveFailures >= cfg.poisonThreshold()) {
            log.error("relay {} POISON row: send failed {} times in a row, NOT skipped (ordering) seq={} eventId={} attempts={} error={}",
                    name, consecutiveFailures, row.seq(), row.eventId(), consecutiveFailures, oneLine(e));
        } else {
            log.warn("relay {} send failed, will retry the same row seq={} eventId={} attempt={} error={}",
                    name, row.seq(), row.eventId(), consecutiveFailures, oneLine(e));
        }
        long backoff = cfg.retryBackoffMs() << Math.min(consecutiveFailures - 1, 20);
        if (!sleep(Math.min(backoff, cfg.maxBackoffMs()))) {
            throw new InterruptedException("relay stopping");
        }
    }

    private static int querySingleInt(Connection conn, String sql) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql); ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getInt(1);
        }
    }

    /** Sleeps in small steps so stop() takes effect quickly. False if stopping or interrupted. */
    private boolean sleep(long ms) {
        long end = System.nanoTime() + ms * 1_000_000;
        try {
            while (running) {
                long left = (end - System.nanoTime()) / 1_000_000;
                if (left <= 0) {
                    return true;
                }
                Thread.sleep(Math.min(left, 100));
            }
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static String oneLine(Throwable e) {
        Throwable root = e;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        String m = root.getClass().getSimpleName() + ": " + root.getMessage();
        m = m.replaceAll("[\\r\\n\\t]+", " ");
        return m.length() > 300 ? m.substring(0, 300) : m;
    }

    static final class NotLeaderException extends Exception {
        NotLeaderException() {
            super("another relay holds the lock", null, false, false);
        }
    }
}
