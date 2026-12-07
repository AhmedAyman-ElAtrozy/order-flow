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
 *   <li><b>Never skip, but quarantine a poison row (ADR-046):</b> a row that fails is retried,
 *       with exponential back-off capped at {@code maxBackoffMs}. A failure is COUNTED in the row
 *       ({@code failure_count}) only if its error is PERMANENT ({@link SendFailureClassifier}, Gate #3)
 *       and only while a broker answers a ping, so an outage or a retriable error counts nothing.
 *       At {@code poisonThreshold} counted failures the row is QUARANTINED ({@code quarantined_at}):
 *       logged at ERROR, counted, and the relay goes on with other orders' rows. Later rows of the
 *       same order are held back, so per-order ordering never breaks. A human releases the row
 *       ({@code scripts/outbox.ps1 release <seq>}) and it goes out first, then the held rows.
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
                SELECT o.seq, o.event_id, o.topic, o.msg_key, o.payload::text
                  FROM outbox o
                 WHERE o.published_at IS NULL
                   AND o.quarantined_at IS NULL
                   -- held back: an earlier row of the same order is quarantined (ADR-046)
                   AND NOT EXISTS (SELECT 1 FROM outbox q
                                    WHERE q.msg_key = o.msg_key AND q.seq < o.seq
                                      AND q.quarantined_at IS NOT NULL AND q.published_at IS NULL)
                 ORDER BY o.seq LIMIT ?""")) {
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
                    onSendFailure(conn, row, e);
                    return done; // keep the lock; re-read: the same row again, or the next ones if it was quarantined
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

    private void onSendFailure(Connection conn, Row row, Exception e) throws InterruptedException, SQLException {
        metrics.publishError();
        if (row.seq() == failingSeq) {
            consecutiveFailures++;
        } else {
            failingSeq = row.seq();
            consecutiveFailures = 1;
        }
        log.warn("relay {} send failed, will retry the same row seq={} eventId={} attempt={} error={}",
                name, row.seq(), row.eventId(), consecutiveFailures, oneLine(e));
        if (countFailure(conn, row, e)) {
            failingSeq = -1;
            consecutiveFailures = 0;
            return; // set aside: go on at once with the other orders' rows
        }
        long backoff = cfg.retryBackoffMs() << Math.min(consecutiveFailures - 1, 20);
        if (!sleep(Math.min(backoff, cfg.maxBackoffMs()))) {
            throw new InterruptedException("relay stopping");
        }
    }

    /**
     * Records one failed send in the row and reports whether it is now quarantined. Counted only if
     * a broker answers: during an outage no row is at fault. The count lives in the row, so it
     * survives a leader change.
     */
    private boolean countFailure(Connection conn, Row row, Exception e) throws SQLException {
        // Gate #3 (ADR-050): only a PERMANENT error (the record, its topic or our permission) is the
        // row's fault. Retriable, timeout, network and unknown errors are never counted, even with a
        // broker answering: the same row is retried forever, as during an outage.
        if (!SendFailureClassifier.isPermanent(e)) {
            log.warn("relay {} transient or unclassified send error: not counted toward quarantine seq={} eventId={} error={}",
                    name, row.seq(), row.eventId(), oneLine(e));
            return false;
        }
        try {
            publisher.ping();
        } catch (Exception pingFailed) {
            log.warn("relay {} broker unreachable: the failure is not counted toward quarantine seq={} eventId={} error={}",
                    name, row.seq(), row.eventId(), oneLine(pingFailed));
            return false;
        }
        try (PreparedStatement ps = conn.prepareStatement("""
                UPDATE outbox
                   SET failure_count = failure_count + 1,
                       quarantined_at = CASE WHEN failure_count + 1 >= ? THEN now() END
                 WHERE seq = ? AND published_at IS NULL AND quarantined_at IS NULL
                RETURNING failure_count, quarantined_at IS NOT NULL""")) {
            ps.setInt(1, cfg.poisonThreshold());
            ps.setLong(2, row.seq());
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next() || !rs.getBoolean(2)) {
                    return false;
                }
                metrics.quarantined();
                log.error("relay {} outbox row QUARANTINED: its send kept failing while the broker was reachable; later rows of this order are held back until it is released seq={} eventId={} failureCount={} error={}",
                        name, row.seq(), row.eventId(), rs.getInt(1), oneLine(e));
                return true;
            }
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
