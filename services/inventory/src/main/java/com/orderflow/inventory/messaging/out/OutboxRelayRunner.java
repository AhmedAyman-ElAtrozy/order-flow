package com.orderflow.inventory.messaging.out;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Runs one {@link OutboxRelay} on its own thread while the application runs (if enabled). Graceful
 * shutdown: stop() ends the loop, which closes the dedicated connection and so releases the lock;
 * the Kafka producer is closed afterwards by its own bean.
 */
@Component
@EnableConfigurationProperties(RelayProperties.class)
public class OutboxRelayRunner implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayRunner.class);

    private final RelayProperties props;
    private final OutboxRelay relay;
    private volatile Thread thread;

    public OutboxRelayRunner(RelayProperties props, DataSourceProperties ds, OutboxPublisher publisher,
            Optional<AfterSendHook> afterSend, RelayMetrics metrics) {
        this.props = props;
        this.relay = new OutboxRelay("main", dedicatedConnections(ds), publisher, props, afterSend, metrics);
    }

    /**
     * A NEW physical connection per leadership attempt, outside the Hikari pool: the pool must
     * never hand the lock-holding session to someone else, or recycle it under the relay.
     */
    public static OutboxRelay.ConnectionSource dedicatedConnections(DataSourceProperties ds) {
        String url = ds.determineUrl();
        String user = ds.determineUsername();
        String password = ds.determinePassword();
        return () -> {
            Connection c = DriverManager.getConnection(url, user, password);
            c.setAutoCommit(true);
            return c;
        };
    }

    public OutboxRelay relay() {
        return relay;
    }

    @Override
    public void start() {
        if (!props.enabled()) {
            log.info("outbox relay disabled (inventory.relay.enabled=false)");
            return;
        }
        Thread t = new Thread(relay, "outbox-relay");
        t.setDaemon(false);
        thread = t;
        t.start();
        log.info("outbox relay started lockKey={} pollIntervalMs={} batchSize={}", props.lockKey(), props.pollIntervalMs(), props.batchSize());
    }

    @Override
    public void stop() {
        Thread t = thread;
        relay.stop();
        if (t != null) {
            t.interrupt();
            try {
                t.join(10_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        thread = null;
        log.info("outbox relay stopped");
    }

    @Override
    public boolean isRunning() {
        Thread t = thread;
        return t != null && t.isAlive();
    }

    /** Stop the relay before the Kafka producer and the DataSource are closed. */
    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 1000;
    }
}
