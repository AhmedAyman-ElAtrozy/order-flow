package com.orderflow.inventory.persistence;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Runs the retention deletes (Task 28, ADR-048) once at startup and then every
 * {@code interval-ms}, on its own daemon thread, in batches of {@code batch} rows until a batch
 * comes back short (at most 100 batches per table per run; the next run continues). Several
 * instances are harmless: deleting the same rows twice finds nothing.
 */
@Component
@org.springframework.boot.context.properties.EnableConfigurationProperties(RetentionProperties.class)
public class RetentionJob implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(RetentionJob.class);
    private static final int MAX_BATCHES = 100;

    public record Result(int outbox, int processedEvents) {}

    private final RetentionRepository repo;
    private final RetentionProperties props;
    private ScheduledExecutorService executor;

    public RetentionJob(RetentionRepository repo, RetentionProperties props) {
        this.repo = repo;
        this.props = props;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        if (!props.enabled()) {
            log.warn("retention job disabled (INVENTORY_RETENTION_ENABLED=false)");
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "retention");
            t.setDaemon(true);
            return t;
        });
        log.info("retention job started intervalMs={} outboxRetentionHours={} inboxRetentionHours={} topicRetentionHours={} batch={}",
                props.intervalMs(), props.outboxRetentionHours(), props.inboxRetentionHours(), props.topicRetentionHours(), props.batch());
        executor.scheduleWithFixedDelay(this::runQuietly, 0, props.intervalMs(), TimeUnit.MILLISECONDS);
    }

    private void runQuietly() {
        try {
            Result r = runOnce();
            if (r.outbox() + r.processedEvents() > 0) {
                log.info("retention pruned outbox={} processedEvents={}", r.outbox(), r.processedEvents());
            }
        } catch (RuntimeException e) {
            log.warn("retention run failed; the next run continues error={}", e.toString());
        }
    }

    /** One run with the configured horizons. */
    public Result runOnce() {
        return runOnce(Duration.ofHours(props.outboxRetentionHours()), Duration.ofHours(props.inboxRetentionHours()), props.batch());
    }

    /** One run with explicit horizons (tests). */
    public Result runOnce(Duration outboxAfter, Duration inboxAfter, int batch) {
        int outbox = drain(() -> repo.pruneOutbox(outboxAfter, batch), batch);
        int inbox = drain(() -> repo.pruneProcessedEvents(inboxAfter, batch), batch);
        return new Result(outbox, inbox);
    }

    private static int drain(IntSupplier batch, int size) {
        int total = 0;
        for (int i = 0; i < MAX_BATCHES; i++) {
            int n = batch.getAsInt();
            total += n;
            if (n < size) {
                break;
            }
        }
        return total;
    }

    @Override
    public void destroy() {
        if (executor != null) {
            executor.shutdownNow();
        }
    }
}
