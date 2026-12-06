// Package retention prunes the Orchestrator's outbox and inbox tables (Task 28, ADR-048) on a
// timer, in small batches, so no delete holds locks for long. The rule lives in the store's
// SQL: only PUBLISHED, non-quarantined outbox rows are ever deleted, and inbox rows are kept for
// at least twice the Kafka topic retention (enforced by config).
package retention

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Store is what the worker needs.
type Store interface {
	PruneOutbox(ctx context.Context, olderThan time.Duration, limit int) (int64, error)
	PruneProcessedEvents(ctx context.Context, olderThan time.Duration, limit int) (int64, error)
	PruneCallbackInbox(ctx context.Context, olderThan time.Duration, limit int) (int64, error)
}

// Config of the worker.
type Config struct {
	Interval       time.Duration // RETENTION_INTERVAL, default 1h
	Batch          int           // RETENTION_BATCH, rows per statement, default 500
	MaxBatches     int           // per table per run, default 100 (the next run continues)
	OutboxAfter    time.Duration // OUTBOX_RETENTION, default 168h (7 days)
	InboxAfter     time.Duration // INBOX_RETENTION, default 336h (14 days)
	TopicRetention time.Duration // TOPIC_RETENTION, default 168h: must match create-topics.ps1
}

// Validate enforces the one rule's safety margin: inbox rows outlive topic records by 2x.
func (c Config) Validate() error {
	if c.InboxAfter < 2*c.TopicRetention {
		return fmt.Errorf("INBOX_RETENTION (%v) must be at least twice TOPIC_RETENTION (%v): a record still on a topic must find its inbox row", c.InboxAfter, c.TopicRetention)
	}
	if c.OutboxAfter <= 0 || c.Batch <= 0 {
		return errors.New("OUTBOX_RETENTION and RETENTION_BATCH must be positive")
	}
	return nil
}

// Result counts the rows deleted by one run.
type Result struct{ Outbox, ProcessedEvents, CallbackInbox int64 }

// Worker runs on a timer; several instances are harmless (deletes of the same rows just find
// nothing).
type Worker struct {
	st  Store
	cfg Config
	log *slog.Logger
}

func New(st Store, cfg Config, log *slog.Logger) *Worker {
	if cfg.MaxBatches <= 0 {
		cfg.MaxBatches = 100
	}
	return &Worker{st: st, cfg: cfg, log: log.With("component", "retention")}
}

// Run prunes once at start, then every Interval, until ctx is done.
func (w *Worker) Run(ctx context.Context) error {
	w.log.InfoContext(ctx, "retention worker started", "interval", w.cfg.Interval.String(), "outboxAfter", w.cfg.OutboxAfter.String(),
		"inboxAfter", w.cfg.InboxAfter.String(), "topicRetention", w.cfg.TopicRetention.String(), "batch", w.cfg.Batch)
	t := time.NewTicker(w.cfg.Interval)
	defer t.Stop()
	for {
		if r, err := w.RunOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			w.log.WarnContext(ctx, "retention run failed; next run continues", "err", err)
		} else if r.Outbox+r.ProcessedEvents+r.CallbackInbox > 0 {
			w.log.InfoContext(ctx, "retention pruned", "outbox", r.Outbox, "processedEvents", r.ProcessedEvents, "callbackInbox", r.CallbackInbox)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// RunOnce prunes each table in batches until a batch comes back short (or MaxBatches).
func (w *Worker) RunOnce(ctx context.Context) (Result, error) {
	var r Result
	var err error
	if r.Outbox, err = w.drain(ctx, func(c context.Context) (int64, error) { return w.st.PruneOutbox(c, w.cfg.OutboxAfter, w.cfg.Batch) }); err != nil {
		return r, err
	}
	if r.ProcessedEvents, err = w.drain(ctx, func(c context.Context) (int64, error) {
		return w.st.PruneProcessedEvents(c, w.cfg.InboxAfter, w.cfg.Batch)
	}); err != nil {
		return r, err
	}
	r.CallbackInbox, err = w.drain(ctx, func(c context.Context) (int64, error) {
		return w.st.PruneCallbackInbox(c, w.cfg.InboxAfter, w.cfg.Batch)
	})
	return r, err
}

func (w *Worker) drain(ctx context.Context, batch func(context.Context) (int64, error)) (int64, error) {
	var total int64
	for i := 0; i < w.cfg.MaxBatches; i++ {
		n, err := batch(ctx)
		total += n
		if err != nil || n < int64(w.cfg.Batch) {
			return total, err
		}
	}
	return total, nil
}
