// Package expiry cancels PENDING orders that got no inventory answer in time
// (rule 14, Task 16): PENDING for longer than ORDER_EXPIRY_AFTER becomes
// CANCELLED with reason EXPIRED, with an OrderCancelled event in the outbox,
// in the same transaction. PAYMENT_PENDING and PAYMENT_UNKNOWN never expire;
// STOCK_RESERVED does not expire either (user decision, ADR-033).
package expiry

import (
	"context"
	"log/slog"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

// Store is what the worker needs.
type Store interface {
	ExpireNext(ctx context.Context, after time.Duration, decide store.Decide) (orderID string, expired bool, err error)
}

// Config of the worker.
type Config struct {
	After    time.Duration // ORDER_EXPIRY_AFTER, default 15m
	Interval time.Duration // ORDER_EXPIRY_INTERVAL, default 30s
	Batch    int           // max orders expired per tick, default 100
}

// Worker runs on a timer. Several instances are safe: each order is taken by
// exactly one of them (FOR UPDATE SKIP LOCKED, store.ExpireNext), and the
// guarded compare-and-set means a cancel or inventory result that got there
// first simply wins.
type Worker struct {
	st  Store
	cfg Config
	log *slog.Logger
}

func New(st Store, cfg Config, log *slog.Logger) *Worker {
	if cfg.After <= 0 {
		cfg.After = 15 * time.Minute
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 30 * time.Second
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 100
	}
	return &Worker{st: st, cfg: cfg, log: log.With("component", "expiry-worker")}
}

// decide is the pure transition for the timer: PENDING -> CANCELLED(EXPIRED).
// For any other state it is Applied=false (a no-op), though the SQL only ever
// selects PENDING orders.
func decide(o order.Order) (order.Outcome, error) {
	return order.Transition(o, order.ExpiryElapsed{})
}

// Run ticks until ctx is done.
func (w *Worker) Run(ctx context.Context) error {
	w.log.InfoContext(ctx, "expiry worker started", "after", w.cfg.After.String(), "interval", w.cfg.Interval.String())
	t := time.NewTicker(w.cfg.Interval)
	defer t.Stop()
	for {
		if _, err := w.Tick(ctx); err != nil && ctx.Err() == nil {
			w.log.WarnContext(ctx, "expiry tick failed, will retry next tick", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Tick expires up to Batch overdue orders, one transaction each, and returns
// how many it expired.
func (w *Worker) Tick(ctx context.Context) (int, error) {
	n := 0
	// Bounded by attempts, not by expirations: an order that is selected but
	// not applied can never make the loop spin.
	for attempt := 0; attempt < w.cfg.Batch; attempt++ {
		id, expired, err := w.st.ExpireNext(ctx, w.cfg.After, decide)
		if err != nil {
			return n, err
		}
		if id == "" {
			return n, nil // nothing overdue (or everything overdue is locked by someone else)
		}
		if expired {
			n++
			w.log.InfoContext(ctx, "order expired", "orderId", id, "reason", order.ReasonExpired)
			metrics.ExpiryCancellations.Inc()
		}
	}
	return n, nil
}
