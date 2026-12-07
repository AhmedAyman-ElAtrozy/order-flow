// Package payment holds the payment initiation worker (Task 20).
//
// For every STOCK_RESERVED order it:
//
//  1. commits, in ONE short transaction, a payment_attempts row (INITIATING, a new
//     attemptId) together with PaymentInitiated (order -> PAYMENT_PENDING), BEFORE
//     any HTTP call (rule 11);
//  2. calls the adapter (POST /payments) with no transaction open, 3 s deadline;
//  3. stores the answer in a new transaction with the guarded compare-and-set:
//     CONFIRMED -> order CONFIRMED (+OrderConfirmed); FAILED -> CANCELLED
//     PAYMENT_FAILED (+OrderCancelled); PENDING -> wait for the callback;
//     timeout / connection error / 5xx / 4xx -> UNKNOWN, order PAYMENT_UNKNOWN.
//     A timeout is NEVER FAILED.
//
// An attempt left INITIATING (crash between 1 and 3, or storing the answer
// failed) is resumed after PAYMENT_RESUME_AFTER with the SAME attemptId, which is
// safe because the adapter is idempotent by attemptId; after
// PAYMENT_RESUME_MAX_TRIES calls it becomes UNKNOWN and reconciliation takes over.
//
// Several workers (goroutines or instances) are safe: orders are taken with FOR
// UPDATE SKIP LOCKED, UNIQUE(order_id) allows one attempt per order, and a resume
// is claimed (next_check_at bumped) before its call.
package payment

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

// Store is what the worker needs from the database.
type Store interface {
	InitiateNext(ctx context.Context, scope string, t store.PaymentTiming) (store.PaymentAttempt, error)
	ClaimResume(ctx context.Context, scope string, maxTries int, backoff func(int) time.Duration, t store.PaymentTiming) (store.PaymentAttempt, bool, error)
	ApplyPaymentAnswer(ctx context.Context, attemptID string, ans store.PaymentAnswer, t store.PaymentTiming) (bool, error)
}

// Adapter is the payment adapter client.
type Adapter interface {
	Create(ctx context.Context, req paymentclient.CreateRequest, correlationID string) (paymentclient.Status, error)
}

// ErrSimulatedCrash: returned by a test's AfterInitiateCommit hook to make the
// worker stop right after the INITIATING commit, before the HTTP call, exactly
// like a process killed in that window.
var ErrSimulatedCrash = errors.New("simulated crash after the INITIATING commit")

// Config of the worker.
type Config struct {
	CallbackURL      string        // PAYMENT_CALLBACK_URL, sent to the adapter
	Interval         time.Duration // PAYMENT_INITIATOR_INTERVAL: idle wait when there is no work (500ms)
	Concurrency      int           // PAYMENT_INITIATOR_CONCURRENCY: goroutines per instance (4)
	ResumeMaxTries   int           // PAYMENT_RESUME_MAX_TRIES: calls before an INITIATING attempt becomes UNKNOWN (5)
	ResumeBackoff    time.Duration // first back-off between resumes (= ResumeAfter), doubling...
	ResumeBackoffCap time.Duration // ...up to this (5m)
	ErrorBackoffMax  time.Duration // back-off cap after database errors (30s)
	Timing           store.PaymentTiming
	// Scope limits the worker to one customer's orders. Tests only; "" in production.
	Scope string
	// Wake (optional) ends an idle wait early: the consumer signals it after it COMMITTED an
	// order's move to STOCK_RESERVED (Task 30, ADR-049). Only a hint: the order is still claimed
	// by InitiateNext, and the Interval poll stays the fallback (other instances, missed signals).
	Wake <-chan struct{}
	// AfterInitiateCommit runs right after the INITIATING commit and before the
	// call. nil in production; a test returns ErrSimulatedCrash; the testhooks
	// build can exit the process here (BuildTagHook).
	AfterInitiateCommit func(store.PaymentAttempt) error
}

// Worker initiates payments.
type Worker struct {
	st  Store
	ad  Adapter
	cfg Config
	log *slog.Logger
}

// New returns a worker with defaults filled in.
func New(st Store, ad Adapter, cfg Config, log *slog.Logger) *Worker {
	if cfg.Interval <= 0 {
		cfg.Interval = 500 * time.Millisecond
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.ResumeMaxTries <= 0 {
		cfg.ResumeMaxTries = 5
	}
	if cfg.Timing.ResumeAfter <= 0 {
		cfg.Timing.ResumeAfter = 20 * time.Second
	}
	if cfg.ResumeBackoff <= 0 {
		cfg.ResumeBackoff = cfg.Timing.ResumeAfter
	}
	if cfg.ResumeBackoffCap <= 0 {
		cfg.ResumeBackoffCap = 5 * time.Minute
	}
	if cfg.ErrorBackoffMax <= 0 {
		cfg.ErrorBackoffMax = 30 * time.Second
	}
	if cfg.Timing.PendingCheckAfter <= 0 {
		cfg.Timing.PendingCheckAfter = 2 * time.Minute
	}
	if cfg.Timing.UnknownCheckAfter <= 0 {
		cfg.Timing.UnknownCheckAfter = 5 * time.Second
	}
	return &Worker{st: st, ad: ad, cfg: cfg, log: log.With("component", "payment-initiator")}
}

// resumeBackoff: wait before the next resume of an attempt that has made `tries`
// calls: ResumeBackoff * 2^(tries-1), capped.
func (w *Worker) resumeBackoff(tries int) time.Duration {
	d := float64(w.cfg.ResumeBackoff) * math.Pow(2, float64(max(tries-1, 0)))
	return time.Duration(math.Min(d, float64(w.cfg.ResumeBackoffCap)))
}

// Run starts Concurrency loops and blocks until ctx is done. It returns
// ErrSimulatedCrash if a test hook asked to crash.
func (w *Worker) Run(ctx context.Context) error {
	w.log.InfoContext(ctx, "payment initiator started", "concurrency", w.cfg.Concurrency, "resumeAfter", w.cfg.Timing.ResumeAfter.String())
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, w.cfg.Concurrency)
	for i := 0; i < w.cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.loop(ctx); err != nil {
				errs <- err
				cancel()
			}
		}()
	}
	wg.Wait()
	close(errs)
	return <-errs // nil if no loop failed
}

func (w *Worker) loop(ctx context.Context) error {
	failures := 0
	for ctx.Err() == nil {
		did, err := w.Step(ctx)
		if errors.Is(err, ErrSimulatedCrash) {
			return err
		}
		wait := w.cfg.Interval
		if err != nil && ctx.Err() == nil {
			failures++
			wait = min(w.cfg.Interval*time.Duration(1<<min(failures, 10)), w.cfg.ErrorBackoffMax)
			w.log.WarnContext(ctx, "payment initiator step failed, will retry (nothing skipped)", "attempt", failures, "retryIn", wait.String(), "err", err)
		} else {
			failures = 0
			if did {
				continue // more work may be waiting
			}
		}
		if err != nil {
			// error back-off is never cut short by a wake-up
			select {
			case <-ctx.Done():
			case <-time.After(wait):
			}
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		case <-w.cfg.Wake: // nil channel: never ready
		}
	}
	return nil
}

// Step does at most one unit of work: initiate one new payment, or resume one
// stuck INITIATING attempt. did reports whether there was work.
func (w *Worker) Step(ctx context.Context) (did bool, err error) {
	a, err := w.st.InitiateNext(ctx, w.cfg.Scope, w.cfg.Timing)
	switch {
	case err == nil:
		log := w.log.With("orderId", a.OrderID, "correlationId", a.CorrelationID, "attemptId", a.AttemptID)
		log.InfoContext(ctx, "payment initiated (INITIATING committed, order PAYMENT_PENDING)", "amountMinor", a.AmountMinor)
		if w.cfg.AfterInitiateCommit != nil {
			if herr := w.cfg.AfterInitiateCommit(a); herr != nil {
				return true, herr
			}
		}
		return true, w.callAndApply(ctx, a, log)
	case !errors.Is(err, store.ErrNoWork):
		return false, err
	}

	a, gaveUp, err := w.st.ClaimResume(ctx, w.cfg.Scope, w.cfg.ResumeMaxTries, w.resumeBackoff, w.cfg.Timing)
	if errors.Is(err, store.ErrNoWork) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	log := w.log.With("orderId", a.OrderID, "correlationId", a.CorrelationID, "attemptId", a.AttemptID)
	if gaveUp {
		log.ErrorContext(ctx, "payment attempt still INITIATING after the retry limit: marked UNKNOWN, reconciliation takes over", "tries", a.Tries)
		return true, nil
	}
	log.WarnContext(ctx, "resuming payment attempt left INITIATING (same attemptId)", "try", a.Tries)
	return true, w.callAndApply(ctx, a, log)
}

// callAndApply calls the adapter (no transaction open) and stores the answer.
func (w *Worker) callAndApply(ctx context.Context, a store.PaymentAttempt, log *slog.Logger) error {
	status, cerr := w.ad.Create(ctx, paymentclient.CreateRequest{
		AttemptID:   a.AttemptID,
		OrderID:     a.OrderID,
		AmountMinor: a.AmountMinor,
		Currency:    a.Currency,
		CallbackURL: w.cfg.CallbackURL,
	}, a.CorrelationID)
	if ctx.Err() != nil {
		// We are shutting down: our own cancellation says nothing about the
		// payment. Leave the attempt INITIATING; it is resumed with the same id.
		return nil
	}
	ans := classify(status, cerr)
	switch {
	case ans.Alert != "":
		metrics.AdapterRejected.Inc()
		log.ErrorContext(ctx, "payment adapter rejected the request (a bug or misconfiguration, never a decline): attempt UNKNOWN", "err", cerr)
	case ans.Kind == store.AnswerUnknown:
		log.WarnContext(ctx, "payment outcome unknown (timeout, connection error or 5xx): attempt UNKNOWN, never FAILED", "err", cerr)
	}
	applied, err := w.st.ApplyPaymentAnswer(ctx, a.AttemptID, ans, w.cfg.Timing)
	if err != nil {
		// The attempt stays INITIATING and is resumed later with the same attemptId.
		return err
	}
	log.InfoContext(ctx, "payment answer stored", "answer", kindName(ans.Kind), "applied", applied)
	if applied && (ans.Kind == store.AnswerConfirmed || ans.Kind == store.AnswerFailed) {
		metrics.PaymentOutcomes.WithLabelValues(kindName(ans.Kind), "answer").Inc()
	}
	return nil
}

// classify maps a call result to the attempt's next status. Only a 200 with
// FAILED is a decline. Everything without a clear answer is UNKNOWN.
func classify(status paymentclient.Status, err error) store.PaymentAnswer {
	var rej *paymentclient.RejectedError
	switch {
	case err == nil && status == paymentclient.StatusConfirmed:
		return store.PaymentAnswer{Kind: store.AnswerConfirmed}
	case err == nil && status == paymentclient.StatusFailed:
		return store.PaymentAnswer{Kind: store.AnswerFailed}
	case err == nil && status == paymentclient.StatusPending:
		return store.PaymentAnswer{Kind: store.AnswerPending}
	case errors.As(err, &rej):
		return store.PaymentAnswer{Kind: store.AnswerUnknown, Alert: store.AlertAdapterRejected, LastError: rej.Error()}
	case err != nil:
		return store.PaymentAnswer{Kind: store.AnswerUnknown, LastError: truncate(err.Error(), 300)}
	default:
		return store.PaymentAnswer{Kind: store.AnswerUnknown, LastError: "empty answer"}
	}
}

func kindName(k store.AnswerKind) string {
	switch k {
	case store.AnswerConfirmed:
		return "CONFIRMED"
	case store.AnswerFailed:
		return "FAILED"
	case store.AnswerPending:
		return "PENDING"
	default:
		return "UNKNOWN"
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
