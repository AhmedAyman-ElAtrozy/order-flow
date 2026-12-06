// Package reconciler resolves payments whose outcome the Orchestrator does not
// know (Task 22): attempts UNKNOWN (timeout, connection error, 5xx, 4xx) and
// attempts PENDING for longer than PAYMENT_PENDING_CHECK_AFTER (a callback can be
// lost).
//
// It only ever calls GET /payments/{attemptId}, which never charges (rule 11). The
// Adapter interface below has no Create method, so this package cannot POST: the
// guarantee is checked by the compiler, and the tests also record every request.
//
//	GET -> CONFIRMED  PaymentConfirmed through the shared settle path (store.ApplyReconcile)
//	GET -> FAILED     PaymentFailed through the same path
//	GET -> PENDING    keep waiting (next check after the back-off)
//	GET -> 404        the POST never arrived: the attempt goes back to INITIATING with
//	                  the SAME attemptId and the initiator POSTs it again (safe)
//	5xx / timeout     keep UNKNOWN, back off
//
// Back-off per attempt: UnknownCheckAfter * 2^(checks-1), capped at MaxBackoff (5 min),
// and at most MaxPerHour checks per attempt per hour. Never given up.
package reconciler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

// Adapter is the ONLY adapter call the reconciler can make. No Create: it can
// never charge.
type Adapter interface {
	Get(ctx context.Context, attemptID, correlationID string) (paymentclient.Payment, error)
}

// Store is what the reconciler needs.
type Store interface {
	ClaimCheck(ctx context.Context, scope string, maxPerHour int, backoff func(int) time.Duration) (store.PaymentAttempt, error)
	ApplyReconcile(ctx context.Context, attemptID, outcome string) (store.SettleResult, error)
	RequeueAttempt(ctx context.Context, attemptID string) (bool, error)
	PaymentAttemptOf(ctx context.Context, orderID string) (store.PaymentAttempt, error)
	GetOrder(ctx context.Context, id, ownerID string) (store.OrderRecord, error)
}

// Config of the reconciler.
type Config struct {
	Interval   time.Duration // PAYMENT_RECONCILER_INTERVAL: idle wait (1s)
	FirstCheck time.Duration // first back-off step (PAYMENT_UNKNOWN_CHECK_AFTER, 5s)
	MaxBackoff time.Duration // PAYMENT_RECONCILE_MAX_BACKOFF (5m)
	MaxPerHour int           // PAYMENT_RECONCILE_MAX_PER_HOUR (30)
	Scope      string        // tests only: one customer's orders
}

// Payment statuses reported by a reconciliation (contracts/http.md, admin reconcile).
const (
	PaymentPending   = "PENDING"
	PaymentConfirmed = "CONFIRMED"
	PaymentFailed    = "FAILED"
	PaymentNotFound  = "NOT_FOUND"
)

var (
	// ErrNotReconcilable: the order is not PAYMENT_PENDING or PAYMENT_UNKNOWN (409 INVALID_STATE).
	ErrNotReconcilable = errors.New("order is not waiting for a payment outcome")
	// ErrAdapterUnavailable: the adapter gave no usable answer (503).
	ErrAdapterUnavailable = errors.New("payment adapter unavailable")
)

// Reconciler checks payments.
type Reconciler struct {
	st  Store
	ad  Adapter
	cfg Config
	log *slog.Logger
}

// New returns a reconciler with defaults filled in.
func New(st Store, ad Adapter, cfg Config, log *slog.Logger) *Reconciler {
	if cfg.Interval <= 0 {
		cfg.Interval = time.Second
	}
	if cfg.FirstCheck <= 0 {
		cfg.FirstCheck = 5 * time.Second
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Minute
	}
	if cfg.MaxPerHour <= 0 {
		cfg.MaxPerHour = 30
	}
	return &Reconciler{st: st, ad: ad, cfg: cfg, log: log.With("component", "payment-reconciler")}
}

func (r *Reconciler) backoff(checks int) time.Duration {
	d := float64(r.cfg.FirstCheck) * math.Pow(2, float64(max(checks-1, 0)))
	return time.Duration(math.Min(d, float64(r.cfg.MaxBackoff)))
}

// Run checks due attempts until ctx is done.
func (r *Reconciler) Run(ctx context.Context) error {
	r.log.InfoContext(ctx, "payment reconciler started", "maxBackoff", r.cfg.MaxBackoff.String(), "maxPerHour", r.cfg.MaxPerHour)
	failures := 0
	for ctx.Err() == nil {
		did, err := r.Step(ctx)
		wait := r.cfg.Interval
		if err != nil && ctx.Err() == nil {
			failures++
			wait = min(r.cfg.Interval*time.Duration(1<<min(failures, 10)), 30*time.Second)
			r.log.WarnContext(ctx, "reconciler step failed, will retry (nothing skipped)", "attempt", failures, "err", err)
		} else {
			failures = 0
			if did {
				continue
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
	return nil
}

// Step claims and checks at most one due attempt.
func (r *Reconciler) Step(ctx context.Context) (bool, error) {
	a, err := r.st.ClaimCheck(ctx, r.cfg.Scope, r.cfg.MaxPerHour, r.backoff)
	if errors.Is(err, store.ErrNoWork) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, err = r.Check(ctx, a)
	if errors.Is(err, ErrAdapterUnavailable) {
		return true, nil // already backed off by the claim; not a worker failure
	}
	return true, err
}

// Check asks the adapter about one attempt (GET only) and applies the answer. It
// is used by the worker and by POST /admin/orders/{id}/reconcile.
func (r *Reconciler) Check(ctx context.Context, a store.PaymentAttempt) (paymentStatus string, err error) {
	log := r.log.With("orderId", a.OrderID, "correlationId", a.CorrelationID, "attemptId", a.AttemptID)
	p, gerr := r.ad.Get(ctx, a.AttemptID, a.CorrelationID)
	var rej *paymentclient.RejectedError
	switch {
	case errors.Is(gerr, paymentclient.ErrNotFound):
		requeued, err := r.st.RequeueAttempt(ctx, a.AttemptID)
		if err != nil {
			return "", err
		}
		log.WarnContext(ctx, "adapter has no payment for the attempt (GET 404): POST it again with the same attemptId", "requeued", requeued)
		metrics.ReconcilerChecks.WithLabelValues("not_found").Inc()
		return PaymentNotFound, nil
	case errors.As(gerr, &rej):
		metrics.ReconcilerChecks.WithLabelValues("error").Inc()
		metrics.AdapterRejected.Inc()
		log.ErrorContext(ctx, "adapter rejected the reconciliation GET (a bug or misconfiguration): keep UNKNOWN, back off", "err", gerr)
		return "", fmt.Errorf("%w: %v", ErrAdapterUnavailable, gerr)
	case gerr != nil:
		metrics.ReconcilerChecks.WithLabelValues("error").Inc()
		log.WarnContext(ctx, "reconciliation GET failed (timeout, connection error or 5xx): keep waiting, back off", "err", gerr)
		return "", fmt.Errorf("%w: %v", ErrAdapterUnavailable, gerr)
	}
	if p.OrderID != a.OrderID || p.AmountMinor != a.AmountMinor || p.Currency != a.Currency {
		log.ErrorContext(ctx, "adapter payment does not match the attempt (order, amount or currency): not applied")
		metrics.ReconcilerChecks.WithLabelValues("error").Inc()
		return "", fmt.Errorf("%w: payment does not match the attempt", ErrAdapterUnavailable)
	}
	switch p.Status {
	case paymentclient.StatusConfirmed, paymentclient.StatusFailed:
		res, err := r.st.ApplyReconcile(ctx, a.AttemptID, string(p.Status))
		if err != nil {
			return "", err
		}
		log.InfoContext(ctx, "payment outcome found by reconciliation", "outcome", p.Status, "result", res)
		metrics.ReconcilerChecks.WithLabelValues(strings.ToLower(string(p.Status))).Inc()
		if res == store.SettleApplied {
			metrics.PaymentOutcomes.WithLabelValues(string(p.Status), "reconcile").Inc()
		}
		return string(p.Status), nil
	default:
		log.InfoContext(ctx, "payment still PENDING at the adapter: keep waiting")
		metrics.ReconcilerChecks.WithLabelValues("pending").Inc()
		return PaymentPending, nil
	}
}

// Result is the admin reconcile answer (contracts/http.md).
type Result struct {
	OrderID       string
	OrderStatus   order.Status
	PaymentStatus string
}

// ReconcileOrder runs reconciliation for one order now (POST
// /admin/orders/{id}/reconcile). store.ErrNotFound: no such order;
// ErrNotReconcilable: not PAYMENT_PENDING / PAYMENT_UNKNOWN; ErrAdapterUnavailable:
// the adapter gave no usable answer.
func (r *Reconciler) ReconcileOrder(ctx context.Context, orderID string) (Result, error) {
	rec, err := r.st.GetOrder(ctx, orderID, "")
	if err != nil {
		return Result{}, err
	}
	if rec.Status != order.StatusPaymentPending && rec.Status != order.StatusPaymentUnknown {
		return Result{}, ErrNotReconcilable
	}
	a, err := r.st.PaymentAttemptOf(ctx, orderID)
	if errors.Is(err, store.ErrNotFound) {
		return Result{}, ErrNotReconcilable
	}
	if err != nil {
		return Result{}, err
	}
	ps, err := r.Check(ctx, a)
	if err != nil {
		return Result{}, err
	}
	after, err := r.st.GetOrder(ctx, orderID, "")
	if err != nil {
		return Result{}, err
	}
	return Result{OrderID: orderID, OrderStatus: after.Status, PaymentStatus: ps}, nil
}
