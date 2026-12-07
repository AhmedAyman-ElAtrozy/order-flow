// Command orchestrator runs the Order Orchestrator. This file only wires
// configuration, the database, the use cases and the HTTP server together,
// and shuts them down gracefully. No business logic lives here.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/callback"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/cancel"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/config"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/consumer"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/httpapi"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/intake"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/paymentclient"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/relay"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/expiry"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/payment"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/reconciler"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/retention"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{ReplaceAttr: commonFields})).With("service", "order-orchestrator")
	slog.SetDefault(log)

	// SIGINT (Ctrl+C) or SIGTERM (docker stop) cancels ctx and starts the drain.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, log)
	stop()
	if err != nil {
		log.Error("orchestrator stopped", "err", err)
		os.Exit(1)
	}
}

// run starts everything and blocks until ctx is cancelled, then shuts down
// gracefully. It takes ctx (instead of reading signals itself) so a test can
// stop it exactly like SIGTERM would.
func run(ctx context.Context, log *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	startCtx, cancelStart := context.WithTimeout(ctx, 30*time.Second)
	defer cancelStart()
	pool, err := store.OpenPool(startCtx, cfg.DB)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := store.Migrate(startCtx, pool, log); err != nil {
		return err
	}

	key, err := httpapi.LoadPublicKey(cfg.JWT.PublicKeyPath)
	if err != nil {
		return err
	}
	st := store.New(pool)
	// One adapter client for the initiator (POST) and the reconciler (GET only).
	payClient := paymentclient.New(paymentclient.Config{
		BaseURL: cfg.Payment.AdapterURL, ServiceToken: cfg.Payment.ServiceToken, Timeout: cfg.Payment.Timeout,
	})
	recon := reconciler.New(st, payClient, reconciler.Config{
		Interval: cfg.Payment.ReconcileInterval, FirstCheck: cfg.Payment.UnknownCheckAfter,
		MaxBackoff: cfg.Payment.ReconcileBackoff, MaxPerHour: cfg.Payment.ReconcilePerHour,
	}, log)
	handler := httpapi.New(httpapi.Deps{
		Creator:   intake.New(st),
		Reader:    st,
		Canceller: cancel.New(st),
		Verifier:  httpapi.NewVerifier(key, cfg.JWT.Issuer, cfg.JWT.Audience, cfg.JWT.Leeway),
		// Signed payment callbacks (Task 21): HMAC over the raw body, inbox dedupe.
		Callbacks: callback.New(cfg.Payment.CallbackSecret, st, log, httpapi.CorrelationID, store.IsUnavailable),
		// POST /admin/orders/{id}/reconcile (Task 22): GET-only reconciliation, now.
		Reconciler: recon,
		// GET /admin/exceptions (Task 23): orders that need a human.
		Exceptions: st,
		Ready:      pool.Ping,
		Log:        log,
	})

	// Expiry worker (Task 16): PENDING too long -> CANCELLED(EXPIRED). Safe to
	// run in every instance (FOR UPDATE SKIP LOCKED + guarded CAS).
	expiryCtx, stopExpiry := context.WithCancel(context.Background())
	defer stopExpiry()
	expiryDone := make(chan error, 1)
	if cfg.Expiry.Enabled {
		w := expiry.New(st, expiry.Config{After: cfg.Expiry.After, Interval: cfg.Expiry.Interval, Batch: cfg.Expiry.Batch}, log)
		go func() { expiryDone <- w.Run(expiryCtx) }()
	} else {
		expiryDone <- nil
		log.Warn("expiry worker disabled (EXPIRY_ENABLED=false)")
	}

	// Retention (Task 28, ADR-048): prune published outbox rows and old inbox rows, in
	// small batches. Safe in every instance (deletes of the same rows find nothing).
	retentionCtx, stopRetention := context.WithCancel(context.Background())
	defer stopRetention()
	retentionDone := make(chan error, 1)
	if cfg.Retention.Enabled {
		w := retention.New(st, retention.Config{Interval: cfg.Retention.Interval, Batch: cfg.Retention.Batch,
			OutboxAfter: cfg.Retention.OutboxAfter, InboxAfter: cfg.Retention.InboxAfter, TopicRetention: cfg.Retention.TopicRetention}, log)
		go func() { retentionDone <- w.Run(retentionCtx) }()
	} else {
		retentionDone <- nil
		log.Warn("retention worker disabled (RETENTION_ENABLED=false)")
	}

	// Payment initiator (Task 20): STOCK_RESERVED -> INITIATING row + PAYMENT_PENDING
	// committed BEFORE the adapter call, then the answer in a new transaction.
	// Safe in every instance (SKIP LOCKED, UNIQUE(order_id)).
	// Task 30 (ADR-049): the consumer wakes one idle initiator loop as soon as it committed an
	// order's move to STOCK_RESERVED, instead of the order waiting out the 500 ms idle poll.
	// One slot, non-blocking send: a burst of signals collapses into one, the poll stays the fallback.
	wakeInitiator := make(chan struct{}, 1)
	notifyReserved := func() {
		select {
		case wakeInitiator <- struct{}{}:
		default:
		}
	}
	paymentCtx, stopPayment := context.WithCancel(context.Background())
	defer stopPayment()
	paymentDone := make(chan error, 1)
	if cfg.Payment.InitiatorEnabled {
		w := payment.New(st, payClient, payment.Config{
			CallbackURL:    cfg.Payment.CallbackURL,
			Interval:       cfg.Payment.Interval,
			Wake:           wakeInitiator,
			Concurrency:    cfg.Payment.Concurrency,
			ResumeMaxTries: cfg.Payment.ResumeMaxTries,
			Timing: store.PaymentTiming{
				ResumeAfter:       cfg.Payment.ResumeAfter,
				PendingCheckAfter: cfg.Payment.PendingCheckAfter,
				UnknownCheckAfter: cfg.Payment.UnknownCheckAfter,
			},
			AfterInitiateCommit: payment.BuildTagHook(), // nil unless built with -tags testhooks
		}, log)
		go func() { paymentDone <- w.Run(paymentCtx) }()
		log.Info("payment initiator started", "adapter", cfg.Payment.AdapterURL)
	} else {
		paymentDone <- nil
		log.Warn("payment initiator disabled (PAYMENT_INITIATOR_ENABLED=false): STOCK_RESERVED orders wait")
	}

	// Payment reconciler (Task 22): UNKNOWN and overdue PENDING attempts, GET only.
	reconCtx, stopRecon := context.WithCancel(context.Background())
	defer stopRecon()
	reconDone := make(chan error, 1)
	if cfg.Payment.ReconcilerEnabled {
		go func() { reconDone <- recon.Run(reconCtx) }()
	} else {
		reconDone <- nil
		log.Warn("payment reconciler disabled (PAYMENT_RECONCILER_ENABLED=false)")
	}

	// Outbox relay. Every instance runs one; the advisory lock makes exactly
	// one of them publish. It has its own context so it stops only after the
	// HTTP server has drained (anything left is published on the next start).
	relayCtx, stopRelay := context.WithCancel(context.Background())
	defer stopRelay()
	relayDone := make(chan error, 1)
	if cfg.Relay.Enabled {
		pub, err := relay.NewKafkaPublisher(cfg.Relay.Brokers, "order-orchestrator-relay")
		if err != nil {
			return err
		}
		defer pub.Close()
		afterPublish, err := relay.BuildTagHook(ctx, pool) // nil unless built with -tags testhooks
		if err != nil {
			return err
		}
		rl := relay.New(pool.Config().ConnConfig, pub, relay.Config{
			LockKey:         cfg.Relay.LockKey,
			BatchSize:       cfg.Relay.BatchSize,
			PollInterval:    cfg.Relay.PollInterval,
			QuarantineAfter: cfg.Relay.QuarantineAfter,
			AfterPublish:    afterPublish,
		}, log)
		go func() { relayDone <- rl.Run(relayCtx) }()
		log.Info("outbox relay started", "brokers", cfg.Relay.Brokers, "lockKey", cfg.Relay.LockKey)
	} else {
		relayDone <- nil
		log.Warn("outbox relay disabled (RELAY_ENABLED=false): events stay in the outbox")
	}

	// Inventory results consumer (Task 15): one goroutine, offsets committed
	// only after each record's DB transaction.
	consumerCtx, stopConsumer := context.WithCancel(context.Background())
	defer stopConsumer()
	consumerDone := make(chan error, 1)
	if cfg.Consumer.Enabled {
		cons, err := consumer.New(consumer.Config{
			AfterReserved:         notifyReserved,
			Brokers:               cfg.Consumer.Brokers,
			Group:                 cfg.Consumer.Group,
			Topic:                 cfg.Consumer.Topic,
			DLQTopic:              cfg.Consumer.DLQTopic,
			RetryInitial:          cfg.Consumer.RetryInitial,
			RetryMax:              cfg.Consumer.RetryMax,
			PermanentMaxAttempts:  cfg.Consumer.PermanentMaxAttempts,
			PermanentRetryInitial: cfg.Consumer.PermanentRetryInitial,
			FailEvent:             consumer.FailEventHook(), // nil unless built with -tags testhooks
			AfterDBCommit:         consumer.BuildTagHook(),  // nil unless built with -tags testhooks
		}, st, log)
		if err != nil {
			return err
		}
		defer cons.Close()
		go func() { consumerDone <- cons.Run(consumerCtx) }()
	} else {
		consumerDone <- nil
		log.Warn("inventory consumer disabled (CONSUMER_ENABLED=false)")
	}

	srv := &http.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()

	// Prometheus metrics on their own listener (127.0.0.1:9102 by default), never on the
	// API port: the API is reachable by the gateway, the metrics only by a scraper (rule 17).
	metrics.RegisterRuntime()
	metrics.UseDB(pool, cfg.HTTP.StuckUnknownAfter, log)
	var metricsSrv *http.Server
	if cfg.HTTP.MetricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", metrics.Handler())
		metricsSrv = &http.Server{Addr: cfg.HTTP.MetricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("metrics listener stopped", "addr", cfg.HTTP.MetricsAddr, "err", err)
			}
		}()
		log.Info("metrics listening", "addr", cfg.HTTP.MetricsAddr)
	}
	log.Info("orchestrator listening", "addr", cfg.HTTP.Addr, "jwtIssuer", cfg.JWT.Issuer, "jwtAudience", cfg.JWT.Audience)

	select {
	case err := <-serveErr:
		return err // could not listen (port in use, ...)
	case <-ctx.Done():
	}

	// Stop accepting new connections and let in-flight requests finish
	// (each is already bounded by its own request timeout).
	log.Info("shutting down", "timeout", cfg.HTTP.ShutdownTimeout)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.HTTP.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	if metricsSrv != nil {
		_ = metricsSrv.Shutdown(shutdownCtx)
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	// The relay stops between records: a record is either acked and marked,
	// acked and not marked (republished next start, consumers dedupe), or
	// not sent. Nothing is lost.
	// The consumer stops after the record it is on (never mid-transaction),
	// leaving uncommitted offsets to be re-read (and deduplicated) later.
	stopConsumer()
	if err := <-consumerDone; err != nil {
		return err
	}
	// A call in flight is abandoned: its attempt stays INITIATING and is resumed
	// with the same attemptId on the next start.
	stopPayment()
	if err := <-paymentDone; err != nil {
		return err
	}
	stopRecon()
	if err := <-reconDone; err != nil {
		return err
	}
	stopExpiry() // between transactions; an interrupted one simply rolls back
	stopRetention()
	<-retentionDone
	if err := <-expiryDone; err != nil {
		return err
	}
	stopRelay()
	if err := <-relayDone; err != nil {
		return err
	}
	log.Info("shutdown complete")
	return nil
}

// commonFields renames slog's built-in keys to the field names all four services share
// (Task 27): timestamp, level (lower case), message; plus service, correlationId and
// orderId, which the code adds itself.
func commonFields(groups []string, a slog.Attr) slog.Attr {
	if len(groups) > 0 {
		return a
	}
	switch a.Key {
	case slog.TimeKey:
		a.Key = "timestamp"
		if t, ok := a.Value.Any().(time.Time); ok {
			a.Value = slog.StringValue(t.UTC().Format("2006-01-02T15:04:05.000Z"))
		}
	case slog.MessageKey:
		a.Key = "message"
	case slog.LevelKey:
		a.Value = slog.StringValue(strings.ToLower(a.Value.String()))
	}
	return a
}
