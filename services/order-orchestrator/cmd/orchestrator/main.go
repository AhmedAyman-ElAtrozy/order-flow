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
	"syscall"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/config"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/httpapi"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/intake"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "order-orchestrator")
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
	handler := httpapi.New(httpapi.Deps{
		Creator:  intake.New(st),
		Reader:   st,
		Verifier: httpapi.NewVerifier(key, cfg.JWT.Issuer, cfg.JWT.Audience, cfg.JWT.Leeway),
		Ready:    pool.Ping,
		Log:      log,
	})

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
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	log.Info("shutdown complete")
	return nil
}
