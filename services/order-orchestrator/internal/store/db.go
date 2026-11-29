// Package store is the Orchestrator's PostgreSQL access (pgx v5). Each
// public method that writes runs exactly one database transaction, and that
// transaction is the unit of consistency: a state change, its history and
// (from Task 06) its outbox event commit together or not at all.
package store

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/config"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Store wraps the connection pool.
type Store struct {
	pool *pgxpool.Pool
	// beforeCommitHook is nil in production; tests set it (export_test.go).
	beforeCommitHook func(context.Context, pgx.Tx) error
}

// New returns a Store on an open pool.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// OpenPool connects to the orders database and checks the connection.
func OpenPool(ctx context.Context, cfg config.DB) (*pgxpool.Pool, error) {
	pc, err := pgxpool.ParseConfig(cfg.ConnString())
	if err != nil {
		// Do not wrap err: it could echo the connection string.
		return nil, fmt.Errorf("parse orders db config for %s@%s:%d/%s", cfg.User, cfg.Host, cfg.Port, cfg.Name)
	}
	pc.MaxConns = cfg.MaxConns
	// The role already defaults to search_path=orders (db/init.sql). Setting
	// it here too means a misconfigured role cannot make unqualified table
	// names resolve to some other schema.
	pc.ConnConfig.RuntimeParams["search_path"] = "orders"
	pc.ConnConfig.RuntimeParams["application_name"] = "order-orchestrator"

	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("create orders db pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to orders db %s:%d as %s: %w", cfg.Host, cfg.Port, cfg.User, err)
	}
	return pool, nil
}

// Migrate applies the embedded SQL migrations with goose. A Postgres session
// advisory lock (goose's SessionLocker) makes concurrent starts safe: only
// one instance migrates, the others wait and then find nothing to do.
func Migrate(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) error {
	sub, err := fs.Sub(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("migrations fs: %w", err)
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("migration locker: %w", err)
	}
	db := stdlib.OpenDBFromPool(pool) // closing db does not close the pool
	defer db.Close()

	provider, err := goose.NewProvider(goose.DialectPostgres, db, sub,
		goose.WithSessionLocker(locker),
		goose.WithDisableGlobalRegistry(true), // no Go migrations, SQL only
	)
	if err != nil {
		return fmt.Errorf("migration provider: %w", err)
	}
	results, err := provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	for _, r := range results {
		log.InfoContext(ctx, "migration applied", "version", r.Source.Version, "file", r.Source.Path, "duration", r.Duration)
	}
	return nil
}
