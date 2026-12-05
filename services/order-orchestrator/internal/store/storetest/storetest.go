// Package storetest gives integration tests a migrated pool on the real
// compose Postgres, connected as orders_svc. It is imported only by _test.go
// files.
//
// Configuration comes from the same env vars as production
// (internal/config). `.\scripts\dev.ps1 test` loads ORDERS_DB_PASSWORD from
// .env and sets ORDERFLOW_INTEGRATION=require, so a missing or unreachable
// database FAILS the run there instead of being skipped. A bare `go test`
// without the password skips integration tests with a clear message.
package storetest

import (
	"context"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/config"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

var (
	once    sync.Once
	pool    *pgxpool.Pool
	initErr error
)

// Pool returns a shared pool with migrations applied, or skips/fails the test.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	cfg, err := config.Load()
	if err != nil {
		if os.Getenv("ORDERFLOW_INTEGRATION") == "require" {
			t.Fatalf("integration test config: %v", err)
		}
		t.Skipf("integration test skipped (%v); run .\\scripts\\dev.ps1 test", err)
	}
	once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		pool, initErr = store.OpenPool(ctx, cfg.DB)
		if initErr == nil {
			initErr = store.Migrate(ctx, pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
		}
	})
	if initErr != nil {
		t.Fatalf("orders db not ready (is the platform up? .\\scripts\\dev.ps1 up): %v", initErr)
	}
	return pool
}

// NewCustomer returns a fresh customer id and deletes everything written for
// it when the test ends. Tests never share a customer, so they can run in
// parallel against the shared dev database without seeing each other's rows.
func NewCustomer(t testing.TB, p *pgxpool.Pool) string {
	t.Helper()
	id := uuid.NewString()
	t.Cleanup(func() { DeleteCustomer(t, p, id) })
	return id
}

// DeleteCustomer removes a customer's orders and dependent rows.
func DeleteCustomer(t testing.TB, p *pgxpool.Pool, customerID string) {
	t.Helper()
	ctx := context.Background()
	for _, q := range CleanupStatements {
		if _, err := p.Exec(ctx, q, customerID); err != nil {
			t.Errorf("cleanup %q: %v", q, err)
		}
	}
}

// CleanupStatements delete one customer's data, children first.
var CleanupStatements = []string{
	`DELETE FROM outbox WHERE msg_key IN (SELECT id::text FROM orders WHERE customer_id = $1)`,
	`DELETE FROM callback_inbox WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`,
	`DELETE FROM payment_attempts WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`,
	`DELETE FROM idempotency WHERE customer_id = $1`,
	`DELETE FROM order_history WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`,
	`DELETE FROM order_items WHERE order_id IN (SELECT id FROM orders WHERE customer_id = $1)`,
	`DELETE FROM orders WHERE customer_id = $1`,
}
