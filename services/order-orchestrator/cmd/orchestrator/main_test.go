package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

// TestRunServesAndShutsDownGracefully starts the real wiring (config from
// env, DB, migrations, HTTP), checks /readyz, then cancels the context the
// way SIGTERM does and expects a clean nil return.
func TestRunServesAndShutsDownGracefully(t *testing.T) {
	storetest.Pool(t) // skips or fails exactly like the other integration tests

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKIXPublicKey(&key.PublicKey)
	pubPath := filepath.Join(t.TempDir(), "public.pem")
	if err := os.WriteFile(pubPath, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	t.Setenv("ORCHESTRATOR_HTTP_ADDR", addr)
	t.Setenv("JWT_PUBLIC_KEY_PATH", pubPath)
	t.Setenv("ORCHESTRATOR_SHUTDOWN_TIMEOUT", "5s")
	// The relay tests (internal/relay) assert which relay published which
	// row; a second relay here, running in a parallel test binary, would
	// race them. The relay wiring is exercised by scripts/demo-outbox.ps1.
	t.Setenv("RELAY_ENABLED", "false")
	// Likewise the inventory consumer: it must not consume the REAL topic
	// with the real group from a test. internal/consumer tests cover it.
	t.Setenv("CONSUMER_ENABLED", "false")
	// And the expiry worker: it must not expire other tests' (or demo) orders.
	t.Setenv("EXPIRY_ENABLED", "false")
	// And the payment initiator: it must not pay other tests' (or demo) orders.
	// internal/workers/payment tests cover it.
	t.Setenv("PAYMENT_INITIATOR_ENABLED", "false")
	t.Setenv("PAYMENT_RECONCILER_ENABLED", "false")
	t.Setenv("PAYMENT_CALLBACK_SECRET", "main-test-callback-secret-0123456789")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, slog.New(slog.NewJSONHandler(io.Discard, nil))) }()

	var ready bool
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		resp, err := http.Get("http://" + addr + "/readyz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
	}
	if !ready {
		cancel()
		t.Fatalf("orchestrator never became ready on %s (run returned: %v)", addr, <-done)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v, want nil after graceful shutdown", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after cancel")
	}
	if _, err := http.Get("http://" + addr + "/healthz"); err == nil {
		t.Fatal("server still accepting connections after shutdown")
	}
}
