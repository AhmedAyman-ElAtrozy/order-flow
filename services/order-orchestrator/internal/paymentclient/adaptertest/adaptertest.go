// Package adaptertest runs the REAL Payment Adapter (services/payment-adapter,
// Task 19) as a child process for Go integration tests, and puts a recording
// proxy in front of it so a test can see exactly what the Orchestrator sent.
// Test-only.
//
// It needs node, the adapter's node_modules and PAYMENTS_DB_PASSWORD (dev.ps1
// test provides all three). Without them the test is skipped, or fails when
// ORDERFLOW_INTEGRATION=require.
package adaptertest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Token is the service token the test adapter accepts.
const Token = "go-test-service-token-0123456789"

// CallbackSecret is the HMAC key the test adapter signs callbacks with.
const CallbackSecret = "go-test-callback-secret-0123456789abcdef"

// Adapter is a running adapter process.
type Adapter struct {
	URL string
	mu  sync.Mutex
	out bytes.Buffer
}

// Output returns everything the adapter logged so far.
func (a *Adapter) Output() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.out.String()
}

func repoRoot(t testing.TB) string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate adaptertest source")
	}
	// .../services/order-orchestrator/internal/paymentclient/adaptertest/adaptertest.go
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", "..", ".."))
}

func unavailable(t testing.TB, why string) {
	t.Helper()
	if os.Getenv("ORDERFLOW_INTEGRATION") == "require" {
		t.Fatalf("payment adapter unavailable: %s", why)
	}
	t.Skipf("payment adapter tests skipped: %s (run .\\scripts\\dev.ps1 test)", why)
}

var listening = regexp.MustCompile(`"event":"listening"[^\n]*"port":(\d+)`)

// Start runs `node services/payment-adapter/src/main.js` on a free loopback port
// with the test API enabled, and stops it when the test ends. extraEnv entries
// are KEY=VALUE.
func Start(t testing.TB, extraEnv ...string) *Adapter {
	t.Helper()
	if os.Getenv("PAYMENTS_DB_PASSWORD") == "" {
		unavailable(t, "PAYMENTS_DB_PASSWORD is not set")
	}
	node, err := exec.LookPath("node")
	if err != nil {
		unavailable(t, "node not on PATH")
	}
	dir := filepath.Join(repoRoot(t), "services", "payment-adapter")
	if _, err := os.Stat(filepath.Join(dir, "node_modules", "express")); err != nil {
		unavailable(t, "services/payment-adapter/node_modules missing (npm ci)")
	}
	port := os.Getenv("PAYMENTS_DB_PORT")
	if port == "" {
		port = os.Getenv("ORDERS_DB_PORT")
	}
	cmd := exec.Command(node, filepath.Join("src", "main.js"))
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"PAYMENT_HTTP_HOST=127.0.0.1", "PAYMENT_HTTP_PORT=0",
		"PAYMENT_SERVICE_TOKEN="+Token, "PAYMENT_ENABLE_TEST_API=true",
		"PAYMENTS_DB_PORT="+port, "LOG_LEVEL=info",
		"PAYMENT_WORKER_INTERVAL_MS=100",
		"PAYMENT_CALLBACK_SECRET="+CallbackSecret, "PAYMENT_CALLBACK_RETRY_BASE_MS=200", "PAYMENT_CALLBACK_INTERVAL_MS=50",
		// test callback receivers are httptest servers on 127.0.0.1 with random ports
		// (the adapter only accepts allowlisted callbackUrl origins, Task 25)
		"PAYMENT_CALLBACK_ALLOWED_ORIGINS=http://127.0.0.1:*",
		"METRICS_PORT=0", // several test adapters run at once
	)
	cmd.Env = append(cmd.Env, extraEnv...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatalf("start payment adapter: %v", err)
	}
	a := &Adapter{}
	ready := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			line := sc.Text()
			a.mu.Lock()
			a.out.WriteString(line)
			a.out.WriteByte('\n')
			a.mu.Unlock()
			if m := listening.FindStringSubmatch(line); m != nil {
				select {
				case ready <- m[1]:
				default:
				}
			}
		}
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	select {
	case p := <-ready:
		a.URL = "http://127.0.0.1:" + p
	case <-time.After(20 * time.Second):
		t.Fatalf("payment adapter did not start:\n%s", a.Output())
	}
	return a
}

// SetScenario registers a scenario override for an order (test API).
func (a *Adapter) SetScenario(t testing.TB, orderID, scenario string, delayMs int) {
	t.Helper()
	body := fmt.Sprintf(`{"scenario":%q}`, scenario)
	if delayMs > 0 {
		body = fmt.Sprintf(`{"scenario":%q,"delayMs":%d}`, scenario, delayMs)
	}
	req, _ := http.NewRequest(http.MethodPut, a.URL+"/admin/scenarios/"+orderID, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Service-Token", Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("set scenario: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("set scenario: %d %s", resp.StatusCode, b)
	}
}

// CallbackInfo is one stored callback of the adapter (test API).
type CallbackInfo struct {
	ProviderEventID string `json:"providerEventId"`
	Status          string `json:"status"`
	Tries           int    `json:"tries"`
	LastStatus      *int   `json:"lastStatus"`
}

// Callbacks lists the adapter's callbacks for an attempt (test API).
func (a *Adapter) Callbacks(t testing.TB, attemptID string) []CallbackInfo {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, a.URL+"/admin/callbacks?attemptId="+attemptID, nil)
	req.Header.Set("X-Service-Token", Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("list callbacks: %v", err)
	}
	defer resp.Body.Close()
	var out struct {
		Items []CallbackInfo `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("list callbacks: %v", err)
	}
	return out.Items
}

// Ledger returns how many payment rows and charge rows the adapter holds for an
// attempt (test API).
func (a *Adapter) Ledger(t testing.TB, attemptID string) (payments, charges int) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, a.URL+"/admin/charges?attemptId="+attemptID, nil)
	req.Header.Set("X-Service-Token", Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("ledger: %v", err)
	}
	defer resp.Body.Close()
	var out struct{ Payments, Charges int }
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("ledger: %v", err)
	}
	return out.Payments, out.Charges
}

// SendCallback makes the adapter send a stored callback once more (test API):
// mode "duplicate" (correctly signed), "forged" (wrong secret) or "stale"
// (timestamp 6 minutes old). Returns the receiver's HTTP status.
func (a *Adapter) SendCallback(t testing.TB, providerEventID, mode string) int {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, a.URL+"/admin/callbacks/"+providerEventID+"/send", strings.NewReader(`{"mode":"`+mode+`"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Service-Token", Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("send callback: %v", err)
	}
	defer resp.Body.Close()
	var out struct {
		Status int `json:"status"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return out.Status
}

// Call is one request the proxy forwarded.
type Call struct {
	At            time.Time
	Method        string
	Path          string
	Body          []byte
	CorrelationID string
	TokenSent     bool
	Status        int
}

// AttemptID returns the attemptId of a POST /payments body ("" otherwise).
func (c Call) AttemptID() string {
	var b struct {
		AttemptID string `json:"attemptId"`
	}
	_ = json.Unmarshal(c.Body, &b)
	return b.AttemptID
}

// OrderID returns the orderId of a POST /payments body ("" otherwise).
func (c Call) OrderID() string {
	var b struct {
		OrderID string `json:"orderId"`
	}
	_ = json.Unmarshal(c.Body, &b)
	return b.OrderID
}

// Recorder is a reverse proxy in front of the adapter that records every call.
type Recorder struct {
	URL   string
	mu    sync.Mutex
	calls []Call
	// inFlight receives a value when a request reaches the proxy, before it is forwarded.
	inFlight chan Call
}

// Record starts a recording proxy to target, closed when the test ends.
func Record(t testing.TB, target string) *Recorder {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	r := &Recorder{inFlight: make(chan Call, 1024)}
	proxy := httputil.NewSingleHostReverseProxy(u)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		req.Body = io.NopCloser(bytes.NewReader(body))
		c := Call{At: time.Now(), Method: req.Method, Path: req.URL.Path, Body: body,
			CorrelationID: req.Header.Get("X-Correlation-Id"), TokenSent: req.Header.Get("X-Service-Token") != ""}
		r.inFlight <- c
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		proxy.ServeHTTP(rec, req)
		c.Status = rec.status
		r.mu.Lock()
		r.calls = append(r.calls, c)
		r.mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	r.URL = srv.URL
	return r
}

// Calls returns the completed calls so far.
func (r *Recorder) Calls() []Call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Call(nil), r.calls...)
}

// WaitInFlight waits until a request reaches the proxy (before it is answered).
func (r *Recorder) WaitInFlight(ctx context.Context) (Call, error) {
	select {
	case c := <-r.inFlight:
		return c, nil
	case <-ctx.Done():
		return Call{}, ctx.Err()
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}
