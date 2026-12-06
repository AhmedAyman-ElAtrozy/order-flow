package metrics_test

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/metrics"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store/storetest"
)

func TestMethodAndStatusClassAreBounded(t *testing.T) {
	for in, want := range map[string]string{"GET": "GET", "POST": "POST", "FOOBAR": "OTHER", "get": "OTHER", "": "OTHER"} {
		if got := metrics.Method(in); got != want {
			t.Errorf("Method(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[int]string{200: "2xx", 201: "2xx", 307: "3xx", 404: "4xx", 429: "4xx", 500: "5xx", 503: "5xx"} {
		if got := metrics.StatusClass(in); got != want {
			t.Errorf("StatusClass(%d) = %q, want %q", in, got, want)
		}
	}
}

// The scrape-time gauges come from the real database and the exposition is valid text.
func TestScrapeHasTheDatabaseGaugesAndTheCounters(t *testing.T) {
	pool := storetest.Pool(t)
	metrics.RegisterRuntime()
	metrics.UseDB(pool, 5*time.Minute, slog.New(slog.NewTextHandler(io.Discard, nil)))
	metrics.KafkaRecords.WithLabelValues("applied").Add(0) // make the vector visible even if nothing ran yet
	srv := httptest.NewServer(metrics.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	text := string(b)
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("content type %q, want the text exposition format", ct)
	}
	for _, name := range []string{
		"orchestrator_metrics_db_up 1",
		"orchestrator_outbox_unpublished ",
		"orchestrator_outbox_oldest_unpublished_age_seconds ",
		`orchestrator_payment_attempts_open{status="UNKNOWN"}`,
		"orchestrator_payment_attempts_stuck_unknown ",
		"orchestrator_payment_attempts_unknown_oldest_age_seconds ",
		`orchestrator_db_pool_connections{state="max"}`,
		`orchestrator_kafka_records_total{outcome="applied"}`,
		"go_goroutines ",
		"process_resident_memory_bytes ",
	} {
		if !strings.Contains(text, name) {
			t.Errorf("scrape has no %q", name)
		}
	}
}
