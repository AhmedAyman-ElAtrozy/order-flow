// Package metrics holds the Orchestrator's Prometheus metrics (Task 27).
//
// Counters are incremented by the code that does the work (HTTP middleware, consumer,
// relay, callback handler, reconciler, expiry worker, store). Gauges that describe the
// database (outbox backlog, open payment attempts) are read at scrape time by DBCollector,
// so they are exact and cost nothing between scrapes.
//
// Labels are low-cardinality only: route TEMPLATE, method, status class, outcome, status.
// Never an orderId, attemptId, userId or SKU (the Task 27 test scrapes after 50 orders and
// fails on any label value that looks like an id).
//
// The metrics are served on their own listener (METRICS_HOST:METRICS_PORT, default
// 127.0.0.1:9102), never on the API port (rule 17).
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry is the Orchestrator's own registry (not the global default one), so a test
// can read exactly what this service exposes.
var Registry = prometheus.NewRegistry()

func counter(name, help string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
	Registry.MustRegister(c)
	return c
}

func counterVec(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: name, Help: help}, labels)
	Registry.MustRegister(c)
	return c
}

var (
	HTTPRequests = counterVec("orchestrator_http_requests_total",
		"HTTP requests by route template, method and status class.", "route", "method", "status_class")
	HTTPDuration = func() *prometheus.HistogramVec {
		h := prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "orchestrator_http_request_duration_seconds",
			Help:    "HTTP request duration by route template, method and status class.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"route", "method", "status_class"})
		Registry.MustRegister(h)
		return h
	}()
	OrdersCreated = counter("orchestrator_orders_created_total", "Orders created (POST /orders 201, replays not counted).")
	Transitions   = counterVec("orchestrator_order_transitions_total",
		"Order history entries written, by to-status (counted inside the transaction: a rolled-back transaction can over-count).", "to")
	RelayPublishErrors = counter("orchestrator_relay_publish_errors_total", "Outbox relay publish failures (the row stays unpublished and is retried).")
	RelayQuarantined   = counter("orchestrator_relay_quarantined_total", "Outbox rows quarantined after RELAY_QUARANTINE_AFTER counted send failures (ADR-046).")
	RelayLeader        = func() prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: "orchestrator_relay_leader",
			Help: "1 while this instance holds the relay's advisory lock. Summed over instances it must be 1."})
		Registry.MustRegister(g)
		return g
	}()
	KafkaRecords = counterVec("orchestrator_kafka_records_total",
		"Inventory-topic records handled, by outcome: applied, duplicate, skipped, dlq, retry.", "outcome")
	DLQForwards       = counter("orchestrator_dlq_forwards_total", "Poison records forwarded to orderflow.inventory.v1.dlq.")
	CallbacksReceived = counterVec("orchestrator_callbacks_received_total",
		"Payment callbacks by result: applied, duplicate, stale, contradiction, rejected_signature, rejected_timestamp, invalid, unavailable.", "result")
	PaymentOutcomes = counterVec("orchestrator_payment_outcomes_total",
		"Final payment outcomes stored, by status (CONFIRMED, FAILED) and source (answer, callback, reconcile).", "status", "source")
	ReconcilerChecks = counterVec("orchestrator_reconciler_checks_total",
		"Reconciler GETs by outcome: confirmed, failed, pending, not_found, error.", "outcome")
	ReconcileBudgetExhausted = counter("orchestrator_reconcile_budget_exhausted_total",
		"Attempts whose hourly check budget was used up; each was deferred to the end of its window.")
	AdapterRejected = counter("orchestrator_adapter_rejected_total",
		"Adapter answers 4xx to a POST or GET (a bug or a misconfiguration such as a wrong service token, never a decline); the order is listed as ADAPTER_REJECTED.")
	ExpiryCancellations = counter("orchestrator_expiry_cancellations_total", "PENDING orders cancelled with reason EXPIRED.")
)

// Method keeps the method label bounded: a client can send any token as a method.
func Method(m string) string {
	switch m {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodHead, http.MethodOptions:
		return m
	}
	return "OTHER"
}

// StatusClass maps 404 to "4xx".
func StatusClass(code int) string {
	switch {
	case code >= 500:
		return "5xx"
	case code >= 400:
		return "4xx"
	case code >= 300:
		return "3xx"
	case code >= 200:
		return "2xx"
	default:
		return "1xx"
	}
}

// DBCollector reads the database-shaped gauges at scrape time, with a short timeout. A
// failed query yields no sample for that gauge (and orchestrator_metrics_db_up 0) instead of
// a stale number.
type DBCollector struct {
	mu               sync.Mutex
	pool             *pgxpool.Pool
	stuckUnknownFrom time.Duration
	log              *slog.Logger

	up, unpublished, oldestAge, openAttempts, stuckUnknown, oldestUnknown, quarantined *prometheus.Desc
	poolConns                                                                          *prometheus.Desc
}

// NewDBCollector: stuckAfter is how long an attempt must stay UNKNOWN to count as stuck.
func NewDBCollector(pool *pgxpool.Pool, stuckAfter time.Duration, log *slog.Logger) *DBCollector {
	return &DBCollector{
		pool: pool, stuckUnknownFrom: stuckAfter, log: log,
		up: prometheus.NewDesc("orchestrator_metrics_db_up", "1 if the scrape-time database queries succeeded.", nil, nil),
		unpublished: prometheus.NewDesc("orchestrator_outbox_unpublished",
			"Outbox rows not yet published.", nil, nil),
		quarantined: prometheus.NewDesc("orchestrator_outbox_quarantined",
			"Outbox rows quarantined and not released (each holds back the later rows of its order).", nil, nil),
		oldestAge: prometheus.NewDesc("orchestrator_outbox_oldest_unpublished_age_seconds",
			"Age of the oldest unpublished outbox row (0 when none).", nil, nil),
		openAttempts: prometheus.NewDesc("orchestrator_payment_attempts_open",
			"Payment attempts not final yet, by status (INITIATING, PENDING, UNKNOWN).", []string{"status"}, nil),
		stuckUnknown: prometheus.NewDesc("orchestrator_payment_attempts_stuck_unknown",
			"Attempts UNKNOWN for longer than METRICS_STUCK_UNKNOWN_AFTER.", nil, nil),
		oldestUnknown: prometheus.NewDesc("orchestrator_payment_attempts_unknown_oldest_age_seconds",
			"Time since the oldest UNKNOWN attempt last changed (0 when none).", nil, nil),
		poolConns: prometheus.NewDesc("orchestrator_db_pool_connections",
			"Database pool connections by state (acquired, idle, total, max).", []string{"state"}, nil),
	}
}

// Describe implements prometheus.Collector.
func (c *DBCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.up, c.unpublished, c.oldestAge, c.openAttempts, c.stuckUnknown, c.oldestUnknown, c.poolConns} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *DBCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	pool, stuckAfter, log := c.pool, c.stuckUnknownFrom, c.log
	c.mu.Unlock()
	if pool == nil {
		return
	}
	c.collect(ch, pool, stuckAfter, log)
}

func (c *DBCollector) collect(ch chan<- prometheus.Metric, pool *pgxpool.Pool, stuckAfter time.Duration, log *slog.Logger) {
	st := pool.Stat()
	for state, v := range map[string]int32{"acquired": st.AcquiredConns(), "idle": st.IdleConns(), "total": st.TotalConns(), "max": st.MaxConns()} {
		ch <- prometheus.MustNewConstMetric(c.poolConns, prometheus.GaugeValue, float64(v), state)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var unpublished int64
	var oldest, oldestUnknown float64
	var stuck, quarantined int64
	open := map[string]int64{"INITIATING": 0, "PENDING": 0, "UNKNOWN": 0}
	err := pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM outbox WHERE published_at IS NULL),
		       COALESCE((SELECT EXTRACT(EPOCH FROM now() - min(created_at)) FROM outbox WHERE published_at IS NULL), 0)::float8,
		       (SELECT count(*) FROM payment_attempts WHERE status = 'UNKNOWN' AND updated_at < now() - make_interval(secs => $1)),
		       COALESCE((SELECT EXTRACT(EPOCH FROM now() - min(updated_at)) FROM payment_attempts WHERE status = 'UNKNOWN'), 0)::float8,
		       (SELECT count(*) FROM outbox WHERE quarantined_at IS NOT NULL AND published_at IS NULL)`,
		stuckAfter.Seconds()).Scan(&unpublished, &oldest, &stuck, &oldestUnknown, &quarantined)
	if err == nil {
		err = openByStatus(ctx, pool, open)
	}
	if err != nil {
		log.Warn("metrics: database gauges unavailable", "err", err)
		ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 1)
	ch <- prometheus.MustNewConstMetric(c.unpublished, prometheus.GaugeValue, float64(unpublished))
	ch <- prometheus.MustNewConstMetric(c.oldestAge, prometheus.GaugeValue, oldest)
	ch <- prometheus.MustNewConstMetric(c.quarantined, prometheus.GaugeValue, float64(quarantined))
	ch <- prometheus.MustNewConstMetric(c.stuckUnknown, prometheus.GaugeValue, float64(stuck))
	ch <- prometheus.MustNewConstMetric(c.oldestUnknown, prometheus.GaugeValue, oldestUnknown)
	for s, n := range open {
		ch <- prometheus.MustNewConstMetric(c.openAttempts, prometheus.GaugeValue, float64(n), s)
	}
}

func openByStatus(ctx context.Context, pool *pgxpool.Pool, open map[string]int64) error {
	rows, err := pool.Query(ctx, `SELECT status, count(*) FROM payment_attempts
		WHERE status IN ('INITIATING', 'PENDING', 'UNKNOWN') GROUP BY status`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		var n int64
		if err := rows.Scan(&s, &n); err != nil {
			return err
		}
		open[s] = n
	}
	return rows.Err()
}

// RegisterRuntime adds the Go runtime and process collectors (once per process).
func RegisterRuntime() {
	runtimeOnce.Do(func() {
		Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	})
}

var (
	runtimeOnce sync.Once
	dbOnce      sync.Once
	db          = NewDBCollector(nil, 5*time.Minute, slog.Default())
)

// UseDB points the scrape-time gauges at pool. Safe to call again (a test may start the
// service more than once in one process): the collector is registered once, its pool replaced.
func UseDB(pool *pgxpool.Pool, stuckAfter time.Duration, log *slog.Logger) {
	db.mu.Lock()
	db.pool, db.stuckUnknownFrom, db.log = pool, stuckAfter, log
	db.mu.Unlock()
	dbOnce.Do(func() { Registry.MustRegister(db) })
}

// Handler serves the registry in the Prometheus text format.
func Handler() http.Handler {
	return promhttp.HandlerFor(Registry, promhttp.HandlerOpts{})
}
