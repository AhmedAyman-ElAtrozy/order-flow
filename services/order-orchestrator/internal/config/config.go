// Package config loads the Orchestrator's configuration from environment
// variables. It only reads and validates values; it never connects to
// anything. Every variable has a documented default except secrets.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// DB is the PostgreSQL connection for the orders schema.
//
//	ORDERS_DB_HOST       default 127.0.0.1 (in compose: postgres)
//	ORDERS_DB_PORT       default 5433      (dev host port; in compose: 5432)
//	ORDERS_DB_NAME       default orderflow
//	ORDERS_DB_USER       default orders_svc
//	ORDERS_DB_PASSWORD   required, no default (from .env, never in git)
//	ORDERS_DB_SSLMODE    default disable   (local compose network only)
//	ORDERS_DB_MAX_CONNS  default 10
type DB struct {
	Host     string
	Port     int
	Name     string
	User     string
	Password string
	SSLMode  string
	MaxConns int32
}

// ConnString returns a pgx connection URL. It contains the password: never
// log it.
func (d DB) ConnString() string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(d.User, d.Password),
		Host:     net.JoinHostPort(d.Host, strconv.Itoa(d.Port)),
		Path:     "/" + d.Name,
		RawQuery: url.Values{"sslmode": {d.SSLMode}}.Encode(),
	}
	return u.String()
}

// HTTP is the internal API listener.
//
//	ORCHESTRATOR_HTTP_ADDR         default :8080 (compose network only, rule 17;
//	                               dev.ps1 run-orchestrator uses 127.0.0.1:8080)
//	ORCHESTRATOR_SHUTDOWN_TIMEOUT  default 10s, graceful drain on SIGINT/SIGTERM
//	METRICS_HOST                   default 127.0.0.1 (Prometheus /metrics on its own listener,
//	                               never the API port; rule 17, Task 27)
//	METRICS_PORT                   default 9102; 0 turns the metrics listener off
type HTTP struct {
	Addr            string
	ShutdownTimeout time.Duration
	MetricsAddr     string // "" = no metrics listener
	// StuckUnknownAfter: an attempt UNKNOWN for longer counts in
	// orchestrator_payment_attempts_stuck_unknown (METRICS_STUCK_UNKNOWN_AFTER, default 5m).
	StuckUnknownAfter time.Duration
}

// JWT is how the Orchestrator verifies tokens itself (rule 16).
//
//	JWT_PUBLIC_KEY_PATH  default keys/public.pem (SPKI PEM, RS256)
//	JWT_ISSUER           default orderflow-api-identity (must match the gateway)
//	JWT_AUDIENCE         default orderflow
//	JWT_LEEWAY           default 30s clock skew allowed on exp/nbf/iat
type JWT struct {
	PublicKeyPath string
	Issuer        string
	Audience      string
	Leeway        time.Duration
}

// Relay is the outbox relay and its Kafka producer.
//
//	KAFKA_BROKERS        default 127.0.0.1:9092 (comma-separated; in compose: kafka:19092)
//	RELAY_ENABLED        default true
//	RELAY_LOCK_KEY       default 7351662140021 (advisory lock id; same for all instances)
//	RELAY_POLL_INTERVAL  default 250ms (idle wait when the outbox is empty)
//	RELAY_BATCH_SIZE     default 100
//	RELAY_QUARANTINE_AFTER default 10 (counted send failures of one row before it is quarantined, ADR-046)
type Relay struct {
	Brokers      []string
	Enabled      bool
	LockKey      int64
	PollInterval time.Duration
	BatchSize    int

	QuarantineAfter int
}

// Consumer is the orderflow.inventory.v1 consumer (internal/consumer, ADR-032).
//
//	CONSUMER_ENABLED        default true
//	CONSUMER_GROUP          default orchestrator-inventory (contracts/topics.md)
//	INVENTORY_TOPIC         default orderflow.inventory.v1
//	INVENTORY_DLQ_TOPIC     default orderflow.inventory.v1.dlq
//	CONSUMER_RETRY_INITIAL  default 500ms (first back-off after a transient failure)
//	CONSUMER_RETRY_MAX      default 30s   (back-off cap; attempts are unlimited)
//	CONSUMER_PERMANENT_MAX_ATTEMPTS  default 5     (a permanent handler failure: attempts, then DLQ)
//	CONSUMER_PERMANENT_RETRY_INITIAL default 500ms (first back-off between those attempts, doubling)
//
// Brokers are KAFKA_BROKERS, shared with the relay.
type Consumer struct {
	Brokers      []string
	Enabled      bool
	Group        string
	Topic        string
	DLQTopic     string
	RetryInitial time.Duration
	RetryMax     time.Duration

	PermanentMaxAttempts  int
	PermanentRetryInitial time.Duration
}

// Expiry is the PENDING-order expiry worker (internal/workers/expiry, rule 14).
//
//	EXPIRY_ENABLED         default true
//	ORDER_EXPIRY_AFTER     default 15m (PENDING longer than this becomes CANCELLED/EXPIRED)
//	ORDER_EXPIRY_INTERVAL  default 30s (how often the worker looks)
//	ORDER_EXPIRY_BATCH     default 100 (max orders expired per tick)
type Expiry struct {
	Enabled  bool
	After    time.Duration
	Interval time.Duration
	Batch    int
}

// Retention prunes published outbox rows and old inbox rows (Task 28, ADR-048).
//
//	RETENTION_ENABLED   default true
//	RETENTION_INTERVAL  default 1h
//	RETENTION_BATCH     default 500   (rows per DELETE)
//	TOPIC_RETENTION     default 168h  (the Kafka topics' retention.ms, create-topics.ps1)
//	OUTBOX_RETENTION    default 168h  (published rows only; unpublished/quarantined never deleted)
//	INBOX_RETENTION     default 336h  (processed_events, callback_inbox; must be >= 2 x TOPIC_RETENTION)
type Retention struct {
	Enabled        bool
	Interval       time.Duration
	Batch          int
	TopicRetention time.Duration
	OutboxAfter    time.Duration
	InboxAfter     time.Duration
}

// Payment is the payment initiation worker and the adapter client (Task 20).
//
//	PAYMENT_INITIATOR_ENABLED      default true
//	PAYMENT_ADAPTER_URL            default http://payment-adapter:8080 (dev.ps1: http://127.0.0.1:8083)
//	PAYMENT_SERVICE_TOKEN          required when the initiator is enabled, >= 16 chars (from .env)
//	PAYMENT_CALLBACK_URL           default http://order-orchestrator:8080/internal/payment-callbacks
//	PAYMENT_TIMEOUT                default 3s (rule 11: a timeout is UNKNOWN, never FAILED)
//	PAYMENT_INITIATOR_INTERVAL     default 500ms (idle wait when there is nothing to initiate)
//	PAYMENT_INITIATOR_CONCURRENCY  default 4 (goroutines per instance; instances are safe too)
//	PAYMENT_RESUME_AFTER           default 20s (an INITIATING attempt older than this is resumed, same attemptId)
//	PAYMENT_RESUME_MAX_TRIES       default 5 (calls before a stuck INITIATING attempt becomes UNKNOWN)
//	PAYMENT_PENDING_CHECK_AFTER    default 2m (a PENDING attempt is reconciled after this: callbacks can be lost)
//	PAYMENT_UNKNOWN_CHECK_AFTER    default 5s (first reconciliation of an UNKNOWN attempt)
//	PAYMENT_CALLBACK_SECRET        required, >= 32 chars (HMAC key of POST /internal/payment-callbacks)
//	PAYMENT_RECONCILER_ENABLED     default true
//	PAYMENT_RECONCILER_INTERVAL    default 1s (idle wait when nothing is due)
//	PAYMENT_RECONCILE_MAX_BACKOFF  default 5m (per-attempt back-off cap)
//	PAYMENT_RECONCILE_MAX_PER_HOUR default 30 (checks per attempt per hour; never given up)
type Payment struct {
	InitiatorEnabled  bool
	AdapterURL        string
	ServiceToken      string
	CallbackURL       string
	Timeout           time.Duration
	Interval          time.Duration
	Concurrency       int
	ResumeAfter       time.Duration
	ResumeMaxTries    int
	PendingCheckAfter time.Duration
	UnknownCheckAfter time.Duration
	CallbackSecret    string
	ReconcilerEnabled bool
	ReconcileInterval time.Duration
	ReconcileBackoff  time.Duration
	ReconcilePerHour  int
}

// Config is the whole Orchestrator configuration.
type Config struct {
	DB        DB
	HTTP      HTTP
	JWT       JWT
	Relay     Relay
	Consumer  Consumer
	Expiry    Expiry
	Retention Retention
	Payment   Payment
}

// ErrMissing is returned when a required variable is unset or empty.
var ErrMissing = errors.New("required environment variable not set")

// Load reads the configuration from the process environment.
func Load() (Config, error) { return LoadFrom(os.LookupEnv) }

// LoadFrom reads the configuration through lookup (os.LookupEnv in
// production, a map in tests).
func LoadFrom(lookup func(string) (string, bool)) (Config, error) {
	r := reader{lookup: lookup}
	cfg := Config{
		DB: DB{
			Host:     r.str("ORDERS_DB_HOST", "127.0.0.1"),
			Port:     r.integer("ORDERS_DB_PORT", 5433, 1, 65535),
			Name:     r.str("ORDERS_DB_NAME", "orderflow"),
			User:     r.str("ORDERS_DB_USER", "orders_svc"),
			Password: r.required("ORDERS_DB_PASSWORD"),
			SSLMode:  r.str("ORDERS_DB_SSLMODE", "disable"),
			MaxConns: int32(r.integer("ORDERS_DB_MAX_CONNS", 10, 1, 1000)),
		},
		HTTP: HTTP{
			Addr:              r.str("ORCHESTRATOR_HTTP_ADDR", ":8080"),
			ShutdownTimeout:   r.duration("ORCHESTRATOR_SHUTDOWN_TIMEOUT", 10*time.Second),
			StuckUnknownAfter: r.duration("METRICS_STUCK_UNKNOWN_AFTER", 5*time.Minute),
			MetricsAddr:       metricsAddr(r.str("METRICS_HOST", "127.0.0.1"), r.integer("METRICS_PORT", 9102, 0, 65535)),
		},
		JWT: JWT{
			PublicKeyPath: r.str("JWT_PUBLIC_KEY_PATH", "keys/public.pem"),
			Issuer:        r.str("JWT_ISSUER", "orderflow-api-identity"),
			Audience:      r.str("JWT_AUDIENCE", "orderflow"),
			Leeway:        r.duration("JWT_LEEWAY", 30*time.Second),
		},
		Relay: Relay{
			Brokers:         r.list("KAFKA_BROKERS", "127.0.0.1:9092"),
			Enabled:         r.boolean("RELAY_ENABLED", true),
			LockKey:         r.int64("RELAY_LOCK_KEY", 7_351_662_140_021),
			PollInterval:    r.duration("RELAY_POLL_INTERVAL", 250*time.Millisecond),
			BatchSize:       r.integer("RELAY_BATCH_SIZE", 100, 1, 10000),
			QuarantineAfter: r.integer("RELAY_QUARANTINE_AFTER", 10, 1, 1000),
		},
		Consumer: Consumer{
			Brokers:               r.list("KAFKA_BROKERS", "127.0.0.1:9092"),
			Enabled:               r.boolean("CONSUMER_ENABLED", true),
			Group:                 r.str("CONSUMER_GROUP", "orchestrator-inventory"),
			Topic:                 r.str("INVENTORY_TOPIC", "orderflow.inventory.v1"),
			DLQTopic:              r.str("INVENTORY_DLQ_TOPIC", "orderflow.inventory.v1.dlq"),
			RetryInitial:          r.duration("CONSUMER_RETRY_INITIAL", 500*time.Millisecond),
			RetryMax:              r.duration("CONSUMER_RETRY_MAX", 30*time.Second),
			PermanentMaxAttempts:  r.integer("CONSUMER_PERMANENT_MAX_ATTEMPTS", 5, 1, 100),
			PermanentRetryInitial: r.duration("CONSUMER_PERMANENT_RETRY_INITIAL", 500*time.Millisecond),
		},
		Retention: Retention{
			Enabled:        r.boolean("RETENTION_ENABLED", true),
			Interval:       r.duration("RETENTION_INTERVAL", time.Hour),
			Batch:          r.integer("RETENTION_BATCH", 500, 1, 100000),
			TopicRetention: r.duration("TOPIC_RETENTION", 7*24*time.Hour),
			OutboxAfter:    r.duration("OUTBOX_RETENTION", 7*24*time.Hour),
			InboxAfter:     r.duration("INBOX_RETENTION", 14*24*time.Hour),
		},
		Expiry: Expiry{
			Enabled:  r.boolean("EXPIRY_ENABLED", true),
			After:    r.duration("ORDER_EXPIRY_AFTER", 15*time.Minute),
			Interval: r.duration("ORDER_EXPIRY_INTERVAL", 30*time.Second),
			Batch:    r.integer("ORDER_EXPIRY_BATCH", 100, 1, 10000),
		},
		Payment: Payment{
			InitiatorEnabled:  r.boolean("PAYMENT_INITIATOR_ENABLED", true),
			AdapterURL:        r.str("PAYMENT_ADAPTER_URL", "http://payment-adapter:8080"),
			CallbackURL:       r.str("PAYMENT_CALLBACK_URL", "http://order-orchestrator:8080/internal/payment-callbacks"),
			Timeout:           r.duration("PAYMENT_TIMEOUT", 3*time.Second),
			Interval:          r.duration("PAYMENT_INITIATOR_INTERVAL", 500*time.Millisecond),
			Concurrency:       r.integer("PAYMENT_INITIATOR_CONCURRENCY", 4, 1, 64),
			ResumeAfter:       r.duration("PAYMENT_RESUME_AFTER", 20*time.Second),
			ResumeMaxTries:    r.integer("PAYMENT_RESUME_MAX_TRIES", 5, 1, 100),
			PendingCheckAfter: r.duration("PAYMENT_PENDING_CHECK_AFTER", 2*time.Minute),
			UnknownCheckAfter: r.duration("PAYMENT_UNKNOWN_CHECK_AFTER", 5*time.Second),
			ReconcilerEnabled: r.boolean("PAYMENT_RECONCILER_ENABLED", true),
			ReconcileInterval: r.duration("PAYMENT_RECONCILER_INTERVAL", time.Second),
			ReconcileBackoff:  r.duration("PAYMENT_RECONCILE_MAX_BACKOFF", 5*time.Minute),
			ReconcilePerHour:  r.integer("PAYMENT_RECONCILE_MAX_PER_HOUR", 30, 1, 3600),
		},
	}
	cfg.Payment.ServiceToken = r.str("PAYMENT_SERVICE_TOKEN", "")
	cfg.Payment.CallbackSecret = r.str("PAYMENT_CALLBACK_SECRET", "")
	if len(cfg.Payment.CallbackSecret) < 32 {
		r.errs = append(r.errs, fmt.Errorf("%w: PAYMENT_CALLBACK_SECRET (at least 32 characters)", ErrMissing))
	}
	if cfg.Payment.InitiatorEnabled && len(cfg.Payment.ServiceToken) < 16 {
		r.errs = append(r.errs, fmt.Errorf("%w: PAYMENT_SERVICE_TOKEN (at least 16 characters; or PAYMENT_INITIATOR_ENABLED=false)", ErrMissing))
	}
	if rt := cfg.Retention; rt.InboxAfter < 2*rt.TopicRetention {
		r.errs = append(r.errs, fmt.Errorf("INBOX_RETENTION=%v must be at least twice TOPIC_RETENTION=%v (ADR-048)", rt.InboxAfter, rt.TopicRetention))
	}
	if len(r.errs) > 0 {
		return Config{}, errors.Join(r.errs...)
	}
	return cfg, nil
}

type reader struct {
	lookup func(string) (string, bool)
	errs   []error
}

func (r *reader) str(key, def string) string {
	if v, ok := r.lookup(key); ok && v != "" {
		return v
	}
	return def
}

func (r *reader) required(key string) string {
	v, ok := r.lookup(key)
	if !ok || v == "" {
		r.errs = append(r.errs, fmt.Errorf("%w: %s", ErrMissing, key))
	}
	return v
}

func (r *reader) list(key, def string) []string {
	var out []string
	for _, p := range strings.Split(r.str(key, def), ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		r.errs = append(r.errs, fmt.Errorf("%s: want at least one host:port", key))
	}
	return out
}

func (r *reader) boolean(key string, def bool) bool {
	v, ok := r.lookup(key)
	if !ok || v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want true or false", key, v))
		return def
	}
	return b
}

func (r *reader) int64(key string, def int64) int64 {
	v, ok := r.lookup(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want a 64-bit integer", key, v))
		return def
	}
	return n
}

func (r *reader) duration(key string, def time.Duration) time.Duration {
	v, ok := r.lookup(key)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want a duration such as 10s", key, v))
		return def
	}
	return d
}

func (r *reader) integer(key string, def, lo, hi int) int {
	v, ok := r.lookup(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < lo || n > hi {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want an integer in [%d, %d]", key, v, lo, hi))
		return def
	}
	return n
}

// metricsAddr joins host and port; port 0 means no metrics listener.
func metricsAddr(host string, port int) string {
	if port == 0 {
		return ""
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}
