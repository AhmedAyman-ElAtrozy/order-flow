package config

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func lookupFrom(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestDefaults(t *testing.T) {
	cfg, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": testToken, "PAYMENT_CALLBACK_SECRET": testSecret}))
	if err != nil {
		t.Fatal(err)
	}
	want := DB{Host: "127.0.0.1", Port: 5433, Name: "orderflow", User: "orders_svc", Password: "x", SSLMode: "disable", MaxConns: 10}
	if cfg.DB != want {
		t.Fatalf("got %+v, want %+v", cfg.DB, want)
	}
	if cfg.HTTP != (HTTP{Addr: ":8080", ShutdownTimeout: 10 * time.Second, MetricsAddr: "127.0.0.1:9102", StuckUnknownAfter: 5 * time.Minute}) {
		t.Errorf("http defaults %+v", cfg.HTTP)
	}
	wantJWT := JWT{PublicKeyPath: "keys/public.pem", Issuer: "orderflow-api-identity", Audience: "orderflow", Leeway: 30 * time.Second}
	if cfg.JWT != wantJWT {
		t.Errorf("jwt defaults %+v", cfg.JWT)
	}
	r := cfg.Relay
	if len(r.Brokers) != 1 || r.Brokers[0] != "127.0.0.1:9092" || !r.Enabled || r.LockKey != 7_351_662_140_021 ||
		r.PollInterval != 250*time.Millisecond || r.BatchSize != 100 {
		t.Errorf("relay defaults %+v", r)
	}
}

func TestRelaySettings(t *testing.T) {
	cfg, err := LoadFrom(lookupFrom(map[string]string{
		"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": testToken, "PAYMENT_CALLBACK_SECRET": testSecret, "KAFKA_BROKERS": "kafka:19092, other:9092", "RELAY_ENABLED": "false",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Relay.Brokers) != 2 || cfg.Relay.Brokers[1] != "other:9092" || cfg.Relay.Enabled {
		t.Errorf("relay %+v", cfg.Relay)
	}
	if _, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": testToken, "PAYMENT_CALLBACK_SECRET": testSecret, "RELAY_ENABLED": "maybe"})); err == nil {
		t.Error("RELAY_ENABLED=maybe must fail")
	}
}

func TestInvalidDuration(t *testing.T) {
	_, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": testToken, "PAYMENT_CALLBACK_SECRET": testSecret, "JWT_LEEWAY": "soon"}))
	if err == nil || !strings.Contains(err.Error(), "JWT_LEEWAY") {
		t.Fatalf("err = %v", err)
	}
}

func TestPasswordRequired(t *testing.T) {
	_, err := LoadFrom(lookupFrom(nil))
	if !errors.Is(err, ErrMissing) || !strings.Contains(err.Error(), "ORDERS_DB_PASSWORD") {
		t.Fatalf("err = %v", err)
	}
}

func TestInvalidInteger(t *testing.T) {
	_, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": testToken, "PAYMENT_CALLBACK_SECRET": testSecret, "ORDERS_DB_PORT": "99999"}))
	if err == nil || !strings.Contains(err.Error(), "ORDERS_DB_PORT") {
		t.Fatalf("err = %v", err)
	}
}

func TestConnStringEscapesPassword(t *testing.T) {
	d := DB{Host: "postgres", Port: 5432, Name: "orderflow", User: "orders_svc", Password: "p@ss/w:rd", SSLMode: "disable"}
	got := d.ConnString()
	want := "postgres://orders_svc:p%40ss%2Fw%3Ard@postgres:5432/orderflow?sslmode=disable"
	if got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

const (
	testToken  = "test-service-token-0123456789"
	testSecret = "test-callback-secret-0123456789abcdef"
)

func TestPaymentDefaults(t *testing.T) {
	cfg, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": testToken, "PAYMENT_CALLBACK_SECRET": testSecret}))
	if err != nil {
		t.Fatal(err)
	}
	want := Payment{
		InitiatorEnabled: true, AdapterURL: "http://payment-adapter:8080", ServiceToken: testToken,
		CallbackURL: "http://order-orchestrator:8080/internal/payment-callbacks", Timeout: 3 * time.Second,
		Interval: 500 * time.Millisecond, Concurrency: 4, ResumeAfter: 20 * time.Second, ResumeMaxTries: 5,
		PendingCheckAfter: 2 * time.Minute, UnknownCheckAfter: 5 * time.Second, CallbackSecret: testSecret,
		ReconcilerEnabled: true, ReconcileInterval: time.Second, ReconcileBackoff: 5 * time.Minute, ReconcilePerHour: 30,
	}
	if cfg.Payment != want {
		t.Errorf("payment defaults\n got %+v\nwant %+v", cfg.Payment, want)
	}
}

func TestServiceTokenRequiredOnlyWhenInitiatorEnabled(t *testing.T) {
	for _, tok := range []string{"", "short-token"} {
		_, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": tok, "PAYMENT_CALLBACK_SECRET": testSecret}))
		if !errors.Is(err, ErrMissing) || !strings.Contains(err.Error(), "PAYMENT_SERVICE_TOKEN") {
			t.Errorf("token %q: err = %v, want ErrMissing naming PAYMENT_SERVICE_TOKEN", tok, err)
		}
	}
	if _, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_INITIATOR_ENABLED": "false", "PAYMENT_CALLBACK_SECRET": testSecret})); err != nil {
		t.Errorf("initiator disabled needs no token: %v", err)
	}
}

func TestCallbackSecretRequired(t *testing.T) {
	for _, sec := range []string{"", "too-short-secret"} {
		_, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": testToken, "PAYMENT_CALLBACK_SECRET": sec}))
		if !errors.Is(err, ErrMissing) || !strings.Contains(err.Error(), "PAYMENT_CALLBACK_SECRET") {
			t.Errorf("secret %q: err = %v", sec, err)
		}
	}
}

func TestMetricsListenerSettings(t *testing.T) {
	base := map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": testToken, "PAYMENT_CALLBACK_SECRET": testSecret}
	with := func(k, v string) map[string]string {
		m := map[string]string{k: v}
		for bk, bv := range base {
			m[bk] = bv
		}
		return m
	}
	cfg, err := LoadFrom(lookupFrom(with("METRICS_PORT", "0")))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTP.MetricsAddr != "" {
		t.Errorf("METRICS_PORT=0 must turn the listener off, got %q", cfg.HTTP.MetricsAddr)
	}
	cfg, err = LoadFrom(lookupFrom(with("METRICS_STUCK_UNKNOWN_AFTER", "3s")))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HTTP.StuckUnknownAfter != 3*time.Second {
		t.Errorf("stuck after %v", cfg.HTTP.StuckUnknownAfter)
	}
}

func TestInboxRetentionMustBeAtLeastTwiceTheTopicRetention(t *testing.T) {
	base := map[string]string{"ORDERS_DB_PASSWORD": "x", "PAYMENT_SERVICE_TOKEN": testToken, "PAYMENT_CALLBACK_SECRET": testSecret}
	cfg, err := LoadFrom(lookupFrom(base))
	if err != nil {
		t.Fatal(err)
	}
	r := cfg.Retention
	if !r.Enabled || r.TopicRetention != 168*time.Hour || r.OutboxAfter != 168*time.Hour || r.InboxAfter != 336*time.Hour || r.Batch != 500 || r.Interval != time.Hour {
		t.Errorf("retention defaults %+v", r)
	}
	base["INBOX_RETENTION"] = "300h"
	if _, err := LoadFrom(lookupFrom(base)); err == nil || !strings.Contains(err.Error(), "INBOX_RETENTION") {
		t.Fatalf("INBOX_RETENTION 300h with TOPIC_RETENTION 168h must fail, got %v", err)
	}
}
