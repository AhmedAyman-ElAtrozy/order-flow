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
	cfg, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x"}))
	if err != nil {
		t.Fatal(err)
	}
	want := DB{Host: "127.0.0.1", Port: 5433, Name: "orderflow", User: "orders_svc", Password: "x", SSLMode: "disable", MaxConns: 10}
	if cfg.DB != want {
		t.Fatalf("got %+v, want %+v", cfg.DB, want)
	}
	if cfg.HTTP != (HTTP{Addr: ":8080", ShutdownTimeout: 10 * time.Second}) {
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
		"ORDERS_DB_PASSWORD": "x", "KAFKA_BROKERS": "kafka:19092, other:9092", "RELAY_ENABLED": "false",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Relay.Brokers) != 2 || cfg.Relay.Brokers[1] != "other:9092" || cfg.Relay.Enabled {
		t.Errorf("relay %+v", cfg.Relay)
	}
	if _, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "RELAY_ENABLED": "maybe"})); err == nil {
		t.Error("RELAY_ENABLED=maybe must fail")
	}
}

func TestInvalidDuration(t *testing.T) {
	_, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "JWT_LEEWAY": "soon"}))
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
	_, err := LoadFrom(lookupFrom(map[string]string{"ORDERS_DB_PASSWORD": "x", "ORDERS_DB_PORT": "99999"}))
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
