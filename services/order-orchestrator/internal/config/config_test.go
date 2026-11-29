package config

import (
	"errors"
	"strings"
	"testing"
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
