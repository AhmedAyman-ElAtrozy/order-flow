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

// Config is the whole Orchestrator configuration.
type Config struct {
	DB DB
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
