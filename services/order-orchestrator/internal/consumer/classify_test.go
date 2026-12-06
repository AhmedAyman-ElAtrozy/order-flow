package consumer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kerr"
)

func TestTransientClassification(t *testing.T) {
	wrap := func(err error) error { return fmt.Errorf("process event: %w", err) }
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"connect error (database down)", &pgconn.ConnectError{}, true},
		{"connection exception 08006", &pgconn.PgError{Code: "08006"}, true},
		{"serialization failure", &pgconn.PgError{Code: "40001"}, true},
		{"deadlock", &pgconn.PgError{Code: "40P01"}, true},
		{"too many connections", &pgconn.PgError{Code: "53300"}, true},
		{"admin shutdown", &pgconn.PgError{Code: "57P01"}, true},
		{"lock not available", &pgconn.PgError{Code: "55P03"}, true},
		{"context deadline", context.DeadlineExceeded, true},
		{"net error", &net.OpError{Op: "dial", Err: errors.New("refused")}, true},
		{"connection reset", syscall.ECONNRESET, true},
		{"unexpected EOF", io.ErrUnexpectedEOF, true},
		{"kafka error", kerr.NotEnoughReplicas, true},
		{"untyped pool message", errors.New("failed to connect to `host=127.0.0.1`: dial error"), true},
		{"unique violation that is not the inbox", &pgconn.PgError{Code: "23505"}, false},
		{"check violation", &pgconn.PgError{Code: "23514"}, false},
		{"foreign key violation", &pgconn.PgError{Code: "23503"}, false},
		{"invalid text representation", &pgconn.PgError{Code: "22P02"}, false},
		{"undefined column (a bug)", &pgconn.PgError{Code: "42703"}, false},
		{"plain bug", errors.New("no route for known type X"), false},
		{"nil", nil, false},
	}
	for _, c := range cases {
		for _, err := range []error{c.err, wrapIfNotNil(c.err, wrap)} {
			if got := Transient(err); got != c.want {
				t.Errorf("%s (%v): Transient = %v, want %v", c.name, err, got, c.want)
			}
		}
	}
}

func wrapIfNotNil(err error, wrap func(error) error) error {
	if err == nil {
		return nil
	}
	return wrap(err)
}

func TestErrorClassIsTheInnermostType(t *testing.T) {
	err := fmt.Errorf("a: %w", fmt.Errorf("b: %w", &pgconn.PgError{Code: "23505"}))
	if got := errorClass(err); got != "*pgconn.PgError" {
		t.Fatalf("errorClass = %q", got)
	}
}
