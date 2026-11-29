package store

import (
	"context"
	"errors"
	"net"

	"github.com/jackc/pgx/v5/pgconn"
)

// IsUnavailable reports whether err means "the database could not be
// reached in time", as opposed to a bug or a constraint violation. The HTTP
// layer answers 503 (retry later) for these and 500 for everything else.
func IsUnavailable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	// Class 08 (connection exception), 53 (insufficient resources),
	// 57P01-03 (admin shutdown, crash shutdown, cannot connect now).
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		c := pgErr.Code
		return len(c) >= 2 && (c[:2] == "08" || c[:2] == "53") || c == "57P01" || c == "57P02" || c == "57P03"
	}
	return false
}
