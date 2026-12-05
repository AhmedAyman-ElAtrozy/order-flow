//go:build !testhooks

package relay

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// BuildTagHook returns the AfterPublish hook compiled into this binary. In a
// normal build there is none and the database is not touched: the crash hook
// (and the name of its env var) exists only in binaries built with
// -tags testhooks (Task 18), never in the production path.
func BuildTagHook(context.Context, interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (func(seq int64, eventID string) error, error) {
	return nil, nil
}
