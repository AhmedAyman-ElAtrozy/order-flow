package store

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// SetBeforeCommitHook lets store_test inject a failure as the very last
// statement of a write transaction (after the outbox insert).
func SetBeforeCommitHook(s *Store, f func(context.Context, pgx.Tx) error) { s.beforeCommitHook = f }
