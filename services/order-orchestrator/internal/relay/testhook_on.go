//go:build testhooks

package relay

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/jackc/pgx/v5"
)

// HaltBetweenSendAndMarkEnv arms the relay crash hook in a testhooks build.
const HaltBetweenSendAndMarkEnv = "ORCHESTRATOR_TEST_HALT_BETWEEN_SEND_AND_MARK"

// BuildTagHook (TEST BUILD ONLY, -tags testhooks): when
// ORCHESTRATOR_TEST_HALT_BETWEEN_SEND_AND_MARK=1, the process exits right
// after the broker acked the first outbox row written AFTER startup and
// BEFORE its published_at is set, like a kill -9 in that window (Task 18,
// scenario S3b). Rows already in the outbox at startup (seq <= max(seq) read
// here) never trigger it, so a backlog cannot make it fire early. Restart
// without the variable: the row is still unpublished, is sent again, and
// Inventory's inbox makes the second copy a no-op.
func BuildTagHook(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) (func(seq int64, eventID string) error, error) {
	if os.Getenv(HaltBetweenSendAndMarkEnv) != "1" {
		return nil, nil
	}
	var startMax int64
	if err := db.QueryRow(ctx, `SELECT COALESCE(max(seq), 0) FROM outbox`).Scan(&startMax); err != nil {
		return nil, fmt.Errorf("relay test hook: read max seq: %w", err)
	}
	slog.Warn("TEST HOOK armed: relay exits between send and mark", "afterSeq", startMax)
	return newHaltHook(startMax, func() { os.Exit(98) }), nil
}

// newHaltHook is the hook body; exit is injectable so a test can check which
// rows trigger it without killing the test binary.
func newHaltHook(startMax int64, exit func()) func(seq int64, eventID string) error {
	return func(seq int64, eventID string) error {
		if seq <= startMax {
			return nil
		}
		slog.Error("TEST HOOK: exiting between broker ack and published_at", "seq", seq, "eventId", eventID)
		exit()
		return nil
	}
}
