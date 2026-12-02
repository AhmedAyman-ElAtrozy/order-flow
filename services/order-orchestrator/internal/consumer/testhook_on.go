//go:build testhooks

package consumer

import (
	"log/slog"
	"os"
)

// BuildTagHook (TEST BUILD ONLY, -tags testhooks): when
// ORCHESTRATOR_TEST_HALT_AFTER_DB_COMMIT=1, the process exits right after the
// first event's database commit and BEFORE its offset commit, like a kill -9
// in that window (Task 18, scenario S4). Restart without the variable: the
// record is redelivered and the inbox makes it a no-op.
func BuildTagHook() func(eventID string) error {
	if os.Getenv("ORCHESTRATOR_TEST_HALT_AFTER_DB_COMMIT") != "1" {
		return nil
	}
	return func(eventID string) error {
		slog.Error("TEST HOOK: exiting between DB commit and offset commit", "eventId", eventID)
		os.Exit(99)
		return nil
	}
}
