//go:build testhooks

package consumer

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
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

// FailEventHook (TEST BUILD ONLY, -tags testhooks): ORCHESTRATOR_TEST_FAIL_EVENT_IDS is a comma
// list of eventIds whose records fail PERMANENTLY (Task 28): the consumer retries them a bounded
// number of times, then sends them to the DLQ. Unset: no hook.
func FailEventHook() func(eventID string) error {
	ids := map[string]bool{}
	for _, id := range strings.Split(os.Getenv("ORCHESTRATOR_TEST_FAIL_EVENT_IDS"), ",") {
		if id = strings.TrimSpace(id); id != "" {
			ids[id] = true
		}
	}
	if len(ids) == 0 {
		return nil
	}
	return func(eventID string) error {
		if ids[eventID] {
			return fmt.Errorf("TEST HOOK: permanent failure for eventId %s", eventID)
		}
		return nil
	}
}
