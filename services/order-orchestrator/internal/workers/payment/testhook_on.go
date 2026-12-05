//go:build testhooks

package payment

import (
	"log/slog"
	"os"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"
)

// HaltAfterInitiatingCommitEnv turns the crash hook on in a testhooks build.
const HaltAfterInitiatingCommitEnv = "ORCHESTRATOR_TEST_HALT_AFTER_INITIATING_COMMIT"

// BuildTagHook (TEST BUILD ONLY, -tags testhooks): when the env var is "1", the
// process exits right after the first INITIATING commit and BEFORE the adapter
// is called, like a kill -9 in that window (Task 20, e2e scenario E9). Restart
// without the variable: the attempt is resumed with the same attemptId.
func BuildTagHook() func(store.PaymentAttempt) error {
	if os.Getenv(HaltAfterInitiatingCommitEnv) != "1" {
		return nil
	}
	return func(a store.PaymentAttempt) error {
		slog.Error("TEST HOOK: exiting between the INITIATING commit and the adapter call",
			"orderId", a.OrderID, "attemptId", a.AttemptID, "correlationId", a.CorrelationID)
		os.Exit(97)
		return nil
	}
}
