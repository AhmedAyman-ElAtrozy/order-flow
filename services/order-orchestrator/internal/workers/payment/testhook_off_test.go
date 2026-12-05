//go:build !testhooks

package payment_test

import (
	"testing"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/payment"
)

// A normal build has no crash hook, even with the env var set: the hook exists
// only in binaries built with -tags testhooks.
func TestNormalBuildHasNoInitiatingCrashHook(t *testing.T) {
	t.Setenv("ORCHESTRATOR_TEST_HALT_AFTER_INITIATING_COMMIT", "1")
	if payment.BuildTagHook() != nil {
		t.Fatal("a normal build must not contain the INITIATING crash hook")
	}
}
