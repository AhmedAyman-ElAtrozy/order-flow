//go:build testhooks

package payment_test

import (
	"testing"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/workers/payment"
)

// In a testhooks build the hook is still OFF unless its env var is "1".
func TestTesthooksBuildIsOffWithoutEnv(t *testing.T) {
	t.Setenv(payment.HaltAfterInitiatingCommitEnv, "")
	if payment.BuildTagHook() != nil {
		t.Fatal("the hook must be off without the env var")
	}
	t.Setenv(payment.HaltAfterInitiatingCommitEnv, "1")
	if payment.BuildTagHook() == nil {
		t.Fatal("the hook must be on with the env var in a testhooks build")
	}
}
