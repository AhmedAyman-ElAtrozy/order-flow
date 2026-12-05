//go:build !testhooks

package relay_test

import (
	"context"
	"testing"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/consumer"
	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/relay"
)

// In a normal build the crash hooks do not exist: setting their env vars
// changes nothing, and the relay hook does not even query the database (a nil
// db would panic if it did).
func TestNormalBuildHasNoCrashHooks(t *testing.T) {
	t.Setenv("ORCHESTRATOR_TEST_HALT_BETWEEN_SEND_AND_MARK", "1")
	t.Setenv("ORCHESTRATOR_TEST_HALT_AFTER_DB_COMMIT", "1")
	hook, err := relay.BuildTagHook(context.Background(), nil)
	if err != nil || hook != nil {
		t.Fatalf("relay hook in a normal build: hook=%v err=%v", hook != nil, err)
	}
	if consumer.BuildTagHook() != nil {
		t.Fatal("consumer hook present in a normal build")
	}
}
