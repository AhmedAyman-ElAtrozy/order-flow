//go:build !testhooks

package payment

import "github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/store"

// BuildTagHook returns the AfterInitiateCommit hook compiled into this binary. In
// a normal build there is none: the crash hook exists only in binaries built with
// -tags testhooks, never in the production path.
func BuildTagHook() func(store.PaymentAttempt) error { return nil }
