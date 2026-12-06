//go:build !testhooks

package consumer

// BuildTagHook returns the AfterDBCommit hook compiled into this binary. In a
// normal build there is none: the crash hook exists only in binaries built
// with -tags testhooks (Task 18), never in the production path.
func BuildTagHook() func(eventID string) error { return nil }

// FailEventHook: none in a normal build (see testhook_on.go).
func FailEventHook() func(eventID string) error { return nil }
