//go:build testhooks

package relay

import "testing"

// The hook fires only for rows written after startup (seq > startMax).
func TestHaltHookOnlyForRowsAfterStartup(t *testing.T) {
	exits := 0
	h := newHaltHook(100, func() { exits++ })
	for _, seq := range []int64{1, 99, 100} {
		_ = h(seq, "old")
	}
	if exits != 0 {
		t.Fatalf("hook fired for a backlog row: %d exits", exits)
	}
	_ = h(101, "new")
	if exits != 1 {
		t.Fatalf("hook did not fire for the first new row: %d exits", exits)
	}
}

// Without the env var even a testhooks build arms nothing (and reads no DB).
func TestTesthooksBuildIsOffWithoutEnv(t *testing.T) {
	t.Setenv(HaltBetweenSendAndMarkEnv, "")
	if h, err := BuildTagHook(t.Context(), nil); h != nil || err != nil {
		t.Fatalf("hook armed without the env var: %v %v", h != nil, err)
	}
}
