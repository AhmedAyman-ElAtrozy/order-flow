// Package contracttest validates produced events against the JSON Schemas in
// contracts/ by running the same validator as `.\scripts\dev.ps1 contracts`
// (scripts/validate-contracts.mjs --event). Test-only.
//
// It needs node and scripts/node_modules (dev.ps1 test installs them). If they
// are missing the test is skipped, or fails when ORDERFLOW_INTEGRATION=require.
package contracttest

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
)

// repoRoot is found from this file's location, so it works from any package.
func repoRoot(t testing.TB) string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate contracttest source")
	}
	// .../services/order-orchestrator/internal/events/contracttest/contracttest.go
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", "..", ".."))
}

func unavailable(t testing.TB, why string) {
	t.Helper()
	if os.Getenv("ORDERFLOW_INTEGRATION") == "require" {
		t.Fatalf("contract validation unavailable: %s", why)
	}
	t.Skipf("contract validation skipped: %s (run .\\scripts\\dev.ps1 test)", why)
}

// Validate fails the test unless every payload PASSES its event schema.
func Validate(t testing.TB, payloads ...[]byte) {
	t.Helper()
	root := repoRoot(t)
	script := filepath.Join(root, "scripts", "validate-contracts.mjs")
	if _, err := os.Stat(filepath.Join(root, "scripts", "node_modules", "ajv")); err != nil {
		unavailable(t, "scripts/node_modules missing (npm ci in scripts/)")
	}
	node, err := exec.LookPath("node")
	if err != nil {
		unavailable(t, "node not on PATH")
	}
	dir := t.TempDir()
	args := []string{script, "--event"}
	for i, p := range payloads {
		f := filepath.Join(dir, "event-"+strconv.Itoa(i)+".json")
		if err := os.WriteFile(f, p, 0o600); err != nil {
			t.Fatal(err)
		}
		args = append(args, f)
	}
	out, err := exec.Command(node, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("produced events do not match contracts/:\n%s", out)
	}
	t.Logf("contracts validator:\n%s", out)
}
