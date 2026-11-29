package order_test

import (
	"encoding/json"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/AhmedAyman-ElAtrozy/order-flow/services/order-orchestrator/internal/order"
)

// allowedImports is the whole list of packages the domain may import. No
// time (rule 6: no clock), no os/net/database/sql/io (no I/O), no math/rand
// or crypto/rand (no randomness), no sync (no shared state), and nothing
// outside the standard library.
var allowedImports = []string{"errors", "fmt"}

// TestDomainImportsOnlyAllowedPackages parses the package's non-test files
// and fails on any import outside allowedImports.
func TestDomainImportsOnlyAllowedPackages(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), f, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		checked++
		for _, imp := range parsed.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			if !slices.Contains(allowedImports, path) {
				t.Errorf("%s imports %q; internal/order may only import %v", f, path, allowedImports)
			}
		}
	}
	if checked == 0 {
		t.Fatal("no source files checked")
	}
}

// TestEnumsMatchContracts reads contracts/ (test-only I/O) and fails if the
// domain's states or reasons drift from the JSON Schemas.
func TestEnumsMatchContracts(t *testing.T) {
	schemas := filepath.Join("..", "..", "..", "..", "contracts", "schemas")

	var common struct {
		Defs map[string]struct {
			Enum []string `json:"enum"`
		} `json:"$defs"`
	}
	readJSON(t, filepath.Join(schemas, "common.schema.json"), &common)
	assertSameSet(t, "OrderStatus", common.Defs["OrderStatus"].Enum, order.AllStatuses())

	var eventSchema struct {
		Properties struct {
			Data struct {
				Properties struct {
					Reason struct {
						Enum []string `json:"enum"`
					} `json:"reason"`
				} `json:"properties"`
			} `json:"data"`
		} `json:"properties"`
	}
	readJSON(t, filepath.Join(schemas, "events", "order-cancelled.v1.schema.json"), &eventSchema)
	assertSameSet(t, "OrderCancelled.reason", eventSchema.Properties.Data.Properties.Reason.Enum, order.CancelReasons())

	readJSON(t, filepath.Join(schemas, "events", "inventory-rejected.v1.schema.json"), &eventSchema)
	assertSameSet(t, "InventoryRejected.reason", eventSchema.Properties.Data.Properties.Reason.Enum, order.RejectReasons())
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
}

func assertSameSet[T ~string](t *testing.T, name string, contract []string, domain []T) {
	t.Helper()
	got := make([]string, len(domain))
	for i, d := range domain {
		got[i] = string(d)
	}
	slices.Sort(got)
	want := slices.Clone(contract)
	slices.Sort(want)
	if len(want) == 0 || !slices.Equal(got, want) {
		t.Errorf("%s: domain %v, contracts %v", name, got, want)
	}
}
