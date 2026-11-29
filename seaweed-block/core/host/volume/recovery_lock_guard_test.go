package volume

import (
	"bytes"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// Pin every call in watchdog-locked methods. Storage may call this observer
// under its barriers, so adding a storage call, wait, or unknown helper here
// requires a lock-order review, not an uncounted exception.
func TestRecoveryWatchdogLockedMethodsNeverCallStorageOrWait(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "recovery_watchdog.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{
		"w.mu.Lock": true, "w.mu.Unlock": true, "w.now": true,
		"w.primarySince.IsZero": true, "w.supportingSince.IsZero": true,
		"w.lastProgress.After": true, "now.Sub": true, "w.now().Sub": true,
	}
	locked := 0
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		var body bytes.Buffer
		_ = format.Node(&body, fset, fn.Body)
		if !strings.Contains(body.String(), ".mu.Lock()") {
			continue
		}
		locked++
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			var name bytes.Buffer
			_ = format.Node(&name, fset, call.Fun)
			if !allowed[name.String()] {
				t.Errorf("watchdog-locked %s calls unreviewed %s", fn.Name.Name, name.String())
			}
			return true
		})
	}
	if locked != 7 {
		t.Fatalf("watchdog lock sites=%d, want 7 reviewed methods", locked)
	}
}
