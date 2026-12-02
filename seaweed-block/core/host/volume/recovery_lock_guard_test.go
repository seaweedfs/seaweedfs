package volume

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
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
		for _, violation := range watchdogBodyViolations(fset, fn.Body) {
			t.Errorf("watchdog-locked %s: %s", fn.Name.Name, violation)
		}
	}
	if locked != 10 {
		t.Fatalf("watchdog lock sites=%d, want 10 reviewed methods", locked)
	}
}

func watchdogBodyViolations(fset *token.FileSet, body *ast.BlockStmt) []string {
	allowed := map[string]bool{
		"w.mu.Lock": true, "w.mu.Unlock": true, "w.now": true,
		"w.primarySince.IsZero": true, "w.supportingSince.IsZero": true,
		"w.lastProgress.After": true, "now.Sub": true, "w.now().Sub": true,
	}
	var violations []string
	ast.Inspect(body, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.SendStmt, *ast.SelectStmt, *ast.RangeStmt, *ast.GoStmt:
			violations = append(violations, fmt.Sprintf("unreviewed blocking/asynchronous construct %T", n))
		case *ast.UnaryExpr:
			if node.Op == token.ARROW {
				violations = append(violations, "channel receive")
			}
		case *ast.CallExpr:
			var name bytes.Buffer
			_ = format.Node(&name, fset, node.Fun)
			if !allowed[name.String()] {
				violations = append(violations, "unreviewed call "+name.String())
			}
		}
		return true
	})
	return violations
}

func TestRecoveryWatchdogLockGuardRejectsBlockingSyntax(t *testing.T) {
	for _, statement := range []string{"ch <- value", "value = <-ch", "select { case <-ch: }", "for range ch {}", "go w.now()", "storage.Recover()"} {
		t.Run(statement, func(t *testing.T) {
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, "fixture.go", "package fixture; func bad() { "+statement+" }", 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(watchdogBodyViolations(fset, f.Decls[0].(*ast.FuncDecl).Body)) == 0 {
				t.Fatal("blocking mutation escaped")
			}
		})
	}
}

// now may be replaced by tests, but production binds it only to time.Now.
// Pin the package-wide selector writes too: a blocking replacement elsewhere
// would bypass the locked-method call allow-list.
func TestRecoveryWatchdogClockBindingIsTimeNow(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	bindings := 0
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, data, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if assignment, ok := n.(*ast.AssignStmt); ok {
				for _, lhs := range assignment.Lhs {
					if selector, ok := lhs.(*ast.SelectorExpr); ok && selector.Sel.Name == "now" {
						t.Errorf("production clock selector assignment in %s needs review", path)
					}
				}
			}
			literal, ok := n.(*ast.CompositeLit)
			if !ok {
				return true
			}
			typ, ok := literal.Type.(*ast.Ident)
			if !ok || typ.Name != "recoveryWatchdog" {
				return true
			}
			for _, item := range literal.Elts {
				kv, ok := item.(*ast.KeyValueExpr)
				if !ok {
					t.Errorf("unkeyed watchdog in %s", path)
					continue
				}
				key, ok := kv.Key.(*ast.Ident)
				if !ok || key.Name != "now" {
					continue
				}
				bindings++
				var value bytes.Buffer
				_ = format.Node(&value, fset, kv.Value)
				if value.String() != "time.Now" {
					t.Errorf("watchdog clock=%s", value.String())
				}
			}
			return true
		})
	}
	if bindings != 1 {
		t.Fatalf("clock bindings=%d, want one reviewed time.Now", bindings)
	}
}
