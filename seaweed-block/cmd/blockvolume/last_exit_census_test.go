package main

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// Every process exit must carry a reason at the decision site. A later generic
// fallback cannot recover the facts that distinguish these terminal states.
func TestHolderExitCensus(t *testing.T) {
	t.Run("unclassified durable open", func(t *testing.T) {
		code, reason := durableOpenFatalExit(errors.New("open failed"))
		if code != 1 || reason == "" {
			t.Fatalf("fatal open is untyped: code=%d reason=%q", code, reason)
		}
	})
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, path := range files {
		if filepath.Ext(path) != ".go" || len(path) >= 8 && path[len(path)-8:] == "_test.go" {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		problems, err := holderExitExpressionProblems(sourceForExitCensus(t, path))
		if err != nil {
			t.Fatal(err)
		}
		for _, position := range problems {
			t.Errorf("%s: expression return bypasses the typed first-outcome latch", position)
		}
		// Inventory every file, not just today's shutdown functions: adding a
		// second direct Exit/Fatal must fail this census rather than bypass it.
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			if selector, ok := call.Fun.(*ast.SelectorExpr); ok {
				if path == "last_exit.go" && (selector.Sel.Name == "Sync" || selector.Sel.Name == "Fsync" || selector.Sel.Name == "Syncfs") {
					t.Errorf("%s: diagnostic persistence adds a durability barrier", fset.Position(call.Pos()))
				}
				if owner, ok := selector.X.(*ast.Ident); ok {
					if owner.Name == "log" && (selector.Sel.Name == "Fatal" || selector.Sel.Name == "Fatalf" || selector.Sel.Name == "Fatalln") {
						t.Errorf("%s: fatal logger bypasses typed exit", fset.Position(call.Pos()))
					}
					if owner.Name == "os" && selector.Sel.Name == "Exit" {
						if len(call.Args) != 1 {
							t.Errorf("%s: unknown Exit shape", fset.Position(call.Pos()))
							return true
						}
						valid := false
						if value, ok := call.Args[0].(*ast.SelectorExpr); ok {
							base, _ := value.X.(*ast.Ident)
							valid = path == "last_exit.go" && base != nil && base.Name == "out" && value.Sel.Name == "code"
						}
						if run, ok := call.Args[0].(*ast.CallExpr); ok {
							name, _ := run.Fun.(*ast.Ident)
							valid = path == "main.go" && name != nil && name.Name == "run"
						}
						if !valid {
							t.Errorf("%s: exit can bypass or replace the selected status", fset.Position(call.Pos()))
						}
					}
				}
				if selector.Sel.Name == "failure" && len(call.Args) == 2 {
					literal, _ := call.Args[0].(*ast.BasicLit)
					reason := ""
					if literal != nil {
						reason, _ = strconv.Unquote(literal.Value)
					}
					// These dynamic producers have enumerated registry controls; the runtime
					// guard still refuses any unregistered value they return.
					dynamic := false
					if path == "main.go" {
						if producer, ok := call.Args[0].(*ast.CallExpr); ok {
							name, _ := producer.Fun.(*ast.Ident)
							dynamic = name != nil && name.Name == "nvmeRDMATargetStartFailureReason"
						}
						if value, ok := call.Args[0].(*ast.SelectorExpr); ok {
							name, _ := value.X.(*ast.Ident)
							dynamic = name != nil && name.Name == "start" && value.Sel.Name == "reason"
						}
					}
					if dynamic {
						return true
					}
					if code, ok := holderExitReasons[reason]; !ok || code != 1 {
						t.Errorf("%s: fatal reason %q missing from class 1 registry", fset.Position(call.Pos()), reason)
					}
				}
			}
			if name, ok := call.Fun.(*ast.Ident); ok && name.Name == "workspaceRetryOutcome" && len(call.Args) > 0 {
				reason := ""
				if value, ok := call.Args[0].(*ast.BasicLit); ok {
					reason, _ = strconv.Unquote(value.Value)
				}
				if code, ok := holderExitReasons[reason]; !ok || code != 75 {
					t.Errorf("%s: unregistered retry reason %q", fset.Position(call.Pos()), reason)
				}
			}
			return true
		})
		ast.Inspect(file, func(node ast.Node) bool {
			literal, ok := node.(*ast.CompositeLit)
			if !ok {
				return true
			}
			kind, ok := literal.Type.(*ast.Ident)
			if !ok || kind.Name != "workspaceExit" {
				return true
			}
			code, knownCode, reason, hasReason := 0, true, "", false
			for _, field := range literal.Elts {
				pair, ok := field.(*ast.KeyValueExpr)
				if !ok {
					t.Errorf("%s: positional exit hides its reason", fset.Position(field.Pos()))
					continue
				}
				key, _ := pair.Key.(*ast.Ident)
				value, _ := pair.Value.(*ast.BasicLit)
				if key != nil && key.Name == "code" {
					knownCode = false
					if value != nil && value.Kind == token.INT {
						code, _ = strconv.Atoi(value.Value)
						knownCode = true
					}
					if name, ok := pair.Value.(*ast.Ident); ok {
						if number, ok := map[string]int{"exitWorkspaceRetry": 75, "exitWorkspaceSuperseded": 78, "exitWorkspaceRevoked": 79}[name.Name]; ok {
							code, knownCode = number, true
						}
					}
				}
				if key != nil && key.Name == "reason" {
					hasReason = true
				}
				if key != nil && key.Name == "reason" && value != nil {
					reason, _ = strconv.Unquote(value.Value)
					if _, ok := holderExitReasons[reason]; !ok {
						t.Errorf("%s: unregistered exit reason %q", fset.Position(value.Pos()), reason)
					}
				}
			}
			if !hasReason {
				t.Errorf("%s: exit has no reason", fset.Position(literal.Pos()))
			}
			if reason != "" && knownCode {
				if reason == "revoked" && code == 0 {
					reason = "released"
				}
				if want, ok := holderExitReasons[reason]; !ok || code != want {
					t.Errorf("%s: exit reason %q has class %d, registry class %d", fset.Position(literal.Pos()), reason, code, want)
				}
			}
			return true
		})
		for _, declaration := range file.Decls {
			function, ok := declaration.(*ast.FuncDecl)
			if !ok || function.Body == nil {
				continue
			}
			// These are the process owners, including the faulted-recovery
			// branch that waits for a signal instead of entering normal serve.
			switch function.Name.Name {
			case "main", "runVolume", "waitFaultedDurableRecovery", "durableOpenFatalExit":
			default:
				continue
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				if literal, ok := node.(*ast.FuncLit); ok && literal != nil {
					return false // callback return values are not process exits
				}
				if ret, ok := node.(*ast.ReturnStmt); ok && len(ret.Results) > 0 {
					if number, ok := ret.Results[0].(*ast.BasicLit); ok && number.Kind == token.INT {
						value, _ := strconv.Atoi(number.Value)
						if value != 0 {
							registered := false
							if len(ret.Results) == 2 {
								if reason, ok := ret.Results[1].(*ast.BasicLit); ok {
									name, _ := strconv.Unquote(reason.Value)
									code, ok := holderExitReasons[name]
									registered = ok && code == value
								}
							}
							if !registered {
								t.Errorf("%s: bare process status %d has no registry reason", fset.Position(ret.Pos()), value)
							}
						}
					}
				}
				if call, ok := node.(*ast.CallExpr); ok {
					if selector, ok := call.Fun.(*ast.SelectorExpr); ok && selector.Sel.Name == "Exit" {
						if owner, ok := selector.X.(*ast.Ident); ok && owner.Name == "os" && len(call.Args) == 1 {
							if _, bare := call.Args[0].(*ast.BasicLit); bare {
								t.Errorf("%s: direct process exit has no registry reason", fset.Position(call.Pos()))
							}
						}
					}
				}
				return true
			})
		}
	}
}

func sourceForExitCensus(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
