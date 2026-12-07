package main

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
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
							t.Errorf("%s: bare process status %d has no registry reason", fset.Position(ret.Pos()), value)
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
