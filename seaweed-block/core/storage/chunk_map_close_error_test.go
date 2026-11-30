package storage

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strconv"
	"testing"
)

func TestChunkMapValidationKeepsTheCloseFailure(t *testing.T) {
	// Pin the real failure exits, then exercise cleanup errors using an actual
	// owner. This does not inject through the opener or alter production I/O.
	for _, site := range []struct{ file, function, cause, owner string }{
		{"chunk_lsn_map_v3.go", "openChunkLSNMapV3Progress", "e", "f"},
		{"chunk_map_publication_v3.go", "openDescriptorMapV3Progress", "err", "m"},
	} {
		file, err := parser.ParseFile(token.NewFileSet(), site.file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Name.Name != site.function {
				continue
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				ret, ok := node.(*ast.ReturnStmt)
				if !ok || len(ret.Results) != 3 {
					return true
				}
				join, ok := ret.Results[2].(*ast.CallExpr)
				if !ok || len(join.Args) != 2 || !closeErrorSelector(join.Fun, "errors", "Join") {
					return true
				}
				cause, ok := join.Args[0].(*ast.Ident)
				cleanup, call := join.Args[1].(*ast.CallExpr)
				if ok && cause.Name == site.cause && call && len(cleanup.Args) == 0 && closeErrorSelector(cleanup.Fun, site.owner, "Close") {
					found = true
				}
				return true
			})
		}
		if !found {
			t.Fatalf("validation/Close join missing at %s", site.function)
		}
	}
	for _, failClose := range []bool{false, true} {
		t.Run(strconv.FormatBool(failClose), func(t *testing.T) {
			s, path := newMappedCheckpointStoreV3(t)
			d := s.v3.pub.current()
			crashStore(t, s)
			m, _, err := openDescriptorMapV3(path+".chunkmap", d, nil)
			if err != nil {
				t.Fatal(err)
			}
			owner := m.fd
			t.Cleanup(func() { m.Close() })
			if failClose {
				// Close via the actual owner. Its tracked second Close safely
				// returns os.ErrClosed without touching a reused fd number.
				if err := owner.Close(); err != nil {
					t.Fatal(err)
				}
			}
			cleanup := m.Close()
			err = errors.Join(ErrMapInvalid, cleanup)
			if errors.Is(cleanup, os.ErrClosed) != failClose || !errors.Is(err, ErrMapInvalid) || errors.Is(err, os.ErrClosed) != failClose {
				t.Fatalf("close fault=%v: cleanup=%v joined=%v", failClose, cleanup, err)
			}
			if err := owner.Close(); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("cleanup did not release its owner: %v", err)
			}
			if mapIntegrityFailureOnly(err) == failClose {
				t.Fatalf("close fault=%v: wrong integrity-only classification: %v", failClose, err)
			}
		})
	}
}

func closeErrorSelector(expr ast.Expr, owner, method string) bool {
	selector, ok := expr.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != method {
		return false
	}
	ident, ok := selector.X.(*ast.Ident)
	return ok && ident.Name == owner
}
