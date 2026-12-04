package volume

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// Split publication permits nonterminal owner changes between guard and CAS.
// Its refinement therefore depends on a closed census of terminal writers:
// success settles a HEAD binding; refusal is a HEAD fact before execution.
func TestSnapshotOperationTerminalWriterEnumeration(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Clean(filepath.Join(filepath.Dir(file), "../../.."))
	seen := map[string]int{}
	for _, dir := range []string{"."} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() && (d.Name() == ".git" || d.Name() == "vendor") {
				return filepath.SkipDir
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			rel = filepath.ToSlash(rel)
			classified := map[token.Pos]bool{}
			for _, decl := range f.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				var execution, deleteCommit, deleteProof token.Pos
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if ok && sel.Sel.Name == "RunDeleteSnapshotWithIntent" {
						deleteCommit = call.Pos()
					}
					if ok && sel.Sel.Name == "DeleteSnapshotAt" {
						deleteProof = call.Pos()
					}
					if ok && sel.Sel.Name == "SnapshotVolume" {
						execution = call.Pos()
					}
					return true
				})
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok || sel.Sel.Name != "AdvanceSnapshotOperation" {
						return true
					}
					classified[sel.Pos()] = true
					if len(call.Args) < 5 {
						t.Errorf("%s: unclassified operation transition", fset.Position(call.Pos()))
						return true
					}
					lit, ok := call.Args[2].(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						t.Errorf("%s: dynamic operation state bypasses terminal census", fset.Position(call.Pos()))
						return true
					}
					state, err := strconv.Unquote(lit.Value)
					if err != nil {
						t.Error(err)
						return true
					}
					if state != "succeeded" && state != "refused" {
						return true
					}
					key := rel + ":" + fn.Name.Name + ":" + state
					seen[key]++
					switch key {
					case "core/frontend/chunkstore/snapshot_operation_guard.go:SettleSnapshotOperationFromHead:succeeded":
					case "core/frontend/chunkstore/catalog_snapshot_delete_intent.go:snapshotDeleteLogicalStep:succeeded":
						if deleteCommit == token.NoPos || deleteProof == token.NoPos || deleteCommit >= deleteProof || deleteProof >= call.Pos() {
							t.Errorf("%s: delete success must follow shared logical commit and fixed-target absence proof", fset.Position(call.Pos()))
						}
						// Fixed-target absence is proved by the shared atomic
						// unlink+intent CAS (or its already-absent HEAD fact).
						// Real catalog controls cover lost publication/settle
						// replies and spare a replacement incarnation.
					case "core/frontend/chunkstore/snapshot_delete_operation.go:refuseInitiallyAbsentDelete:refused":
						code, ok := call.Args[4].(*ast.BasicLit)
						if !ok || code.Value != `"not_found"` {
							t.Errorf("%s: initial-absence delete may only record not_found", fset.Position(call.Pos()))
						}
					case "core/host/volume/chunk_control.go:snapshotOperationAttempt:refused":
						code, ok := call.Args[4].(*ast.BasicLit)
						if !ok || (code.Value != `"snapshot_exists"` && code.Value != `"snapshot_limit"`) || execution == token.NoPos || call.Pos() >= execution {
							t.Errorf("%s: refusal must precede provider execution and name the observed HEAD conflict", fset.Position(call.Pos()))
						}
					default:
						t.Errorf("%s: terminal writer needs a HEAD-coupling proof: %s", fset.Position(call.Pos()), key)
					}
					return true
				})
			}
			ast.Inspect(f, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "AdvanceSnapshotOperation" && !classified[sel.Pos()] {
					t.Errorf("%s: operation transition alias or initializer bypasses terminal census", fset.Position(sel.Pos()))
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	// The attempt refuses two HEAD-observed conflicts before execution: the
	// name taken by another operation, and a HEAD already at the limit.
	want := map[string]int{"core/frontend/chunkstore/catalog_snapshot_delete_intent.go:snapshotDeleteLogicalStep:succeeded": 1, "core/frontend/chunkstore/snapshot_operation_guard.go:SettleSnapshotOperationFromHead:succeeded": 1, "core/host/volume/chunk_control.go:snapshotOperationAttempt:refused": 2, "core/frontend/chunkstore/snapshot_delete_operation.go:refuseInitiallyAbsentDelete:refused": 1}
	for key, n := range want {
		if seen[key] != n {
			t.Fatalf("terminal writer census changed: %s count=%d", key, seen[key])
		}
	}
}
