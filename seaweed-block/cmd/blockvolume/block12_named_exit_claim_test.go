package main

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// FOR A NAMED VOLUME, EXIT 0 IS A CLAIM, NOT A DEFAULT:
// 0 means every acknowledged write is covered by the record. The
// exit has ONE DECISION POINT (processExit.choose), written once; there a
// named process's status 0 stands only for one of two claims: the stop's
// final cut was confirmed (stop_covered), or a detach's seal was confirmed
// (named_detached). Every other end is nonzero: what was decided if it is
// nonzero, else 75.
func TestForANamedVolumeExitZeroIsAClaim(t *testing.T) {
	named := flags{namedVolume: "n", volumeID: "n"}
	for reason, want := range map[string]int{
		"stop_covered": 0, "named_detached": 0,
		"signal": exitWorkspaceRetry, "completed": exitWorkspaceRetry, "released": exitWorkspaceRetry, "": exitWorkspaceRetry,
	} {
		code := superviseProcessFor(context.Background(), named, func(e *processExit) int {
			e.choose(workspaceExit{reason: reason})
			return 0
		})
		if code != want {
			t.Errorf("a named process that decided status 0 by %q exited %d; want %d", reason, code, want)
		}
	}
	if out := namedStopExit(durable.StopCutCovered, nil); out.code != 0 || out.reason != "stop_covered" {
		t.Errorf("the stop's covered verdict is exit %d %q; want 0 stop_covered", out.code, out.reason)
	}
	for _, reason := range []string{"stop_covered", "named_detached"} {
		if code, ok := holderExitReasons[reason]; !ok || code != 0 {
			t.Errorf("the claim %q is registered %t with status %d; want 0", reason, ok, code)
		}
	}
	// An unnamed process is as it was.
	if code := superviseProcessFor(context.Background(), flags{volumeID: "v"}, func(e *processExit) int {
		e.choose(workspaceExit{reason: "released"})
		return 0
	}); code != 0 {
		t.Errorf("an unnamed process that decided status 0 exited %d; want 0 as before", code)
	}
}

// THE CENSUS: each of the two claims is produced by exactly ONE exit literal
// in this package's product code, in the function that has just seen its
// confirmation. A second producer fails this test.
func TestANamedZeroExitIsProducedAtOnePlaceEach(t *testing.T) {
	want := map[string]string{"stop_covered": "namedStopExit", "named_detached": "namedDetachedExit"}
	got := map[string][]string{}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			ast.Inspect(fn, func(n ast.Node) bool {
				lit, ok := n.(*ast.CompositeLit)
				if !ok {
					return true
				}
				if id, ok := lit.Type.(*ast.Ident); !ok || id.Name != "workspaceExit" {
					return true
				}
				for _, el := range lit.Elts {
					kv, ok := el.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					key, _ := kv.Key.(*ast.Ident)
					val, _ := kv.Value.(*ast.BasicLit)
					if key == nil || key.Name != "reason" || val == nil {
						continue
					}
					if reason, err := strconv.Unquote(val.Value); err == nil {
						if _, claim := want[reason]; claim {
							got[reason] = append(got[reason], fn.Name.Name)
						}
					}
				}
				return true
			})
		}
	}
	for reason, fn := range want {
		if len(got[reason]) != 1 || got[reason][0] != fn {
			t.Errorf("the claim %q is produced in %v; want exactly once, in %s", reason, got[reason], fn)
		}
	}
}
