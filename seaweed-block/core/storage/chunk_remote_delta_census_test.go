package storage

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// Every remote in this package, a test's included, that implements the full
// commit also implements the commit by change: a type with a CASHead method
// has CASHeadDelta, and one with CheckCommit has CheckCommitDelta. A wrapper
// that hooks only CASHead (a crash stage, a delay, a fault) is bypassed by a
// layer that commits by change: its embedded remote's CASHeadDelta runs
// without the hook, and the test it serves judges nothing.
func TestEveryRemoteWithAFullCommitHasItsDeltaForm(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	methods := map[string]map[string]bool{} // receiver type -> method names
	for _, name := range files {
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || len(fn.Recv.List) == 0 {
				continue
			}
			typ := fn.Recv.List[0].Type
			if s, ok := typ.(*ast.StarExpr); ok {
				typ = s.X
			}
			id, ok := typ.(*ast.Ident)
			if !ok {
				continue
			}
			if methods[id.Name] == nil {
				methods[id.Name] = map[string]bool{}
			}
			methods[id.Name][fn.Name.Name] = true
		}
	}
	var missing []string
	for typ, m := range methods {
		for full, delta := range map[string]string{"CASHead": "CASHeadDelta", "CheckCommit": "CheckCommitDelta"} {
			if m[full] && !m[delta] {
				missing = append(missing, typ+"."+delta)
			}
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("remotes with a full commit but no commit by change: %s", strings.Join(missing, ", "))
	}
	if !methods["crashRemote"]["CASHeadDelta"] || !methods["fakeChunkRemote"]["CASHeadDelta"] {
		t.Fatal("the census did not see the package's remotes")
	}
}
