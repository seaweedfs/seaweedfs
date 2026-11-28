package storage

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// dirtyMapInsertSites parses src and returns, for every call of
// <x>.dm.put / putAt / putAtIfNewer, "file func method noted|unnoted". A put
// or putAt is noted when one of the next two statements of the same block
// calls noteChunkMutation.
func dirtyMapInsertSites(t *testing.T, file, src string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), file, src, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	insert := func(s ast.Stmt) string {
		es, ok := s.(*ast.ExprStmt)
		if !ok {
			return ""
		}
		call, ok := es.X.(*ast.CallExpr)
		if !ok {
			return ""
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return ""
		}
		recv, ok := sel.X.(*ast.SelectorExpr)
		if !ok || recv.Sel.Name != "dm" {
			return ""
		}
		switch sel.Sel.Name {
		case "put", "putAt", "putAtIfNewer":
			return sel.Sel.Name
		}
		return ""
	}
	notes := func(s ast.Stmt) bool {
		found := false
		ast.Inspect(s, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "noteChunkMutation" {
				found = true
			}
			return !found
		})
		return found
	}
	var sites []string
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		counted := map[ast.Stmt]bool{}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			blk, ok := n.(*ast.BlockStmt)
			if !ok {
				return true
			}
			for i, s := range blk.List {
				m := insert(s)
				if m == "" {
					continue
				}
				counted[s] = true
				state := "unnoted"
				for j := i + 1; j < len(blk.List) && j <= i+2; j++ {
					if notes(blk.List[j]) {
						state = "noted"
					}
				}
				sites = append(sites, fmt.Sprintf("%s %s %s %s", file, fn.Name.Name, m, state))
			}
			return true
		})
		// An insert that is not a statement of a block (inside an
		// expression, a defer, a go statement) is reported unnoted.
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if m := insert(&ast.ExprStmt{X: call}); m != "" {
				inBlock := false
				for s := range counted {
					if s.(*ast.ExprStmt).X == call {
						inBlock = true
					}
				}
				if !inBlock {
					sites = append(sites, fmt.Sprintf("%s %s %s unnoted", file, fn.Name.Name, m))
				}
			}
			return true
		})
	}
	return sites
}

// A chunk compared equal to HEAD (or filled from it) is skipped by the next
// cut only while its chunk version is unchanged; the version moves only in
// noteChunkMutation. So every dirty-map insert of a guest or BASE write must
// note the mutation. The one other insert, putAtIfNewer, is the WAL replay
// (replayRecordV3): at open no chunk layer has marks yet, and the base
// install that replays a received suffix clears every mark before it
// serves. The census parses every production file of the package; the
// controls show it finds an unnoted put, an insert past the window and an
// insert inside an expression.
func TestEveryDirtyMapInsertNotesTheChunkMutation(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var sites []string
	for _, p := range files {
		if strings.HasSuffix(p, "_test.go") {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		sites = append(sites, dirtyMapInsertSites(t, p, string(b))...)
	}
	sort.Strings(sites)
	want := []string{
		"base_install_v3.go applyEntryV3 put noted",
		"walstore.go WriteContext put noted",
		"walstore_v3.go replayRecordV3 putAtIfNewer unnoted",
		"walstore_v3.go writeBatchV3Locked putAt noted",
		"walstore_v3.go writeBatchV3Locked put noted",
	}
	sort.Strings(want)
	if fmt.Sprint(sites) != fmt.Sprint(want) {
		t.Fatalf("dirty-map inserts:\n  %s\nwant:\n  %s", strings.Join(sites, "\n  "), strings.Join(want, "\n  "))
	}

	// The other writers of a chunk's local bytes write the extent directly.
	// Each leaves the marks valid without a version move: the flusher writes
	// bytes a noted insert already carries, a fill writes HEAD's own bytes
	// into an absent chunk, and WriteBase runs only while a BASE install is
	// in progress (no cut runs), whose end moves every chunk's version.
	var extent []string
	for _, p := range files {
		if strings.HasSuffix(p, "_test.go") {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		extent = append(extent, callersOf(t, p, string(b), "writeExtentUnlocked")...)
	}
	sort.Strings(extent)
	wantExtent := []string{
		"base_install_v3.go WriteBase",
		"chunk_layer.go installFetchedBlock",
		"walstore.go writeExtentIfCurrent",
	}
	if fmt.Sprint(extent) != fmt.Sprint(wantExtent) {
		t.Fatalf("extent writers: %v; want %v", extent, wantExtent)
	}

	for name, c := range map[string]struct{ src, want string }{
		"a put with no note": {
			"package storage\nfunc w(s *WALStore) { s.dm.put(1, 2, 3, 4) }\n",
			"x.go w put unnoted",
		},
		"a note three statements later": {
			"package storage\nfunc w(s *WALStore) { s.dm.putAt(1, 2, 0, 3, 4); a(); b(); s.noteChunkMutation(1) }\n",
			"x.go w putAt unnoted",
		},
		"an insert in a defer": {
			"package storage\nfunc w(s *WALStore) { defer s.dm.put(1, 2, 3, 4); s.noteChunkMutation(1) }\n",
			"x.go w put unnoted",
		},
	} {
		if got := dirtyMapInsertSites(t, "x.go", c.src); len(got) != 1 || got[0] != c.want {
			t.Errorf("control %q: census found %v, want [%s]", name, got, c.want)
		}
	}
}

// callersOf returns "file func" for every function in src that calls a
// method or function named name.
func callersOf(t *testing.T, file, src, name string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), file, src, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	var out []string
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			switch x := call.Fun.(type) {
			case *ast.SelectorExpr:
				if x.Sel.Name == name {
					out = append(out, file+" "+fn.Name.Name)
				}
			case *ast.Ident:
				if x.Name == name {
					out = append(out, file+" "+fn.Name.Name)
				}
			}
			return true
		})
	}
	return out
}
