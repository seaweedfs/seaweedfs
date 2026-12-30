package storage

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// dirtyMapInsertSites parses src and returns, for every call of
// <x>.dm.put / putAt / putAtIfNewer, "file func method noted|unnoted". A put
// or putAt is noted when one of the next two statements of the same block
// is the call <x>.noteChunkMutation(<lba>, <lsn>) itself, on the insert's receiver
// <x> and with the insert's first argument <lba>: not a method value, not a
// call inside a condition or a defer, not a note of another receiver or LBA.
func dirtyMapInsertSites(t *testing.T, file, src string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), file, src, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	// insert reports the method, the receiver of dm and the first argument
	// of a dirty-map insert statement.
	insert := func(s ast.Stmt) (method, owner, lba string) {
		es, ok := s.(*ast.ExprStmt)
		if !ok {
			return "", "", ""
		}
		call, ok := es.X.(*ast.CallExpr)
		if !ok {
			return "", "", ""
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return "", "", ""
		}
		recv, ok := sel.X.(*ast.SelectorExpr)
		if !ok || recv.Sel.Name != "dm" {
			return "", "", ""
		}
		switch sel.Sel.Name {
		case "put", "putAt", "putAtIfNewer":
			if len(call.Args) == 0 {
				return sel.Sel.Name, types.ExprString(recv.X), ""
			}
			return sel.Sel.Name, types.ExprString(recv.X), types.ExprString(call.Args[0])
		}
		return "", "", ""
	}
	// notes reports whether s is the statement owner.noteChunkMutation(lba, lsn).
	notes := func(s ast.Stmt, owner, lba string) bool {
		es, ok := s.(*ast.ExprStmt)
		if !ok {
			return false
		}
		call, ok := es.X.(*ast.CallExpr)
		if !ok || len(call.Args) != 2 { // (lba, lsn)
			return false
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		return ok && sel.Sel.Name == "noteChunkMutation" &&
			types.ExprString(sel.X) == owner && types.ExprString(call.Args[0]) == lba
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
				m, owner, lba := insert(s)
				if m == "" {
					continue
				}
				counted[s] = true
				state := "unnoted"
				for j := i + 1; j < len(blk.List) && j <= i+2; j++ {
					if notes(blk.List[j], owner, lba) {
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
			if m, _, _ := insert(&ast.ExprStmt{X: call}); m != "" {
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
// note the mutation of its own LBA. The one other insert, putAtIfNewer, is
// the WAL replay (replayRecordV3), whose callers defer noteChunkRecovery:
// every chunk's version moves. The census parses every production file of
// the package; the controls show what it refuses.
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
		"walstore.go writeCaptured put noted",
		"walstore_v3.go replayRecordV3 putAtIfNewer unnoted",
		"walstore_v3.go writeBatchV3Locked putAt noted",
		"walstore_v3.go writeBatchV3Locked put noted",
	}
	sort.Strings(want)
	if fmt.Sprint(sites) != fmt.Sprint(want) {
		t.Fatalf("dirty-map inserts:\n  %s\nwant:\n  %s", strings.Join(sites, "\n  "), strings.Join(want, "\n  "))
	}

	// The WAL replay inserts without a per-chunk note: each caller of
	// replayRecordV3 must defer noteChunkRecovery (every chunk's version
	// moves), itself or in every function that calls it.
	var replay []string
	srcs := map[string]string{}
	for _, p := range files {
		if strings.HasSuffix(p, "_test.go") {
			continue
		}
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		srcs[p] = string(b)
	}
	replay = replayCallersNoted(t, srcs)
	wantReplay := []string{
		"base_install_v3.go resumeBaseInstallV3 noted",
		"walstore_v3.go recoverV3 noted by RecoverContext",
	}
	if fmt.Sprint(replay) != fmt.Sprint(wantReplay) {
		t.Fatalf("replay callers: %v; want %v", replay, wantReplay)
	}
	for name, c := range map[string]struct{ src, want string }{
		"a replay caller without the deferred note": {
			"package storage\nfunc (s *WALStore) r() { s.replayRecordV3(x, 0, 0) }\n",
			"x.go r unnoted",
		},
		"a note that is not deferred": {
			"package storage\nfunc (s *WALStore) r() { s.noteChunkRecovery(); s.replayRecordV3(x, 0, 0) }\n",
			"x.go r unnoted",
		},
		"a caller whose own caller does not defer it": {
			"package storage\nfunc (s *WALStore) r() { s.replayRecordV3(x, 0, 0) }\nfunc (s *WALStore) R() { s.r() }\n",
			"x.go r unnoted",
		},
	} {
		if got := replayCallersNoted(t, map[string]string{"x.go": c.src}); len(got) != 1 || got[0] != c.want {
			t.Errorf("replay control %q: found %v, want [%s]", name, got, c.want)
		}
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
		"space_back.go landZeroPiece",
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
			"package storage\nfunc w(s *WALStore) { s.dm.putAt(1, 2, 0, 3, 4); a(); b(); s.noteChunkMutation(1, 3) }\n",
			"x.go w putAt unnoted",
		},
		"an insert in a defer": {
			"package storage\nfunc w(s *WALStore) { defer s.dm.put(1, 2, 3, 4); s.noteChunkMutation(1, 3) }\n",
			"x.go w put unnoted",
		},
		"a method value, not a call": {
			"package storage\nfunc w(s *WALStore) { s.dm.put(1, 2, 3, 4); _ = s.noteChunkMutation }\n",
			"x.go w put unnoted",
		},
		"a note inside a condition": {
			"package storage\nfunc w(s *WALStore) { s.dm.put(1, 2, 3, 4); if false { s.noteChunkMutation(1, 3) } }\n",
			"x.go w put unnoted",
		},
		"a deferred note": {
			"package storage\nfunc w(s *WALStore) { s.dm.put(1, 2, 3, 4); defer s.noteChunkMutation(1, 3) }\n",
			"x.go w put unnoted",
		},
		"a note on another store": {
			"package storage\nfunc w(s, o *WALStore) { s.dm.put(1, 2, 3, 4); o.noteChunkMutation(1, 3) }\n",
			"x.go w put unnoted",
		},
		"a note of another LBA": {
			"package storage\nfunc w(s *WALStore, a, b uint64) { s.dm.put(a, 2, 3, 4); s.noteChunkMutation(b, 3) }\n",
			"x.go w put unnoted",
		},
		"the matching note after one other statement": {
			"package storage\nfunc w(s *WALStore, a uint64) { s.dm.put(uint64(a), 2, 3, 4); x(); s.noteChunkMutation(uint64(a), 3) }\n",
			"x.go w put noted",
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

// replayCallersNoted returns "file func noted", "file func noted by
// Caller[,Caller]" or "file func unnoted" for every function that calls
// replayRecordV3: noted when it defers noteChunkRecovery, noted by its
// callers when it has callers and each of them does.
func replayCallersNoted(t *testing.T, srcs map[string]string) []string {
	t.Helper()
	type fnInfo struct {
		file   string
		name   string
		defers bool
		calls  map[string]bool
	}
	var fns []*fnInfo // every function, also two of one name on different types
	for file, src := range srcs {
		f, err := parser.ParseFile(token.NewFileSet(), file, src, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			info := &fnInfo{file: file, name: fn.Name.Name, calls: map[string]bool{}}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if ds, ok := n.(*ast.DeferStmt); ok {
					if sel, ok := ds.Call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "noteChunkRecovery" {
						info.defers = true
					}
				}
				if call, ok := n.(*ast.CallExpr); ok {
					switch x := call.Fun.(type) {
					case *ast.SelectorExpr:
						info.calls[x.Sel.Name] = true
					case *ast.Ident:
						info.calls[x.Name] = true
					}
				}
				return true
			})
			fns = append(fns, info)
		}
	}
	var out []string
	for _, info := range fns {
		name := info.name
		if !info.calls["replayRecordV3"] {
			continue
		}
		state := "unnoted"
		if info.defers {
			state = "noted"
		} else {
			var callers []string
			all := true
			for _, c := range fns {
				if c.calls[name] {
					callers = append(callers, c.name)
					all = all && c.defers
				}
			}
			sort.Strings(callers)
			if len(callers) > 0 && all {
				state = "noted by " + strings.Join(callers, ",")
			}
		}
		out = append(out, info.file+" "+name+" "+state)
	}
	sort.Strings(out)
	return out
}
