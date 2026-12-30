package layout

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// headWriters are the calls that write a HEAD, with their argument count
// and the index of their cause argument: the store's three writes, the one
// transition runner, and the transitions a caller gives its census row.
var headWriters = map[string]struct{ args, cause int }{
	"UpdateHead":        {4, 3},
	"CreateHead":        {3, 2},
	"CreateDeletedHead": {3, 2},
	"runTransition":     {4, 2},
	"RunAbort":          {5, 4},
	"RunEndClean":       {5, 4},
	"RunCommit":         {7, 6},
}

// causeForwarders are the only functions that may pass their own cause
// parameter on to a writer. Each is itself in headWriters, so its callers
// are checked in turn. A new forwarder needs a row here and in headWriters.
var causeForwarders = map[string]bool{
	"runTransition": true, "RunAbort": true, "RunEndClean": true, "RunCommit": true,
	// Block 1.2 rule 2: a bound store sends a lost write again with its own cause.
	"resendPending": true,
	// A named data disk's store asks that the disk is mounted, then forwards.
	// By its receiver: no other type's UpdateHead may forward.
	"diskHeadStore.UpdateHead": true,
}

// forwarderKey is the function's name, with its receiver's type when only
// that type's method is in causeForwarders.
func forwarderKey(d *ast.FuncDecl) string {
	if d.Recv != nil && len(d.Recv.List) == 1 {
		x := d.Recv.List[0].Type
		if star, ok := x.(*ast.StarExpr); ok {
			x = star.X
		}
		if id, ok := x.(*ast.Ident); ok && causeForwarders[id.Name+"."+d.Name.Name] {
			return id.Name + "." + d.Name.Name
		}
	}
	return d.Name.Name
}

// censusScan is what the scan of a set of files found: the census causes
// used, each with the writes that name it, and the writes it refuses.
type censusScan struct {
	used map[HeadWriteCause][]string
	bad  []string
}

// scanCensus checks every HEAD write in the files (function bodies and
// package-level initializers):
//   - a writer is only called, never referenced as a value (a method value
//     or expression would let an alias write without this scan seeing it);
//   - a call has the writer's argument count;
//   - its cause is a census constant, or the forwarded cause parameter of
//     one of causeForwarders, never assigned or redeclared in that function.
func scanCensus(fset *token.FileSet, files map[string]*ast.File) censusScan {
	r := censusScan{used: map[HeadWriteCause][]string{}}
	pos := func(file string, n ast.Node) string {
		return file + ":" + strconv.Itoa(fset.Position(n.Pos()).Line)
	}
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, file := range names {
		f := files[file]
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Body == nil {
					continue
				}
				forwarder := ""
				if causeForwarders[forwarderKey(d)] && hasCauseParam(d) {
					forwarder = d.Name.Name
					if why := causeRebound(d.Body); why != "" {
						r.bad = append(r.bad, pos(file, d)+" "+d.Name.Name+": the forwarded cause is "+why)
						forwarder = ""
					}
				}
				r.check(file, d.Body, forwarder, pos)
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					if vs, ok := spec.(*ast.ValueSpec); ok {
						for _, v := range vs.Values {
							r.check(file, v, "", pos)
						}
					}
				}
			}
		}
	}
	return r
}

// check inspects one body or initializer; forwarder names the function it
// is in when that function may forward its cause parameter.
func (r *censusScan) check(file string, root ast.Node, forwarder string, pos func(string, ast.Node) string) {
	called := map[ast.Node]bool{}
	ast.Inspect(root, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			called[call.Fun] = true
		}
		return true
	})
	ast.Inspect(root, func(n ast.Node) bool {
		switch e := n.(type) {
		case *ast.SelectorExpr, *ast.Ident:
			name := calleeName(e.(ast.Expr))
			if _, writer := headWriters[name]; writer && !called[e] {
				if sel, ok := e.(*ast.SelectorExpr); ok && called[sel] {
					return true
				}
				if id, ok := e.(*ast.Ident); ok && isSelectorPart(root, id) {
					return true // the Sel of a called selector, seen above
				}
				r.bad = append(r.bad, pos(file, e)+" "+name+": a HEAD writer referenced as a value (an alias the scan cannot follow)")
			}
		case *ast.CallExpr:
			name := calleeName(e.Fun)
			w, writer := headWriters[name]
			if !writer {
				return true
			}
			at := pos(file, e)
			if len(e.Args) != w.args {
				r.bad = append(r.bad, at+" "+name+": "+strconv.Itoa(len(e.Args))+" arguments, not the writer's "+strconv.Itoa(w.args))
				return true
			}
			switch arg := e.Args[w.cause].(type) {
			case *ast.Ident:
				if arg.Name == "cause" && forwarder != "" {
					return true
				}
				if c, ok := causeByName[arg.Name]; ok {
					r.used[c] = append(r.used[c], at)
					return true
				}
			case *ast.SelectorExpr:
				if c, ok := causeByName[arg.Sel.Name]; ok {
					r.used[c] = append(r.used[c], at)
					return true
				}
			}
			r.bad = append(r.bad, at+" "+name+": the cause is not a census constant or a forwarded cause")
		}
		return true
	})
}

// isSelectorPart reports whether id is the Sel of a selector in root (its
// use is judged on the selector).
func isSelectorPart(root ast.Node, id *ast.Ident) bool {
	found := false
	ast.Inspect(root, func(n ast.Node) bool {
		if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel == id {
			found = true
		}
		return !found
	})
	return found
}

// causeRebound says how a forwarder's cause stops being its parameter: an
// assignment to it, or a declaration of another cause in its body.
func causeRebound(body *ast.BlockStmt) string {
	why := ""
	ast.Inspect(body, func(n ast.Node) bool {
		switch s := n.(type) {
		case *ast.AssignStmt:
			for _, l := range s.Lhs {
				if id, ok := l.(*ast.Ident); ok && id.Name == "cause" {
					if s.Tok == token.DEFINE {
						why = "redeclared"
					} else {
						why = "reassigned"
					}
				}
			}
		case *ast.ValueSpec:
			for _, id := range s.Names {
				if id.Name == "cause" {
					why = "redeclared"
				}
			}
		case *ast.FuncLit:
			for _, f := range s.Type.Params.List {
				for _, id := range f.Names {
					if id.Name == "cause" {
						why = "shadowed by a closure parameter"
					}
				}
			}
		}
		return why == ""
	})
	return why
}

// causeByName maps each census constant's name to its value.
var causeByName = map[string]HeadWriteCause{
	"CauseSnapshotDeleteIntent": CauseSnapshotDeleteIntent,
	"CauseListPublish":          CauseListPublish, "CauseListAdvance": CauseListAdvance,
	"CauseCreate": CauseCreate, "CauseClaim": CauseClaim, "CauseStartRestart": CauseStartRestart, "CauseRecover": CauseRecover,
	"CauseSessionBegin":    CauseSessionBegin,
	"CauseSessionRollback": CauseSessionRollback, "CauseCommit": CauseCommit,
	"CauseSnapshotUnchanged": CauseSnapshotUnchanged, "CauseStopAbort": CauseStopAbort,
	"CauseCleanBegin": CauseCleanBegin, "CauseCleanEnd": CauseCleanEnd, "CauseSnapshotRetire": CauseSnapshotRetire,
	"CauseSnapshotDelete": CauseSnapshotDelete, "CauseDependentAdd": CauseDependentAdd,
	"CauseDeleteMarking": CauseDeleteMarking, "CauseDeleteDone": CauseDeleteDone,
	"CauseDependentRelease": CauseDependentRelease, "CauseTombstone": CauseTombstone, "CausePublish": CausePublish,
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the test")
		}
		dir = parent
	}
}

// TestEveryHeadWriteIsACensusRow: every production HEAD write (in core and
// cmd, function bodies and package initializers) names a census constant or
// is a census forwarder passing its unchanged cause on; no writer is
// referenced as a value; and every census row has at least one writer.
//
// What it does not prove: that each write names the RIGHT row (a valid
// cause swapped for another valid one that is used elsewhere passes), or
// what a row may change. HeadWriteCause is a string type: a call needs an
// argument, but an arbitrary value compiles; the store's Known check is the
// runtime fallback.
func TestEveryHeadWriteIsACensusRow(t *testing.T) {
	root := repoRoot(t)
	fset := token.NewFileSet()
	files := map[string]*ast.File{}
	for _, top := range []string{"core", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || strings.HasSuffix(path, ".pb.go") {
				return nil
			}
			f, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			files[filepath.ToSlash(rel)] = f
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	r := scanCensus(fset, files)
	for _, b := range r.bad {
		t.Error(b)
	}
	known := map[HeadWriteCause]bool{}
	for _, c := range HeadWriteCauses {
		known[c] = true
		if len(r.used[c]) == 0 {
			t.Errorf("census row %q has no writer", c)
		}
	}
	var rows []string
	for c, at := range r.used {
		if !known[c] {
			t.Errorf("cause %q at %v is not a census row", c, at)
		}
		sort.Strings(at)
		rows = append(rows, string(c)+": "+strings.Join(at, ", "))
	}
	sort.Strings(rows)
	t.Logf("HEAD writers by census row:\n%s", strings.Join(rows, "\n"))
}

// Negative controls: each way of writing a HEAD outside the census is
// refused by the scan, and the plain form passes.
func TestTheCensusScanRefusesEachEscape(t *testing.T) {
	const head = "package p\n\nfunc run(ctx, st, h, me interface{}) {}\n"
	for _, tc := range []struct {
		name, src, want string
	}{
		{"constant cause (control)", `func f() { st.UpdateHead(ctx, 1, h, CauseCommit) }`, ""},
		{"made-up cause", `func f() { st.UpdateHead(ctx, 1, h, HeadWriteCause("x")) }`, "not a census constant"},
		{"write in a package initializer", `var _ = st.UpdateHead(ctx, 1, h, HeadWriteCause("x"))`, "not a census constant"},
		{"method-value alias", `var w = st.UpdateHead`, "referenced as a value"},
		{"method-expression alias in a body", `func f() { w := (*S).CreateHead; _ = w }`, "referenced as a value"},
		{"unchecked forwarder", `func helper(cause HeadWriteCause) { st.UpdateHead(ctx, 1, h, cause) }`, "not a census constant or a forwarded cause"},
		{"forwarder reassigns its cause", `func RunAbort(ctx, st, me, s interface{}, cause HeadWriteCause) { cause = "x"; runTransition(ctx, st, cause, nil) }`, "reassigned"},
		{"forwarder redeclares its cause", `func RunEndClean(ctx, st, me, s interface{}, cause HeadWriteCause) { if true { cause := HeadWriteCause("x"); runTransition(ctx, st, cause, nil) } }`, "redeclared"},
		{"another type's method forwards its cause", `func (s otherStore) UpdateHead(ctx, g, h interface{}, cause HeadWriteCause) { s.st.UpdateHead(ctx, g, h, cause) }`, "not a census constant or a forwarded cause"},
		{"the data disk's store changes the cause", `func (s diskHeadStore) UpdateHead(ctx, g, h interface{}, cause HeadWriteCause) { cause = "x"; s.st.UpdateHead(ctx, g, h, cause) }`, "reassigned"},
		{"the data disk's store forwards its cause (control)", `func (s diskHeadStore) UpdateHead(ctx, g, h interface{}, cause HeadWriteCause) { s.st.UpdateHead(ctx, g, h, cause) }`, ""},
		{"wrong argument count", `func f() { st.UpdateHead(ctx, 1, h) }`, "arguments, not the writer's"},
		{"forwarder passing its cause (control)", `func RunAbort(ctx, st, me, s interface{}, cause HeadWriteCause) { runTransition(ctx, st, cause, nil) }`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, "x.go", head+tc.src+"\n", 0)
			if err != nil {
				t.Fatal(err)
			}
			r := scanCensus(fset, map[string]*ast.File{"x.go": f})
			got := strings.Join(r.bad, "\n")
			if tc.want == "" && got != "" {
				t.Fatalf("refused a census write: %s", got)
			}
			if tc.want != "" && !strings.Contains(got, tc.want) {
				t.Fatalf("not refused as %q; scan said %q", tc.want, got)
			}
		})
	}
}

// Every census value has a constant name, and only those.
func TestTheCensusNamesEveryCause(t *testing.T) {
	if len(causeByName) != len(HeadWriteCauses) {
		t.Fatalf("%d constant names for %d census rows", len(causeByName), len(HeadWriteCauses))
	}
	seen := map[HeadWriteCause]bool{}
	for _, c := range causeByName {
		seen[c] = true
	}
	for _, c := range HeadWriteCauses {
		if !seen[c] || !c.Known() {
			t.Errorf("census row %q has no constant name, or is not Known", c)
		}
	}
	if HeadWriteCause("made-up").Known() {
		t.Error("a cause outside the census is Known")
	}
}

func hasCauseParam(fn *ast.FuncDecl) bool {
	for _, f := range fn.Type.Params.List {
		for _, n := range f.Names {
			if n.Name == "cause" {
				return true
			}
		}
	}
	return false
}

func calleeName(e ast.Expr) string {
	switch f := e.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.SelectorExpr:
		return f.Sel.Name
	case *ast.ParenExpr:
		return calleeName(f.X)
	}
	return ""
}
