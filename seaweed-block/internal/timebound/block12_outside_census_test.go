package timebound

import (
	"crypto/sha256"
	"encoding/hex"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The class outside-model-scope and the record writers are disjoint. A file
// whose every trace row is outside-model-scope, or a function whose registry
// row is, contains no record writer: no census cause (layout.Cause*), no
// record or filer write (CreateHead, UpdateHead, CreateEntry, DeleteEntry and
// the like) and no chunk object put or delete under a volume's id. A file or
// function that has one is text-and-tests or maps to a module action.
//
// The writer sites are found by syntax, not by types, so the set is an
// over-approximation: a Put or Delete call whose first argument is a context
// counts, whatever its receiver. A false hit is a row to reclassify; a miss
// would be a hole, so the scan errs on the side of hits.

// recordWriteMethods are the record and filer writes (layout.Store, the
// filer's conditional entry writes, the volume record).
var recordWriteMethods = map[string]bool{
	"CreateHead": true, "CreateDeletedHead": true, "UpdateHead": true,
	"CreateVolumeRecord": true, "CreateEntry": true, "UpdateEntry": true,
	"DeleteEntry": true, "DeleteOfVolume": true, "DeleteMarked": true,
	"UpdateEntryIfChunks": true,
}

// objectWriteMethods are the conditional writes of a volume's objects
// (layout.ObjectStore): Reuse and Mark rewrite an entry's writer or mark.
// They, Create, Put and Delete count when CALLED with a context first (a
// struct field of the same name is not a write); the distinctive record
// writes count wherever they are named, method values included.
var objectWriteMethods = map[string]bool{"Reuse": true, "Mark": true}

// writerSite is one record-writer call site: its file, its function as the
// registry names it (Recv.Method or Func), its line and what it is.
type writerSite struct {
	file, fn, what string
	line           int
}

// censusCauseNames reads the cause constants of the census from the layout
// package's head_cause.go: every const of type HeadWriteCause.
func censusCauseNames(t *testing.T, root string) map[string]bool {
	t.Helper()
	path := filepath.Join(root, "core/frontend/chunkstore/layout/head_cause.go")
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
	if err != nil {
		t.Fatalf("parse the census causes: %v", err)
	}
	names := map[string]bool{}
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, s := range g.Specs {
			vs := s.(*ast.ValueSpec)
			if id, ok := vs.Type.(*ast.Ident); ok && id.Name == "HeadWriteCause" {
				for _, n := range vs.Names {
					names[n.Name] = true
				}
			}
		}
	}
	if len(names) == 0 {
		t.Fatalf("no HeadWriteCause constant found in %s", path)
	}
	return names
}

// funcName is the registry's name of a function: Recv.Method or Func.
func funcName(fd *ast.FuncDecl) string {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return fd.Name.Name
	}
	typ := fd.Recv.List[0].Type
	if s, ok := typ.(*ast.StarExpr); ok {
		typ = s.X
	}
	if ix, ok := typ.(*ast.IndexExpr); ok {
		typ = ix.X
	}
	if id, ok := typ.(*ast.Ident); ok {
		return id.Name + "." + fd.Name.Name
	}
	return fd.Name.Name
}

// isContextArg reports whether an argument reads as a context: an identifier
// named like ctx, or a call into package context.
func isContextArg(e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.Ident:
		return strings.Contains(strings.ToLower(x.Name), "ctx")
	case *ast.CallExpr:
		if sel, ok := x.Fun.(*ast.SelectorExpr); ok {
			if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "context" {
				return true
			}
		}
	}
	return false
}

// writerSitesIn finds the record-writer sites of one Go source.
func writerSitesIn(rel string, src []byte, causes map[string]bool) ([]writerSite, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, rel, src, 0)
	if err != nil {
		return nil, err
	}
	var out []writerSite
	for _, d := range f.Decls {
		fd, ok := d.(*ast.FuncDecl)
		if !ok || fd.Body == nil {
			continue
		}
		fn := funcName(fd)
		// A cause compared (==, !=) or matched in a switch case decides
		// nothing about which write is made: that LEAF is not a site. Only the
		// cause name itself is skipped, never a whole operand: in
		// 'st.UpdateHead(ctx, g, h, cause) != nil' the write is still a site.
		isCause := func(e ast.Expr) bool {
			switch v := e.(type) {
			case *ast.Ident:
				return causes[v.Name]
			case *ast.SelectorExpr:
				return causes[v.Sel.Name]
			}
			return false
		}
		compared := map[ast.Node]bool{}
		ast.Inspect(fd.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.BinaryExpr:
				if x.Op == token.EQL || x.Op == token.NEQ {
					for _, e := range []ast.Expr{x.X, x.Y} {
						if isCause(e) {
							compared[e] = true
						}
					}
				}
			case *ast.CaseClause:
				for _, e := range x.List {
					if isCause(e) {
						compared[e] = true
					}
				}
			}
			return true
		})
		ast.Inspect(fd.Body, func(n ast.Node) bool {
			if compared[n] {
				return false
			}
			switch x := n.(type) {
			case *ast.SelectorExpr:
				if causes[x.Sel.Name] {
					out = append(out, writerSite{rel, fn, "census cause " + x.Sel.Name, fset.Position(x.Pos()).Line})
					return false
				}
				// A writer method named, called or not: a method value
				// (f := st.UpdateHead) is a writer site where it is taken.
				if recordWriteMethods[x.Sel.Name] {
					out = append(out, writerSite{rel, fn, "record write " + x.Sel.Name, fset.Position(x.Pos()).Line})
				}
			case *ast.Ident:
				if causes[x.Name] {
					out = append(out, writerSite{rel, fn, "census cause " + x.Name, fset.Position(x.Pos()).Line})
				}
			case *ast.CallExpr:
				sel, ok := x.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				name := sel.Sel.Name
				if (name == "Put" || name == "Delete") && len(x.Args) >= 2 && isContextArg(x.Args[0]) {
					out = append(out, writerSite{rel, fn, "object " + name, fset.Position(x.Pos()).Line})
				} else if objectWriteMethods[name] && len(x.Args) >= 3 && isContextArg(x.Args[0]) {
					out = append(out, writerSite{rel, fn, "object " + name, fset.Position(x.Pos()).Line})
				} else if name == "Create" && len(x.Args) >= 3 && isContextArg(x.Args[0]) {
					// ObjectStore.Create: an exclusive entry create under the
					// volume's id, with a session as its writer.
					out = append(out, writerSite{rel, fn, "object Create", fset.Position(x.Pos()).Line})
				}
			}
			return true
		})
	}
	// A cause named by a selector is also an Ident (its Sel): count it once.
	seen := map[writerSite]bool{}
	uniq := out[:0]
	for _, s := range out {
		if !seen[s] {
			seen[s] = true
			uniq = append(uniq, s)
		}
	}
	return uniq, nil
}

// outsideLabels reads which scope files are outside-model-scope as a whole
// (every trace row of the file says so) and which (file, function) pairs are
// (their registry row says so).
func outsideLabels(trace, registry string, scope map[string]bool) (files map[string]bool, funcs map[[2]string]bool) {
	rows := map[string][]string{}
	for _, l := range strings.Split(trace, "\n") {
		if l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		f := strings.SplitN(l, "\t", 2)
		if len(f) == 2 && scope[f[0]] {
			rows[f[0]] = append(rows[f[0]], f[1])
		}
	}
	files = map[string]bool{}
	for file, cells := range rows {
		all := true
		for _, c := range cells {
			if !strings.HasPrefix(c, "NONE: outside-model-scope") {
				all = false
			}
		}
		files[file] = all
	}
	funcs = map[[2]string]bool{}
	for _, l := range strings.Split(registry, "\n") {
		f := strings.Split(l, "\t")
		if len(f) >= 6 && scope[f[0]] && strings.HasPrefix(f[5], "NONE: outside-model-scope") {
			funcs[[2]string{f[0], f[1]}] = true
		}
	}
	return files, funcs
}

// checkOutsideHasNoWriter returns one problem per writer site inside an
// outside-labelled file or function, with the counts checked.
func checkOutsideHasNoWriter(sites []writerSite, files map[string]bool, funcs map[[2]string]bool) (problems []string) {
	for _, s := range sites {
		switch {
		case files[s.file]:
			problems = append(problems, s.file+":"+lineText(s.line)+" ("+s.fn+"): "+s.what+" in a file whose every trace row is outside-model-scope")
		case funcs[[2]string{s.file, s.fn}]:
			problems = append(problems, s.file+":"+lineText(s.line)+" ("+s.fn+"): "+s.what+" in a function whose registry row is outside-model-scope")
		}
	}
	sort.Strings(problems)
	return problems
}

func lineText(n int) string {
	if n == 0 {
		return "-"
	}
	return itoa(n)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

// The control: a census site moved into an outside file is red, a record write
// in an outside function is red, an object put is red, and the same sources
// with honest labels are green.
func TestBlock12OutsideScopeCheckCatchesAWriter(t *testing.T) {
	causes := map[string]bool{"CauseClaim": true}
	src := []byte(`package p
func moved(ctx context.Context, st Store) { _ = st.UpdateHead(ctx, 1, h, layout.CauseClaim) }
func (s *saver) upload(ctx context.Context) { _ = s.remote.Put(ctx, "k", nil) }
func (s *saver) budget() { m.Delete("k") }
func viaValue(ctx context.Context, st Store) { f := st.UpdateHead; _ = f(ctx, 1, h, c) }
func session(ctx context.Context, os ObjectStore) { _ = os.Create(ctx, "m/1", nil, "s-1") }
func compares(c layout.HeadWriteCause) bool { return c != layout.CauseClaim }
func checked(ctx context.Context, st Store) bool { return st.UpdateHead(ctx, 1, h, c) != nil }
`)
	sites, err := writerSitesIn("core/x/moved.go", src, causes)
	if err != nil {
		t.Fatal(err)
	}
	byFn := map[string]int{}
	for _, s := range sites {
		byFn[s.fn]++
	}
	if len(byFn) != 5 || byFn["moved"] < 2 || byFn["saver.upload"] != 1 || byFn["viaValue"] != 1 || byFn["session"] != 1 || byFn["saver.budget"] != 0 || byFn["compares"] != 0 || byFn["checked"] != 1 {
		t.Fatalf("sites %v; want the cause and the record write, the object put, the method value and the session create and a write inside a comparison (not the one-argument Delete, not a compared cause leaf)", sites)
	}
	scope := map[string]bool{"core/x/moved.go": true}
	files, funcs := outsideLabels("core/x/moved.go\tNONE: outside-model-scope: local bookkeeping only\n", "", scope)
	if p := checkOutsideHasNoWriter(sites, files, funcs); len(p) != len(sites) {
		t.Fatalf("an outside file with writers: %v; want one problem per site (%d)", p, len(sites))
	}
	files, funcs = outsideLabels("core/x/moved.go\tBlock12.SendTake\ncore/x/moved.go\tNONE: outside-model-scope: the rest\n",
		"core/x/moved.go\tsaver.upload\tcontext.WithTimeout\t1\tper-call\tNONE: outside-model-scope: one upload\tx\n", scope)
	p := checkOutsideHasNoWriter(sites, files, funcs)
	if len(p) != 1 || !strings.Contains(p[0], "saver.upload") {
		t.Fatalf("a mapped file with one outside function: %v; want only saver.upload's put", p)
	}
	files, funcs = outsideLabels("core/x/moved.go\tBlock12.SendTake\n", "", scope)
	if p := checkOutsideHasNoWriter(sites, files, funcs); len(p) != 0 {
		t.Fatalf("honest labels refused: %v", p)
	}
}

// The repository's own trace: no outside-scope file or function holds a
// record writer. With BLOCK12_OUTSIDE_MUTANT=<scope file> that file is
// labelled outside for this run only (the control on the real tree: a file
// holding a census site turns the check red).
func TestBlock12OutsideScopeHoldsNoRecordWriter(t *testing.T) {
	root := repoRoot(t)
	if _, err := os.Stat(filepath.Join(root, ".github/block12-model.sha256")); err != nil {
		t.Skip("the Block12 trace is not installed (no pin file)")
	}
	read := func(rel string) string {
		b, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	scope := map[string]bool{}
	for _, l := range strings.Fields(read(".github/block12-scope.txt")) {
		scope[l] = true
	}
	trace := read(".github/model-code-trace.tsv")
	if m := os.Getenv("BLOCK12_OUTSIDE_MUTANT"); m != "" {
		var kept []string
		for _, l := range strings.Split(trace, "\n") {
			if !strings.HasPrefix(l, m+"\t") {
				kept = append(kept, l)
			}
		}
		trace = strings.Join(kept, "\n") + "\n" + m + "\tNONE: outside-model-scope: mutant label\n"
		t.Logf("MUTANT: %s labelled outside-model-scope for this run", m)
	}
	files, funcs := outsideLabels(trace, read("docs/time-bounds.tsv"), scope)
	causes := censusCauseNames(t, root)
	var sites []writerSite
	outsideFiles, censusSites := 0, 0
	for file := range scope {
		if !strings.HasSuffix(file, ".go") {
			continue
		}
		if files[file] {
			outsideFiles++
		}
		src, err := os.ReadFile(filepath.Join(root, file))
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		s, err := writerSitesIn(file, src, causes)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		sites = append(sites, s...)
	}
	for _, s := range sites {
		if strings.HasPrefix(s.what, "census cause ") {
			censusSites++
		}
	}
	// The call paths: a function of a scope file that reaches a writer through
	// calls inside the module (typed; an interface call reaches every module
	// method that implements it).
	indirect, reached := indirectWriterSites(t, root, scope, causes)
	actions := censusActions(t, root)
	// Every caller of a record write carrier is a counted writer site: it
	// names a census cause, or forwards its caller's.
	for _, p := range headCarrierProblems {
		t.Error(p)
	}
	t.Logf("record write carriers: every caller names a census cause or forwards one (%d problems)", len(headCarrierProblems))
	// A DIRECT CALLER INVENTORY, not a proof that every new write site is
	// red: among the functions that directly call the filer's entry writes,
	// the record is updated only by the one (id, version) conditional write
	// (sendHead's UpdateEntry) and first written by one of the exclusive
	// creates; the others are declared non-record entries. An undeclared
	// direct caller is red. Whole files declared below (the snapshot
	// operation guard and index, the filer client) and a second call inside
	// a listed function are exempt.
	inv := checkEntryWrites(entryWrites)
	inv = append(inv, checkRecordWritesConditional(entryWrites)...)
	inv = append(inv, checkNoRenameNoRecursiveDelete(t, root)...)
	for _, p := range inv {
		t.Error(p)
	}
	t.Logf("record PUT inventory: %d typed filer entry writes, %d undeclared; the record is updated only by sendHead's UpdateEntry (layout_store.go:314) and created only by the three exclusive creates", len(entryWrites), len(inv))
	// The transitions with a variable cause: the causes that can flow in.
	for _, name := range []string{"RunEndClean", "RunCommit", "RunAbort"} {
		in, other := causesInto(name)
		var parts []string
		for c, ats := range in {
			sort.Strings(ats)
			parts = append(parts, c+" ("+strings.Join(ats, ", ")+")")
		}
		sort.Strings(parts)
		sort.Strings(other)
		t.Logf("VARIABLE CAUSE %s: %s; other expressions: %v", name, strings.Join(parts, "; "), other)
		for _, o := range other {
			t.Errorf("%s: a cause chosen at run time at %s flows into %s (a second decision point: it needs a reading)", name, o, name)
		}
	}
	if os.Getenv("BLOCK12_CARRIER_CALLERS") != "" {
		for _, name := range carrierNames {
			for _, c := range carrierCallers[name] {
				t.Logf("CARRIER %s <- %s %s counted=%v carrier=%v", name[strings.LastIndex(name, ".")+1:], c.file, c.fn, c.counted, c.carrier)
			}
		}
	}
	outsideFuncs := len(funcs)
	t.Logf("outside-scope check: %d writer sites in %d scope files (%d census-cause sites); %d outside files and %d outside registry functions checked",
		len(sites), len(scope), censusSites, outsideFiles, outsideFuncs)
	// Direct sites under an outside label: none, ever.
	for _, p := range checkOutsideHasNoWriter(sites, files, funcs) {
		t.Error(p)
	}
	// A call path: the outside row carries 'reaches: Block12.X at file:line',
	// X an action the trace maps and file:line a writer site the row reaches.
	traceActions := map[string]bool{}
	for _, l := range strings.Split(trace, "\n") {
		if f := strings.SplitN(l, "\t", 2); len(f) == 2 && strings.HasPrefix(f[1], "Block12.") {
			traceActions[strings.TrimSpace(f[1])] = true
		}
	}
	notes := reachNotes(trace, read("docs/time-bounds.tsv"), scope)
	censusValue, censusNoneRow, censusTested := censusValues(t, root, scanTests(root))
	censusReleased := releasedCensusRows(read(".github/block12-census-trace.tsv"), read(censusReleasedPath))
	fileActions := map[string]map[string]bool{}
	for _, l := range strings.Split(trace, "\n") {
		if f := strings.SplitN(l, "\t", 2); len(f) == 2 && strings.HasPrefix(f[1], "Block12.") {
			if fileActions[f[0]] == nil {
				fileActions[f[0]] = map[string]bool{}
			}
			fileActions[f[0]][strings.TrimSpace(f[1])] = true
		}
	}
	// Mixed files (some rows outside, some not) stay under the check row by
	// row: a function on no text-and-tests or action row is outside.
	mixedOutside, mixedDirect := mixedFileOutside(trace, read("docs/time-bounds.tsv"), scope, files, sites, indirect, actions, fileActions)
	for _, p := range mixedDirect {
		t.Error(p)
	}
	// Action files (a file mapping a module action) are not split row by
	// row; their direct writer sites must each be an action the file maps.
	for _, p := range actionFileUnmappedSites(trace, scope, sites, actions, fileActions) {
		t.Error(p)
	}
	// Every caller of an object write is an object store method, or owned
	// by a row of its file or a mapped action site.
	ownedBy := ownedFunctions(trace, sites, actions, fileActions)
	// Outside the Block12 scope a caller is owned by its file's own module
	// rows (the earlier, signed modules); inside, by a row naming it or a
	// mapped action site.
	mapped := map[string]bool{}
	for _, l := range strings.Split(trace, "\n") {
		if f := strings.SplitN(l, "\t", 2); len(f) == 2 && !strings.HasPrefix(f[1], "NONE") && !strings.HasPrefix(f[1], "NOT ACCEPTED") {
			mapped[f[0]] = true
		}
	}
	var outOfScope []string
	objProblems := checkObjectCarriers(moduleFuncs, func(file, fn string) bool {
		if !scope[file] && mapped[file] {
			outOfScope = append(outOfScope, file+" "+fn)
			return true
		}
		return ownedBy[[2]string{file, fn}] || namedOnRow(trace, file, fn)
	})
	for _, p := range objProblems {
		t.Error(p)
	}
	sort.Strings(outOfScope)
	t.Logf("object write carriers: %d callers not owned; outside the scope, owned by their files' module rows: %s", len(objProblems), strings.Join(outOfScope, ", "))
	problems, annotated, suggestions := checkReachNotes(indirect, reached, files, funcs, notes, traceActions, actions, censusValue, censusNoneRow, censusTested, censusReleased, fileActions, scanTests(root), mixedOutside)
	t.Logf("mixed files: %d outside functions that reach a writer, checked row by row", len(mixedOutsideReaching(indirect, mixedOutside)))
	for _, p := range problems {
		t.Error(p)
	}
	outsideRows := 0
	for _, l := range strings.Split(trace, "\n") {
		if f := strings.SplitN(l, "\t", 2); len(f) == 2 && strings.HasPrefix(f[1], "NONE: outside-model-scope") {
			outsideRows++
		}
	}
	for _, l := range strings.Split(read("docs/time-bounds.tsv"), "\n") {
		if f := strings.Split(l, "\t"); len(f) >= 6 && strings.HasPrefix(f[5], "NONE: outside-model-scope") {
			outsideRows++
		}
	}
	reachingRows := annotated + len(suggestions)
	t.Logf("FOURTH NUMBER (trace + registry): outside %d, of which reach a writer %d (%d annotated and accepted); %d problems", outsideRows, reachingRows, annotated, len(problems))
	if os.Getenv("BLOCK12_OUTSIDE_SUGGEST") != "" {
		for _, s := range suggestions {
			t.Log("SUGGEST " + s)
		}
	}
}

// censusActions maps each census cause constant (CauseX) to the census row's
// cell: its Block12 action, or a NONE.
func censusActions(t *testing.T, root string) map[string]string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, ".github/block12-census-trace.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	byCause := map[string]string{}
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.SplitN(l, "\t", 2); len(f) == 2 {
			byCause[f[0]] = f[1]
		}
	}
	src, err := os.ReadFile(filepath.Join(root, "core/frontend/chunkstore/layout/head_cause.go"))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, l := range strings.Split(string(src), "\n") {
		l = strings.TrimSpace(l)
		if !strings.HasPrefix(l, "Cause") || !strings.Contains(l, "HeadWriteCause = \"") {
			continue
		}
		name := strings.Fields(l)[0]
		val := l[strings.Index(l, "\"")+1:]
		val = val[:strings.Index(val, "\"")]
		out[name] = byCause[val]
	}
	return out
}

// reachNote is one 'reaches: Block12.X at file:line' of an outside row; an
// empty action with site "chooses: none" records the row's 'chooses: none'.
type reachNote struct {
	action, site string
	tests        []string // a census note's tests that exercise its site
}

// reachNotes reads the notes of the outside rows: per scope file (trace) and
// per (file, function) (registry).
func reachNotes(trace, registry string, scope map[string]bool) map[[2]string][]reachNote {
	parse := func(cell string) []reachNote {
		var out []reachNote
		if strings.Contains(cell, "chooses: none") {
			out = append(out, reachNote{action: "", site: "chooses: none"})
		}
		if j := strings.Index(cell, "; chooses:"); j >= 0 {
			cell = cell[:j]
		}
		i := strings.Index(cell, "reaches: ")
		if i < 0 {
			return nil
		}
		for _, part := range splitOutsideParens(cell[i+len("reaches: "):]) {
			part = strings.TrimRight(strings.TrimSpace(part), ".")
			f := strings.Fields(part)
			if len(f) >= 3 && f[1] == "at" {
				out = append(out, reachNote{action: f[0], site: f[2]})
			} else if len(f) >= 4 && f[0] == "census" && f[2] == "at" {
				out = append(out, reachNote{action: "census " + f[1], site: f[3], tests: testNameRe.FindAllString(part, -1)})
			}
		}
		return out
	}
	notes := map[[2]string][]reachNote{}
	for _, l := range strings.Split(trace, "\n") {
		if f := strings.SplitN(l, "\t", 2); len(f) == 2 && scope[f[0]] && strings.HasPrefix(f[1], "NONE: outside-model-scope") {
			notes[[2]string{f[0], ""}] = append(notes[[2]string{f[0], ""}], parse(f[1])...)
		}
	}
	for _, l := range strings.Split(registry, "\n") {
		if f := strings.Split(l, "\t"); len(f) >= 6 && scope[f[0]] && strings.HasPrefix(f[5], "NONE: outside-model-scope") {
			k := [2]string{f[0], f[1]}
			notes[k] = append(notes[k], parse(f[5])...)
		}
	}
	return notes
}

// checkReachNotes: every outside row (a wholly outside file, or a function
// whose registry row is outside) with a call path to a writer carries at least
// one note; each note's action is a Block12 action the trace maps, and its
// site is a writer site the row reaches. It returns the problems, the number
// of rows accepted, and one suggested note per unannotated row (the first
// reached census site whose cause maps to a Block12 action).
func checkReachNotes(indirect []writerSite, reached map[[2]string][]writerSite, files map[string]bool,
	funcs map[[2]string]bool, notes map[[2]string][]reachNote, traceActions map[string]bool, actions map[string]string,
	censusValue map[string]string, censusNoneRow, censusTested, censusReleased map[string]bool,
	fileActions map[string]map[string]bool, siteTests map[string]bool, mixedOutside map[[2]string]bool) (problems []string, annotated int, suggestions []string) {
	rows := map[[2]string][]writerSite{} // the reaching outside row -> its reached sites
	for _, s := range indirect {
		var row [2]string
		switch {
		case files[s.file]:
			row = [2]string{s.file, ""}
		case funcs[[2]string{s.file, s.fn}]:
			row = [2]string{s.file, s.fn}
		case mixedOutside[[2]string{s.file, s.fn}]:
			// A function of a mixed file on no text-and-tests or action
			// row: outside, row by row; its notes are on the file's outside
			// rows.
			row = [2]string{s.file, s.fn}
		default:
			continue
		}
		rows[row] = append(rows[row], reached[[2]string{s.file, s.fn}]...)
	}
	keys := make([][2]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i][0]+keys[i][1] < keys[j][0]+keys[j][1] })
	for _, row := range keys {
		name := row[0]
		if row[1] != "" {
			name += " " + row[1]
		}
		sites := map[string]bool{}
		siteCause := map[string]bool{}
		siteAction := map[string]bool{}
		for _, s := range rows[row] {
			at := s.file + ":" + itoa(s.line)
			sites[at] = true
			if c := strings.TrimPrefix(s.what, "census cause "); c != s.what {
				siteCause[at+" "+censusValue[c]] = true
			}
			for _, a := range actionsAtSite(s, actions, fileActions) {
				siteAction[at+" "+a] = true
			}
		}
		ns := notes[row]
		if len(ns) == 0 && mixedOutside[row] {
			ns = notes[[2]string{row[0], ""}]
		}
		if len(ns) == 0 {
			problems = append(problems, name+": an outside row that reaches a record writer carries no 'reaches: Block12.X at file:line'")
			if sug := suggestReach(rows[row], actions, fileActions, censusValue, censusTested); sug != "" {
				suggestions = append(suggestions, name+"\t"+sug)
			} else {
				suggestions = append(suggestions, name+"\t(no reached census site maps to a Block12 action: "+describeSites(rows[row])+")")
			}
			continue
		}
		ok, chooses, reachesAny := true, false, false
		for _, n := range ns {
			if n.action == "" && n.site == "chooses: none" {
				chooses = true
				continue
			}
			if mixedOutside[row] && !sites[n.site] {
				continue // a note of another function of the same file
			}
			reachesAny = true
			if strings.HasPrefix(n.action, "census ") {
				// A write whose census row is itself a classified NONE: the
				// note names that row, and the site must carry that cause.
				// The cited row must exist, be a classified NONE that itself
				// names at least one existing test, and the site must carry
				// that cause.
				cause := strings.TrimPrefix(n.action, "census ")
				if !censusNoneRow[cause] || !siteCause[n.site+" "+cause] {
					problems = append(problems, name+": reaches "+n.action+" at "+n.site+": no classified census row, or that site does not name the cause")
					ok = false
				} else if !censusTested[cause] {
					problems = append(problems, name+": reaches "+n.action+": that census row names no existing test, so it cannot be cited")
					ok = false
				} else if len(n.tests) == 0 || !allExist(n.tests, siteTests) {
					problems = append(problems, name+": reaches "+n.action+" at "+n.site+": the note must name an existing test that exercises THAT site, '(TestX, ...)'; the census row's own test is not enough")
					ok = false
				} else if !censusReleased[cause] {
					problems = append(problems, name+": reaches "+n.action+": that census row is new or changed since it was released (not in "+censusReleasedPath+"), so it cannot be cited until read")
					ok = false
				}
			} else if !traceActions[n.action] {
				problems = append(problems, name+": reaches "+n.action+", an action the trace does not map")
				ok = false
			} else if !siteAction[n.site+" "+n.action] {
				problems = append(problems, name+": reaches "+n.action+" at "+n.site+": that site is not that action (its cause's census action and its file's mapping must both name it); borrowed credit")
				ok = false
			}
			if !sites[n.site] {
				problems = append(problems, name+": reaches ... at "+n.site+", not a writer site this row reaches")
				ok = false
			}
		}
		if !reachesAny {
			problems = append(problems, name+": an outside row that reaches a record writer carries no 'reaches: Block12.X at file:line'")
			ok = false
		}
		if !chooses {
			problems = append(problems, name+": an outside row that reaches a record writer does not say 'chooses: none' (the cause, the expected generation or state, the target id or name are chosen elsewhere); a row that chooses one is text-and-tests or mapped")
			ok = false
		}
		if ok {
			annotated++
		}
	}
	return problems, annotated, suggestions
}

// actionsAtSite is the Block12 action a writer site IS: a census cause whose
// census action the site's own file also maps, or an object Create in a file
// that maps WSend. Anything else is no action (cite its census row instead).
func actionsAtSite(s writerSite, actions map[string]string, fileActions map[string]map[string]bool) []string {
	if c := strings.TrimPrefix(s.what, "census cause "); c != s.what {
		if a := actions[c]; strings.HasPrefix(a, "Block12.") && fileActions[s.file][a] {
			return []string{a}
		}
		return nil
	}
	if s.what == "object Create" && fileActions[s.file]["Block12.WSend"] {
		return []string{"Block12.WSend"}
	}
	return nil
}

// suggestReach proposes notes from the reached sites: the action each site
// is (actionsAtSite); failing any, the census row of a classified NONE cause
// that names a test.
func suggestReach(sites []writerSite, actions map[string]string, fileActions map[string]map[string]bool, censusValue map[string]string, censusTested map[string]bool) string {
	seen := map[string]bool{}
	var parts, fallback []string
	for _, s := range sites {
		at := s.file + ":" + itoa(s.line)
		for _, a := range actionsAtSite(s, actions, fileActions) {
			if !seen[a] {
				seen[a] = true
				parts = append(parts, a+" at "+at)
			}
		}
		if c := strings.TrimPrefix(s.what, "census cause "); c != s.what {
			v := censusValue[c]
			if strings.HasPrefix(actions[c], "NONE:") && censusTested[v] && !seen["census "+v] {
				seen["census "+v] = true
				fallback = append(fallback, "census "+v+" at "+at)
			}
		}
	}
	if len(parts) == 0 {
		parts = fallback
	}
	sort.Strings(parts)
	return strings.Join(parts, ", ")
}

func describeSites(sites []writerSite) string {
	seen := map[string]bool{}
	var parts []string
	for _, s := range sites {
		k := s.what + " at " + s.file + ":" + itoa(s.line)
		if !seen[k] {
			seen[k] = true
			parts = append(parts, k)
		}
	}
	sort.Strings(parts)
	if len(parts) > 4 {
		parts = append(parts[:4], "...")
	}
	return strings.Join(parts, "; ")
}

// censusValues maps each cause constant to its census value (CauseCreate ->
// "create") and names the census rows that are a classified NONE.
func censusValues(t *testing.T, root string, tests map[string]bool) (map[string]string, map[string]bool, map[string]bool) {
	t.Helper()
	src, err := os.ReadFile(filepath.Join(root, "core/frontend/chunkstore/layout/head_cause.go"))
	if err != nil {
		t.Fatal(err)
	}
	vals := map[string]string{}
	for _, l := range strings.Split(string(src), "\n") {
		l = strings.TrimSpace(l)
		if strings.HasPrefix(l, "Cause") && strings.Contains(l, "HeadWriteCause = \"") {
			v := l[strings.Index(l, "\"")+1:]
			vals[strings.Fields(l)[0]] = v[:strings.Index(v, "\"")]
		}
	}
	b, err := os.ReadFile(filepath.Join(root, ".github/block12-census-trace.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	none, tested := censusNoneRows(string(b), tests)
	return vals, none, tested
}

// censusNoneRows names the census rows that are a classified NONE, and those
// of them whose cell names at least one existing test function.
func censusNoneRows(census string, tests map[string]bool) (none, tested map[string]bool) {
	none, tested = map[string]bool{}, map[string]bool{}
	for _, l := range strings.Split(census, "\n") {
		f := strings.SplitN(l, "\t", 2)
		if len(f) != 2 || !strings.HasPrefix(f[1], "NONE: ") {
			continue
		}
		none[f[0]] = true
		for _, name := range testNameRe.FindAllString(f[1], -1) {
			if tests[name] {
				tested[f[0]] = true
			}
		}
	}
	return none, tested
}

// censusReleasedPath pins the released census rows: one
// sha256 per row line. A cited row whose line is not pinned is red.
const censusReleasedPath = ".github/block12-census-released.sha256"

// releasedCensusRows names the census causes whose current row line is pinned.
func releasedCensusRows(census, pins string) map[string]bool {
	pinned := map[string]bool{}
	for _, l := range strings.Split(pins, "\n") {
		if f := strings.Fields(l); len(f) >= 1 && !strings.HasPrefix(l, "#") {
			pinned[f[0]] = true
		}
	}
	out := map[string]bool{}
	for _, l := range strings.Split(census, "\n") {
		l = strings.TrimRight(l, "\r")
		if f := strings.SplitN(l, "\t", 2); len(f) == 2 {
			sum := sha256.Sum256([]byte(l))
			if pinned[hex.EncodeToString(sum[:])] {
				out[f[0]] = true
			}
		}
	}
	return out
}

// The census form of a note: a cited census row that names no existing test
// is red; the same row naming one is accepted; 'chooses: none' is required.
func TestBlock12ReachesCensusNeedsATestedRow(t *testing.T) {
	tests := map[string]bool{"TestCreateIsExclusive": true}
	indirect := []writerSite{{"cmd/x/cli.go", "run", "calls p.Create, which writes the record", 0}}
	reached := map[[2]string][]writerSite{{"cmd/x/cli.go", "run"}: {{"core/p/create.go", "Create", "census cause CauseCreate", 12}}}
	files := map[string]bool{"cmd/x/cli.go": true}
	values := map[string]string{"CauseCreate": "create"}
	note := func(cell string) map[[2]string][]reachNote {
		return reachNotes("cmd/x/cli.go\t"+cell+"\n", "", map[string]bool{"cmd/x/cli.go": true})
	}
	pinOf := func(census string) string {
		var pins []string
		for _, l := range strings.Split(census, "\n") {
			if l != "" {
				sum := sha256.Sum256([]byte(l))
				pins = append(pins, hex.EncodeToString(sum[:])+"  "+strings.SplitN(l, "\t", 2)[0])
			}
		}
		return strings.Join(pins, "\n")
	}
	runPinned := func(census, pins, cell string) []string {
		none, tested := censusNoneRows(census, tests)
		p, _, _ := checkReachNotes(indirect, reached, files, nil, note(cell), map[string]bool{}, map[string]string{}, values, none, tested, releasedCensusRows(census, pins), nil, tests, nil)
		return p
	}
	run := func(census, cell string) []string { return runPinned(census, pinOf(census), cell) }
	cell := "NONE: outside-model-scope: dispatch; reaches: census create at core/p/create.go:12 (TestCreateIsExclusive); chooses: none (forwards the operator's words)"
	if p := run("create\tNONE: text-and-tests: the exclusive create\n", cell); len(p) != 1 || !strings.Contains(p[0], "names no existing test") {
		t.Fatalf("a test-less census row cited: %v; want red", p)
	}
	if p := run("create\tNONE: text-and-tests: TestCreateIsExclusive shows it\n", cell); len(p) != 0 {
		t.Fatalf("a tested census row cited: %v; want accepted", p)
	}
	if p := run("create\tNONE: text-and-tests: TestNoSuchTest shows it\n", cell); len(p) != 1 {
		t.Fatalf("a census row naming a test that does not exist: %v; want red", p)
	}
	released := "create\tNONE: text-and-tests: TestCreateIsExclusive shows it\n"
	changed := "create\tNONE: text-and-tests: reworded: TestCreateIsExclusive shows it\n"
	if p := runPinned(changed, pinOf(released), cell); len(p) != 1 || !strings.Contains(p[0], "released") {
		t.Fatalf("a census row changed since its release cited: %v; want red until read", p)
	}
	noSiteTest := strings.Replace(cell, " (TestCreateIsExclusive)", "", 1)
	if p := run(released, noSiteTest); len(p) != 1 || !strings.Contains(p[0], "THAT site") {
		t.Fatalf("a census note naming no test of its site: %v; want red", p)
	}
	noChoose := strings.Replace(cell, "; chooses: none (forwards the operator's words)", "", 1)
	if p := run("create\tNONE: text-and-tests: TestCreateIsExclusive shows it\n", noChoose); len(p) != 1 || !strings.Contains(p[0], "chooses: none") {
		t.Fatalf("a census note without 'chooses: none': %v; want red", p)
	}
}

// A note cites an action AT A SITE: a real action at a site that is not that
// action is red (borrowed credit); the site's own action is accepted.
func TestBlock12ReachesActionMustMatchItsSite(t *testing.T) {
	indirect := []writerSite{{"cmd/x/cli.go", "run", "calls p.Retire, which writes the record", 0}}
	reached := map[[2]string][]writerSite{{"cmd/x/cli.go", "run"}: {
		{"core/p/legacy.go", "retire", "census cause CauseSnapshotRetire", 166},
		{"core/p/named.go", "deleteAt", "census cause CauseSnapshotDelete", 41},
	}}
	files := map[string]bool{"cmd/x/cli.go": true}
	actions := map[string]string{"CauseSnapshotRetire": "Block12.SnapDel", "CauseSnapshotDelete": "Block12.SnapDel"}
	fileActions := map[string]map[string]bool{"core/p/named.go": {"Block12.SnapDel": true}}
	traceActions := map[string]bool{"Block12.SnapDel": true}
	run := func(cell string) []string {
		notes := reachNotes("cmd/x/cli.go\t"+cell+"\n", "", map[string]bool{"cmd/x/cli.go": true})
		p, _, _ := checkReachNotes(indirect, reached, files, nil, notes, traceActions, actions, nil, nil, nil, nil, fileActions, nil, nil)
		return p
	}
	if p := run("NONE: outside-model-scope: dispatch; reaches: Block12.SnapDel at core/p/legacy.go:166; chooses: none (forwards)"); len(p) != 1 || !strings.Contains(p[0], "borrowed") {
		t.Fatalf("a real action cited at a legacy site that is not it: %v; want red", p)
	}
	if p := run("NONE: outside-model-scope: dispatch; reaches: Block12.SnapDel at core/p/named.go:41; chooses: none (forwards)"); len(p) != 0 {
		t.Fatalf("the action cited at its own site: %v; want accepted", p)
	}
}

// splitOutsideParens splits a note list on ", " outside parentheses, so a
// census note's "(TestA, TestB)" stays with its entry.
func splitOutsideParens(s string) []string {
	var out []string
	depth, start := 0, 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 && i+1 < len(s) && s[i+1] == ' ' {
				out = append(out, s[start:i])
				start = i + 2
			}
		}
	}
	return append(out, s[start:])
}

func allExist(names []string, tests map[string]bool) bool {
	for _, n := range names {
		if !tests[n] {
			return false
		}
	}
	return true
}

// mixedFileOutside finds, in every mixed scope file (some trace rows outside,
// the others text-and-tests or old-form, none a module action), the functions on no text-and-tests or action row: a function is
// covered when its registry row is not outside, when a non-outside trace row
// of its file names it, or when it holds a writer site that is an action its
// file maps. An uncovered function is outside: a direct writer site in it is
// red (rule A), and a call path from it needs a note (rule B).
func mixedFileOutside(trace, registry string, scope, wholeFiles map[string]bool, direct, indirect []writerSite,
	actions map[string]string, fileActions map[string]map[string]bool) (outside map[[2]string]bool, problems []string) {
	cells := map[string][]string{}
	hasOutside := map[string]bool{}
	for _, l := range strings.Split(trace, "\n") {
		f := strings.SplitN(l, "\t", 2)
		if len(f) != 2 || !scope[f[0]] {
			continue
		}
		if strings.HasPrefix(f[1], "NONE: outside-model-scope") {
			hasOutside[f[0]] = true
		} else {
			cells[f[0]] = append(cells[f[0]], f[1])
		}
	}
	// A file that maps a module action is the action's own file: its bare
	// action rows name no function, so it is not split row by row here (see
	// the note at the top). A mixed file is one whose non-outside rows are
	// all text-and-tests or old-form NONE rows.
	mixed := map[string]bool{}
	for file := range hasOutside {
		if len(cells[file]) == 0 || wholeFiles[file] {
			continue
		}
		mapsAction := false
		for _, c := range cells[file] {
			if strings.HasPrefix(c, "Block12.") {
				mapsAction = true
			}
		}
		if !mapsAction {
			mixed[file] = true
		}
	}
	regCovered := map[[2]string]bool{}
	for _, l := range strings.Split(registry, "\n") {
		if f := strings.Split(l, "\t"); len(f) >= 6 && mixed[f[0]] && !strings.HasPrefix(f[5], "NONE: outside-model-scope") {
			regCovered[[2]string{f[0], f[1]}] = true
		}
	}
	siteCovered := map[[2]string]bool{}
	for _, s := range direct {
		if mixed[s.file] && len(actionsAtSite(s, actions, fileActions)) > 0 {
			siteCovered[[2]string{s.file, s.fn}] = true
		}
	}
	covered := func(file, fn string) bool {
		if regCovered[[2]string{file, fn}] || siteCovered[[2]string{file, fn}] {
			return true
		}
		bare := fn
		if i := strings.LastIndex(fn, "."); i >= 0 {
			bare = fn[i+1:]
		}
		for _, c := range cells[file] {
			if containsWord(c, fn) || containsWord(c, bare) {
				return true
			}
		}
		return false
	}
	outside = map[[2]string]bool{}
	for _, s := range indirect {
		if mixed[s.file] && !covered(s.file, s.fn) {
			outside[[2]string{s.file, s.fn}] = true
		}
	}
	for _, s := range direct {
		if mixed[s.file] && !covered(s.file, s.fn) {
			problems = append(problems, s.file+":"+itoa(s.line)+" ("+s.fn+"): "+s.what+" in a function of a mixed file that no text-and-tests or action row covers")
		}
	}
	sort.Strings(problems)
	return outside, problems
}

func mixedOutsideReaching(indirect []writerSite, outside map[[2]string]bool) map[[2]string]bool {
	out := map[[2]string]bool{}
	for _, s := range indirect {
		if outside[[2]string{s.file, s.fn}] {
			out[[2]string{s.file, s.fn}] = true
		}
	}
	return out
}

// containsWord reports whether w occurs in s as a whole identifier.
func containsWord(s, w string) bool {
	isID := func(b byte) bool {
		return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
	}
	for i := 0; ; {
		j := strings.Index(s[i:], w)
		if j < 0 {
			return false
		}
		j += i
		if (j == 0 || !isID(s[j-1])) && (j+len(w) == len(s) || !isID(s[j+len(w)])) {
			return true
		}
		i = j + 1
	}
}

// A mixed file stays under the check row by row: an unannotated reaching
// function of it on no text-and-tests or action row is red; named by a
// text-and-tests row it is covered; a note on the file's outside row closes it.
func TestBlock12MixedFileIsCheckedRowByRow(t *testing.T) {
	scope := map[string]bool{"cmd/x/exit.go": true}
	indirect := []writerSite{{"cmd/x/exit.go", "superviseExit", "calls p.Seal, which writes the record", 0}}
	reached := map[[2]string][]writerSite{{"cmd/x/exit.go", "superviseExit"}: {{"core/p/seal.go", "Seal", "census cause CauseCommit", 9}}}
	actions := map[string]string{"CauseCommit": "Block12.PubCommit"}
	fileActions := map[string]map[string]bool{"core/p/seal.go": {"Block12.PubCommit": true}}
	run := func(trace string) []string {
		files, funcs := outsideLabels(trace, "", scope)
		mixed, direct := mixedFileOutside(trace, "", scope, files, nil, indirect, actions, fileActions)
		notes := reachNotes(trace, "", scope)
		p, _, _ := checkReachNotes(indirect, reached, files, funcs, notes, map[string]bool{"Block12.PubCommit": true}, actions, nil, nil, nil, nil, fileActions, nil, mixed)
		return append(direct, p...)
	}
	decision := "cmd/x/exit.go\tNONE: text-and-tests: the exit decision point (decideExit); TestExitDecides\n"
	if p := run(decision + "cmd/x/exit.go\tNONE: outside-model-scope: exit-code classification\n"); len(p) == 0 {
		t.Fatal("a mixed file with an unannotated reaching function passed; want red")
	}
	if p := run("cmd/x/exit.go\tNONE: text-and-tests: the exit decision point (superviseExit); TestExitDecides\ncmd/x/exit.go\tNONE: outside-model-scope: exit-code classification\n"); len(p) != 0 {
		t.Fatalf("the reaching function named by the file's text-and-tests row: %v; want covered", p)
	}
	if p := run(decision + "cmd/x/exit.go\tNONE: outside-model-scope: exit-code classification; reaches: Block12.PubCommit at core/p/seal.go:9; chooses: none (forwards the seal)\n"); len(p) != 0 {
		t.Fatalf("the reaching function annotated on the file's outside row: %v; want accepted", p)
	}
}

// actionFileUnmappedSites: in a scope file that maps a module action, every
// direct writer site passes if (i) it is an action that file maps
// (actionsAtSite), or (ii) its function is named on a text-and-tests or
// old-form row of that file (or on a NOT ACCEPTED row awaiting its read, which
// counts in not accepted) (the rows' tests are checked as every row's are;
// a generic write primitive says "PRIMITIVE: ... (chooses: none)" there).
// Otherwise it is red: a model question.
func actionFileUnmappedSites(trace string, scope map[string]bool, direct []writerSite, actions map[string]string,
	fileActions map[string]map[string]bool) (problems []string) {
	named := map[string][]string{}
	for _, l := range strings.Split(trace, "\n") {
		if f := strings.SplitN(l, "\t", 2); len(f) == 2 && (strings.HasPrefix(f[1], "NONE: text-and-tests") || strings.HasPrefix(f[1], "NONE: old-form-unreachable") || strings.HasPrefix(f[1], "NOT ACCEPTED: ")) {
			named[f[0]] = append(named[f[0]], f[1])
		}
	}
	isNamed := func(file, fn string) bool {
		bare := fn
		if i := strings.LastIndex(fn, "."); i >= 0 {
			bare = fn[i+1:]
		}
		for _, c := range named[file] {
			if containsWord(c, fn) || containsWord(c, bare) {
				return true
			}
		}
		return false
	}
	for _, s := range direct {
		if !scope[s.file] || len(fileActions[s.file]) == 0 {
			continue
		}
		if isNamed(s.file, s.fn) {
			continue
		}
		if len(actionsAtSite(s, actions, fileActions)) == 0 {
			problems = append(problems, s.file+":"+itoa(s.line)+" ("+s.fn+"): "+s.what+" in an action file is neither an action the file maps nor named on a text-and-tests or old-form row of it: a model question")
		}
	}
	sort.Strings(problems)
	return problems
}

// The action-file rule: a writer site in an action file mapping no action and
// named by no row is red; named on the file's text-and-tests row it passes;
// an action the file maps passes.
func TestBlock12ActionFileWriterSitesAreMappedOrNamed(t *testing.T) {
	scope := map[string]bool{"core/p/store.go": true}
	direct := []writerSite{
		{"core/p/store.go", "Store.sendHead", "record write UpdateEntry", 312},
		{"core/p/store.go", "RunClaim", "census cause CauseClaim", 40},
	}
	actions := map[string]string{"CauseClaim": "Block12.SendTake"}
	fileActions := map[string]map[string]bool{"core/p/store.go": {"Block12.SendTake": true}}
	bare := "core/p/store.go\tBlock12.SendTake\n"
	if p := actionFileUnmappedSites(bare, scope, direct, actions, fileActions); len(p) != 1 || !strings.Contains(p[0], "sendHead") {
		t.Fatalf("an unmapped, unnamed writer site in an action file: %v; want exactly sendHead red", p)
	}
	named := bare + "core/p/store.go\tNONE: text-and-tests: PRIMITIVE: sendHead: cause, target and expected generation come from the caller (chooses: none); TestStoreSends\n"
	if p := actionFileUnmappedSites(named, scope, direct, actions, fileActions); len(p) != 0 {
		t.Fatalf("the primitive named on its file's text-and-tests row: %v; want accepted", p)
	}
}

// The carrier rule: a caller of a record write carrier that names no census
// cause and forwards none is red; one that forwards a cause or names one is
// counted.
func TestBlock12RecordWriteCarrierCallersAreCounted(t *testing.T) {
	rt := "github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout.runTransition"
	funcs := []*typedFunc{
		{key: rt, file: "core/p/head.go", name: "runTransition", forwardsCause: true, callees: map[string]bool{}},
		{key: "p.RunClaim", file: "core/p/claim.go", name: "RunClaim", sites: []writerSite{{what: "census cause CauseClaim"}}, callees: map[string]bool{rt: true}},
		{key: "p.RunAbort", file: "core/p/head.go", name: "RunAbort", forwardsCause: true, callees: map[string]bool{rt: true}},
		{key: "p.sneaky", file: "core/p/x.go", name: "sneaky", callees: map[string]bool{rt: true}},
		{key: "p.resend", file: "core/p/store.go", name: "ReadHead", callees: map[string]bool{rt: true, "(*github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout.Binding).PendingWrite": true}},
	}
	p := checkHeadCarriers(funcs)
	if len(p) != 1 || !strings.Contains(p[0], "sneaky") {
		t.Fatalf("carrier callers: %v; want only the caller that names, forwards and resends no cause", p)
	}
}

// ownedFunctions: the functions that hold a writer site that is an action
// their file maps.
func ownedFunctions(trace string, direct []writerSite, actions map[string]string, fileActions map[string]map[string]bool) map[[2]string]bool {
	out := map[[2]string]bool{}
	for _, s := range direct {
		if len(actionsAtSite(s, actions, fileActions)) > 0 {
			out[[2]string{s.file, s.fn}] = true
		}
	}
	return out
}

// namedOnRow: a text-and-tests, old-form or pending row of file names fn.
func namedOnRow(trace, file, fn string) bool {
	bare := fn
	if i := strings.LastIndex(fn, "."); i >= 0 {
		bare = fn[i+1:]
	}
	for _, l := range strings.Split(trace, "\n") {
		f := strings.SplitN(l, "\t", 2)
		if len(f) != 2 || f[0] != file {
			continue
		}
		if strings.HasPrefix(f[1], "NONE: text-and-tests") || strings.HasPrefix(f[1], "NONE: old-form-unreachable") || strings.HasPrefix(f[1], "NOT ACCEPTED: ") {
			if containsWord(f[1], fn) || containsWord(f[1], bare) {
				return true
			}
		}
	}
	return false
}

// The object carrier rule: a new caller of an object write that is not an
// object store method, not named on a row and not a mapped site is red.
func TestBlock12ObjectWriteCallersAreOwned(t *testing.T) {
	create := "(*github.com/seaweedfs/seaweed-block/core/frontend/chunkstore.LayoutStore).Create"
	funcs := []*typedFunc{
		{key: create, file: "core/p/store.go", name: "LayoutStore.Create", callees: map[string]bool{}},
		{key: "p.WriteObjectOnce", file: "core/p/objects.go", name: "WriteObjectOnce", callees: map[string]bool{create: true}},
		{key: "p.newCaller", file: "core/p/x.go", name: "newCaller", callees: map[string]bool{create: true}},
	}
	owned := func(file, fn string) bool { return fn == "WriteObjectOnce" }
	p := checkObjectCarriers(funcs, owned)
	if len(p) != 1 || !strings.Contains(p[0], "newCaller") {
		t.Fatalf("object write callers: %v; want only the new, unowned caller red", p)
	}
}

// declaredEntryWrites classes every function that calls the chunkstore
// filer's UpdateEntry, CreateEntry or DeleteEntry. "record update" is allowed in exactly
// one function (sendHead, layout_store.go:314, conditional on id and
// version); "record create" is an exclusive create of a record that does not
// exist yet; no declared delete removes a record entry; the rest write
// entries that are not the record.
var declaredEntryWrites = map[string]string{
	"core/frontend/chunkstore/layout_store.go LayoutStore.sendHead UpdateEntry":                       "record update: the one (id, version) conditional write",
	"core/frontend/chunkstore/layout_store.go LayoutStore.sendHead CreateEntry":                       "record create: exclusive, at generation 0 (unnamed only)",
	"core/frontend/chunkstore/layout_create.go LayoutStore.createHead CreateEntry":                    "record create: the legacy exclusive first record",
	"core/frontend/chunkstore/named_create.go BCatalog.createNamedRecord CreateEntry":                 "record create: the named exclusive create (a plain create and a start from an image)",
	"core/frontend/chunkstore/layout_create.go LayoutStore.CreateVolumeRecord CreateEntry":            "not the record: the volume object",
	"core/frontend/chunkstore/layout_store.go LayoutStore.Create CreateEntry":                         "not the record: an object",
	"core/frontend/chunkstore/layout_store.go LayoutStore.changeMeta UpdateEntry":                     "not the record: an object's metadata",
	"core/frontend/chunkstore/layout_store.go LayoutStore.changeMeta UpdateEntryIfChunks":             "not the record: an object's metadata, conditional on its tags and its chunks",
	"core/frontend/chunkstore/startup_head_probe.go probeChunkCondition UpdateEntryIfChunks":          "not the record: the startup probe's own disposable HEAD, rewritten only to learn whether the filer enforces the chunk condition",
	"core/frontend/chunkstore/retain_b.go LayoutStore.WriteRetention CreateEntry":                     "not the record: the retention entry",
	"core/frontend/chunkstore/retain_b.go LayoutStore.WriteRetention UpdateEntry":                     "not the record: the retention entry",
	"core/frontend/chunkstore/snapshot_operation.go LayoutStore.createOperationReceipt CreateEntry":   "not the record: a snapshot operation entry",
	"core/frontend/chunkstore/snapshot_operation.go LayoutStore.AdvanceSnapshotOperation UpdateEntry": "not the record: a snapshot operation entry",
	"core/frontend/chunkstore/snapshot_operation_guard.go":                                            "not the record: a snapshot operation guard entry",
	"core/frontend/chunkstore/snapshot_operation_index.go":                                            "not the record: the snapshot operation index",
	"core/frontend/chunkstore/startup_head_probe.go probeFiler.UpdateEntry UpdateEntry":               "a wrapper: forwards the store's own call (sendHead's) and keeps its verdict",
	"core/frontend/chunkstore/swfs.go":                                                                "the filer client itself",
	// Deletes: none removes a record entry (names/<name> or a volume's HEAD).
	"core/frontend/chunkstore/layout_store.go LayoutStore.deleteObject DeleteEntry":                           "not the record: an object, conditional on its mark or volume",
	"core/frontend/chunkstore/delete_named.go BCatalog.sweepDir DeleteEntry":                                  "not the record: the objects under the deleted volume's own ids/<id> directory",
	"core/frontend/chunkstore/clean_named.go BCatalog.CleanNamedOn DeleteEntry":                               "not the record: unreachable objects of the volume",
	"core/frontend/chunkstore/snapshot_operation_cleanup.go LayoutStore.deleteSnapshotOperations DeleteEntry": "not the record: the snapshot operation index",
	"core/frontend/chunkstore/startup_head_probe.go BCatalog.cleanStartupProbes DeleteEntry":                  "not the record: the startup probe's own .startup-head-probe-<id> directory and its HEAD",
	"core/frontend/chunkstore/startup_head_probe.go BCatalog.checkConditionalHead DeleteEntry":                "not the record: the startup probe's own directory and its HEAD, after the probe",
}

// checkEntryWrites: every typed filer entry write is declared; only sendHead
// may update the record.
func checkEntryWrites(ws []entryWrite) (problems []string) {
	for _, w := range ws {
		k := w.file + " " + w.fn + " " + w.method
		if _, ok := declaredEntryWrites[k]; ok {
			continue
		}
		if _, ok := declaredEntryWrites[w.file]; ok {
			continue
		}
		problems = append(problems, w.file+":"+itoa(w.line)+" ("+w.fn+"): an undeclared filer "+w.method+": a record write that bypasses the (id, version) conditional write at layout_store.go sendHead, or an entry to declare")
	}
	sort.Strings(problems)
	return problems
}

// The record PUT inventory (a direct caller inventory): an undeclared direct
// caller of a filer entry write is red.
func TestBlock12RecordWritesPassTheConditionalWrite(t *testing.T) {
	ok := []entryWrite{{"core/frontend/chunkstore/layout_store.go", "LayoutStore.sendHead", "UpdateEntry", 314, "map[string][]byte{}"}}
	if p := checkEntryWrites(ok); len(p) != 0 {
		t.Fatalf("the conditional write itself: %v", p)
	}
	if p := checkEntryWrites([]entryWrite{{"core/frontend/chunkstore/purge.go", "BCatalog.purgeName", "DeleteEntry", 9, ""}}); len(p) != 1 {
		t.Fatalf("an undeclared delete (a record entry removed): %v; want red", p)
	}
	bypass := append(ok, entryWrite{"core/frontend/chunkstore/fast_path.go", "LayoutStore.writeHeadDirect", "UpdateEntry", 12, ""})
	if p := checkEntryWrites(bypass); len(p) != 1 || !strings.Contains(p[0], "writeHeadDirect") {
		t.Fatalf("a record write bypassing the conditional write: %v; want red", p)
	}
}

// checkRecordWritesConditional: a record is never overwritten
// unconditionally: every declared record update passes a non-empty expected
// map (not nil, not an empty literal), and every declared record create is
// exclusive (oExcl written as true).
func checkRecordWritesConditional(ws []entryWrite) (problems []string) {
	for _, w := range ws {
		class := declaredEntryWrites[w.file+" "+w.fn+" "+w.method]
		switch {
		case strings.HasPrefix(class, "record update") && (w.lastArg == "" || w.lastArg == "nil" || strings.HasSuffix(strings.ReplaceAll(w.lastArg, " ", ""), "{}")):
			problems = append(problems, w.file+":"+itoa(w.line)+" ("+w.fn+"): a record update with no expected condition (nil or an empty map): an unconditional overwrite")
		case strings.HasPrefix(class, "record create") && w.lastArg != "true":
			problems = append(problems, w.file+":"+itoa(w.line)+" ("+w.fn+"): a record create that is not exclusive (oExcl "+w.lastArg+"): it could overwrite a record")
		}
	}
	return problems
}

// checkNoRenameNoRecursiveDelete: the filer protocol subset the product uses
// has no rename or move call, and no production call asks for a recursive
// delete (which would remove an ancestor of a record with its contents).
func checkNoRenameNoRecursiveDelete(t *testing.T, root string) (problems []string) {
	t.Helper()
	proto, err := os.ReadFile(filepath.Join(root, "core/frontend/chunkstore/filerpb/filer_subset.proto"))
	if err != nil {
		t.Fatal(err)
	}
	problems = append(problems, protoRenameRPCs(string(proto))...)
	walkErr := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if n := d.Name(); n == "vendor" || n == "testdata" || strings.HasPrefix(n, ".") && path != root {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || strings.HasSuffix(path, ".pb.go") {
			return nil
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		problems = append(problems, recursiveDeletes(filepath.ToSlash(rel), string(src))...)
		return nil
	})
	if walkErr != nil {
		t.Fatal(walkErr)
	}
	return problems
}

func protoRenameRPCs(proto string) (problems []string) {
	for _, l := range strings.Split(proto, "\n") {
		f := strings.Fields(l)
		if len(f) >= 2 && f[0] == "rpc" {
			n := strings.ToLower(f[1])
			if strings.Contains(n, "rename") || strings.Contains(n, "move") {
				problems = append(problems, "filer_subset.proto: rpc "+f[1]+": a rename or move could take an entry onto or off a record path")
			}
		}
	}
	return problems
}

func recursiveDeletes(rel, src string) (problems []string) {
	for i, l := range strings.Split(src, "\n") {
		if strings.Contains(strings.ReplaceAll(l, " ", ""), "IsRecursive:true") {
			problems = append(problems, rel+":"+itoa(i+1)+": a recursive delete could remove an ancestor of a record with its contents")
		}
	}
	return problems
}

// The controls: an unconditional record update, a non-exclusive
// record create, a rename rpc and a recursive delete are each red.
func TestBlock12RecordIsNeverReplacedOrRemovedWholesale(t *testing.T) {
	w := []entryWrite{
		{file: "core/frontend/chunkstore/layout_store.go", fn: "LayoutStore.sendHead", method: "UpdateEntry", line: 314, lastArg: "nil"},
		{file: "core/frontend/chunkstore/named_create.go", fn: "BCatalog.createNamedRecord", method: "CreateEntry", line: 92, lastArg: "false"},
		{file: "core/frontend/chunkstore/layout_store.go", fn: "LayoutStore.sendHead", method: "UpdateEntry", line: 314, lastArg: "map[string][]byte{}"},
		{file: "core/frontend/chunkstore/layout_store.go", fn: "LayoutStore.sendHead", method: "UpdateEntry", line: 314, lastArg: "map[string][]byte{layoutGen: []byte(g), layoutVolume: []byte(id)}"},
	}
	if p := checkRecordWritesConditional(w); len(p) != 3 {
		t.Fatalf("conditional writes: %v; want the nil-expected update, the empty-map update and the non-exclusive create red, the conditioned update accepted", p)
	}
	if p := protoRenameRPCs("service S {\n rpc AtomicRenameEntry (A) returns (B) {}\n rpc LookupDirectoryEntry (C) returns (D) {}\n}"); len(p) != 1 {
		t.Fatalf("rename rpc: %v; want red", p)
	}
	if p := recursiveDeletes("x.go", "req := &filerpb.DeleteEntryRequest{IsRecursive: true}"); len(p) != 1 {
		t.Fatalf("recursive delete: %v; want red", p)
	}
	if p := recursiveDeletes("x.go", "IsRecursive: false"); len(p) != 0 {
		t.Fatalf("a non-recursive delete refused: %v", p)
	}
}

// The chunk-conditional update is in the
// inventory, and its condition is its 4th argument.
func TestBlock12StrictChunkConditionalUpdateIsInventoried(t *testing.T) {
	if !recordWriteMethods["UpdateEntryIfChunks"] {
		t.Fatal("UpdateEntryIfChunks is not a record write method: its callers are not scanned")
	}
	if p := checkEntryWrites([]entryWrite{{"core/frontend/chunkstore/fast_path.go", "LayoutStore.writeIfChunks", "UpdateEntryIfChunks", 7, "nil"}}); len(p) != 1 || !strings.Contains(p[0], "writeIfChunks") {
		t.Fatalf("an undeclared UpdateEntryIfChunks caller: %v; want red", p)
	}
	k := "core/frontend/chunkstore/fast_path.go LayoutStore.writeIfChunks UpdateEntryIfChunks"
	declaredEntryWrites[k] = "record update: a control"
	defer delete(declaredEntryWrites, k)
	if p := checkRecordWritesConditional([]entryWrite{{"core/frontend/chunkstore/fast_path.go", "LayoutStore.writeIfChunks", "UpdateEntryIfChunks", 7, "nil"}}); len(p) != 1 {
		t.Fatalf("a record update by UpdateEntryIfChunks with a nil 4th argument: %v; want red", p)
	}
}

// A row names a function only by its whole name: Create is not CreateNamed.
func TestBlock12StrictRowOwnershipNeedsTheWholeName(t *testing.T) {
	trace := "core/p/x.go\tNONE: text-and-tests: BCatalog.CreateNamed writes the named record (TestX)\n"
	if namedOnRow(trace, "core/p/x.go", "Create") || namedOnRow(trace, "core/p/x.go", "BCatalog.Create") {
		t.Fatal("a row naming only CreateNamed owns Create")
	}
	if !namedOnRow(trace, "core/p/x.go", "BCatalog.CreateNamed") || !namedOnRow(trace, "core/p/x.go", "CreateNamed") {
		t.Fatal("the whole name is no longer matched")
	}
}
