package main_test

// The reachable-wait inventory of the E9 rack outage test. Every wait the
// E9 files reach, directly or through a helper of this package or of
// internal/weedtest, is named here with its class and its bound; the check
// below fails on a wait the inventory does not list and on an entry that
// no longer matches the code, so the inventory projects the code.
//
// A wait is a relative clock (a sleep, a timer, a context timeout, a dial
// timeout), a socket deadline, an exec WaitDelay, or an http.Client
// timeout. weedtest.BoundedPoll is not one: it sleeps only through the
// clock it is handed and clamps each pause to its absolute deadline.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// e9WaitFiles are the E9 files that wait on the product. The controls'
// fixtures (local stand-in servers) are not among them.
var e9WaitFiles = []string{"e9_rack_outage_integration_test.go", "e9_rack_outage_witness_test.go"}

// e9WaitClass is how a wait bears on the verdict.
type e9WaitClass string

const (
	// e9Bounded: ends by the step's one absolute deadline; an answer
	// observed after it is no answer.
	e9Bounded e9WaitClass = "bounded"
	// e9Setup: builds or changes the cluster around the measured steps; a
	// timeout fails the test as setup, never a verdict on the product.
	e9Setup e9WaitClass = "setup"
	// e9Diagnostic: printed in a step's log only; no assertion reads it.
	e9Diagnostic e9WaitClass = "diagnostic"
	// e9Deciding: an assertion reads its answer (a state read after the
	// step's answer; its time is not asserted). No answer within its bound
	// fails the test, never passes it.
	e9Deciding e9WaitClass = "deciding"
)

// e9Wait is one inventory entry: the class and the bound of a wait an E9
// function reaches, keyed "fn: primitive" (a wait in the E9 function
// itself) or "fn -> helper" (a helper outside the E9 files that waits).
type e9Wait struct {
	class e9WaitClass
	bound string
}

var e9WaitInventory = map[string]e9Wait{
	// Setup: the cluster, the holder and the fault, around the measured
	// steps. A timeout fails the test before or outside a verdict.
	"TestE9RackOutageOnAReleasedStore -> startWorkspaceWeedWith": {e9Setup,
		"before step 1: up to 3 starts x (master listening 20 s + filer listening 30 s + an assign probe 60 s, its last put 5 s, + 0.5 s) + 2 discards x 5 processes x 5 s: about 6.6 min"},
	"TestE9RackOutageOnAReleasedStore -> startHandoffEnvOnCluster": {e9Setup,
		"before step 1: 3 binary builds x (2 min + 5 s WaitDelay; none with prebuilt binaries) + blockmaster's start line 30 s + one 'ops workspace show' 150 s + 5 s + the layout id 60 s + one 10 s try + 0.5 s: about 10.5 min"},
	"TestE9RackOutageOnAReleasedStore -> start": {e9Setup,
		"no wait while the test runs: the holder's 5 s WaitDelay and its cleanup's 10 s (then the reap, at most 15 min or the test's deadline) apply when the test ends"},
	"TestE9RackOutageOnAReleasedStore -> adopt": {e9Setup,
		"before step 1: the adoption line 60 s + a healthy primary 60 s (5 s reads, 1 s apart: at most 66 s) + the frontend ready 60 s (2 s reads: at most 63 s): about 189 s"},
	"e9WriteBaseline -> write": {e9Setup,
		"step 1's baseline image, before any answer is judged: one absolute deadline (e9BaselineBound, 5 min) for the dial, all 3072 writes and every retry; each try's socket deadline is the earlier of 60 s and it"},
	"e9WriteBaseline -> flush": {e9Setup, "under the same e9BaselineBound deadline as the baseline's writes"},
	"TestE9RackOutageOnAReleasedStore -> AwaitMasterSettled": {e9Setup,
		"step 3, before and after the stop, before the witness: 60 s absolute each (BoundedPoll); each request ends by the earlier of 5 s and that deadline"},
	"TestE9RackOutageOnAReleasedStore -> stopProc": {e9Setup, "step 3, the fault itself: 10 s for the killed volume server to exit"},

	// Bounded: ends by the step's one absolute deadline.
	"e9DialNVMe: SetDeadline": {e9Bounded, "the caller's absolute deadline (the write probe's, the guest load's, the baseline's) on both queues' dial and handshake"},
	"e9WriteProbeAt -> tryWrite": {e9Bounded,
		"the probe's deadline (ioDeadline from e9DialNVMe): the earlier of 60 s and it; an answer observed after it is late"},
	"write -> tryWrite": {e9Bounded,
		"e9GuestLoad's write: the earlier of e9IOBound (20 s) and the load's absolute deadline (e9LoadBound); a result observed after it, or a timeout at it, is late"},
	"e9GuestLoad -> tryFlush": {e9Bounded, "as the guest load's writes: the earlier of e9IOBound and the load's deadline"},
	"e9CLIBy -> runCLI": {e9Bounded,
		"the step's absolute deadline on the CLI's context, + up to 5 s WaitDelay for its pipes after the kill; an answer observed after the deadline is no_answer (e9Now)"},

	// Deciding: an assertion reads the answer; its time is not asserted.
	"head -> command": {e9Deciding,
		"150 s + 5 s WaitDelay per 'ops chunk show'; HEAD is asserted at steps 1, 7 (before and after the detach), 8 and 11; no answer fails the test"},
	"e9SnapshotRoot -> snapshots": {e9Deciding,
		"150 s + 5 s WaitDelay per 'ops chunk snapshots'; the baseline root and step 8's root are compared; no answer fails the test"},
	"e9SnapshotDependents -> snapshots": {e9Deciding,
		"150 s + 5 s WaitDelay; step 6 asserts the pending target among the dependents (step 12 only logs them); no answer fails the test"},
	"e9SnapshotListed -> snapshots": {e9Deciding,
		"150 s + 5 s WaitDelay; step 10 asserts the resumed snapshot listed; no answer fails the test"},
	"e9WrittenLSN: http.Client.Timeout": {e9Deciding,
		"30 s for the whole request and body; step 7's read sets the position step 11 asserts (step 3's is logged only); no answer fails the test; read later it can only be higher, a stricter floor"},

	// Diagnostic: printed only.
	"snapList: context.WithTimeout": {e9Diagnostic, "1 min per listing, + the CLI's 5 s WaitDelay; printed in the step logs only"},
	"snapList -> listSnapshots":     {e9Diagnostic, "runCLI under snapList's 1 min context, + 5 s WaitDelay; printed in the step logs only"},
	"e9Orphans -> run": {e9Diagnostic,
		"150 s + 5 s WaitDelay ('ops chunk verify --orphans --timeout 2m'); the orphan counts of steps 1 and 8 are printed only"},
}

// e9ReachedWaits lists the inventory keys of the waits the E9 files reach,
// each with where it is ("file:line") and, for a helper, the path to the
// wait it reaches.
func e9ReachedWaits(t *testing.T) map[string]string {
	t.Helper()
	fset := token.NewFileSet()
	var e9, helpers []*ast.File
	for _, name := range e9WaitFiles {
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		e9 = append(e9, f)
	}
	dirs := []string{".", filepath.Join("..", "..", "internal", "weedtest")}
	for _, dir := range dirs {
		names, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			if e9IsWaitFile(name) {
				continue
			}
			f, err := parser.ParseFile(fset, name, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			// The helpers an E9 file can call: this package's external
			// tests, and weedtest's own code (not its tests).
			if f.Name.Name == "main_test" || f.Name.Name == "weedtest" && !strings.HasSuffix(name, "_test.go") {
				helpers = append(helpers, f)
			}
		}
	}
	if _, err := os.Stat(dirs[1]); err != nil {
		t.Fatal(err)
	}
	return e9Reach(fset, e9, helpers)
}

func e9IsWaitFile(name string) bool {
	for _, w := range e9WaitFiles {
		if filepath.Base(name) == w && filepath.Dir(name) == "." {
			return true
		}
	}
	return false
}

func TestE9WaitInventoryProjectsTheCode(t *testing.T) {
	reached := e9ReachedWaits(t)
	var missing, stale, bad []string
	for k, where := range reached {
		if _, ok := e9WaitInventory[k]; !ok {
			missing = append(missing, k+" ("+where+")")
		}
	}
	for k, w := range e9WaitInventory {
		if _, ok := reached[k]; !ok {
			stale = append(stale, k)
		}
		switch w.class {
		case e9Bounded, e9Setup, e9Diagnostic, e9Deciding:
		default:
			bad = append(bad, k+": class "+string(w.class))
		}
		if w.bound == "" {
			bad = append(bad, k+": no bound")
		}
	}
	sort.Strings(missing)
	sort.Strings(stale)
	sort.Strings(bad)
	if len(missing) > 0 {
		t.Errorf("waits the E9 files reach that the inventory does not list (bound them by the step's absolute deadline, or list each with its class and bound in e9WaitInventory):\n  %s", strings.Join(missing, "\n  "))
	}
	if len(stale) > 0 {
		t.Errorf("inventory entries the code no longer reaches:\n  %s", strings.Join(stale, "\n  "))
	}
	if len(bad) > 0 {
		t.Errorf("inventory entries without a class or bound:\n  %s", strings.Join(bad, "\n  "))
	}
}

// e9WaitPrimitives are the calls that start their own clock.
var e9WaitPrimitives = map[string]bool{
	"time.Sleep": true, "time.After": true, "time.AfterFunc": true, "time.NewTimer": true, "time.Tick": true, "time.NewTicker": true,
	"context.WithTimeout": true, "net.DialTimeout": true,
}

// e9Primitives lists the waits in n: "primitive" for each, with its
// position. A function literal inside n is part of n.
func e9Primitives(n ast.Node, imports map[string]bool) []ast.Node {
	var out []ast.Node
	ast.Inspect(n, func(m ast.Node) bool {
		if e9PrimitiveName(m, imports) != "" {
			out = append(out, m)
		}
		return true
	})
	return out
}

// e9PrimitiveName names the wait m is, or "".
func e9PrimitiveName(m ast.Node, imports map[string]bool) string {
	switch x := m.(type) {
	case *ast.CallExpr:
		sel, ok := x.Fun.(*ast.SelectorExpr)
		if !ok {
			return ""
		}
		if pkg, ok := sel.X.(*ast.Ident); ok && imports[pkg.Name] {
			if call := pkg.Name + "." + sel.Sel.Name; e9WaitPrimitives[call] {
				return call
			}
			return ""
		}
		switch sel.Sel.Name {
		case "SetDeadline", "SetReadDeadline", "SetWriteDeadline":
			return sel.Sel.Name
		}
	case *ast.AssignStmt:
		for _, l := range x.Lhs {
			if sel, ok := l.(*ast.SelectorExpr); ok && sel.Sel.Name == "WaitDelay" {
				return "WaitDelay"
			}
		}
	case *ast.CompositeLit:
		sel, ok := x.Type.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "Client" {
			return ""
		}
		if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != "http" {
			return ""
		}
		for _, e := range x.Elts {
			if kv, ok := e.(*ast.KeyValueExpr); ok {
				if id, ok := kv.Key.(*ast.Ident); ok && id.Name == "Timeout" {
					return "http.Client.Timeout"
				}
			}
		}
	}
	return ""
}

// e9Func is one helper function: its body, and the names it is called by.
type e9Func struct {
	body    ast.Node
	pkg     string
	imports map[string]bool
}

// e9Imports is the set of names f's imports bind.
func e9Imports(f *ast.File) map[string]bool {
	m := map[string]bool{}
	for _, imp := range f.Imports {
		p := strings.Trim(imp.Path.Value, `"`)
		name := p[strings.LastIndex(p, "/")+1:]
		if imp.Name != nil {
			name = imp.Name.Name
		}
		m[name] = true
	}
	return m
}

// e9CallKeys are the helper keys call may run: the function it calls and
// each function value it hands on (a method value such as c.tryFlush
// passed as an argument runs later; an argument that names a struct
// field, a value, is not followed). A key is "pkg:fn" for a function,
// "method:name" for a method (any receiver: resolved by name only, which
// over-approximates).
func e9CallKeys(call *ast.CallExpr, pkg string, imports, fields map[string]bool) []string {
	var keys []string
	for i, e := range append([]ast.Expr{call.Fun}, call.Args...) {
		if sel, ok := e.(*ast.SelectorExpr); ok && i > 0 && fields[sel.Sel.Name] {
			continue
		}
		switch f := e.(type) {
		case *ast.Ident:
			keys = append(keys, pkg+":"+f.Name)
		case *ast.SelectorExpr:
			if id, ok := f.X.(*ast.Ident); ok && imports[id.Name] {
				if id.Name == "weedtest" {
					keys = append(keys, "weedtest:"+f.Sel.Name)
				}
				continue // another package: not followed
			}
			keys = append(keys, "method:"+f.Sel.Name)
		}
	}
	return keys
}

// e9Reach maps each wait the E9 files reach to where it is. A call from an
// E9 function to another E9 function is not followed: the callee is
// checked as itself.
func e9Reach(fset *token.FileSet, e9, helpers []*ast.File) map[string]string {
	fields := map[string]bool{}
	for _, f := range append(append([]*ast.File(nil), e9...), helpers...) {
		ast.Inspect(f, func(n ast.Node) bool {
			if st, ok := n.(*ast.StructType); ok {
				for _, fl := range st.Fields.List {
					for _, id := range fl.Names {
						fields[id.Name] = true
					}
				}
			}
			return true
		})
	}
	funcs := map[string][]*e9Func{}
	index := func(f *ast.File, skip map[string]bool) {
		imports := e9Imports(f)
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			key := f.Name.Name + ":" + fd.Name.Name
			if fd.Recv != nil {
				key = "method:" + fd.Name.Name
			}
			if skip != nil {
				skip[key] = true
				continue
			}
			funcs[key] = append(funcs[key], &e9Func{body: fd.Body, pkg: f.Name.Name, imports: imports})
		}
	}
	for _, f := range helpers {
		index(f, nil)
	}
	inE9 := map[string]bool{}
	for _, f := range e9 {
		index(f, inE9)
	}
	// waits says how key reaches a wait ("" when it does not).
	memo := map[string]string{}
	var waits func(key string) string
	waits = func(key string) string {
		if w, ok := memo[key]; ok {
			return w
		}
		memo[key] = "" // a cycle reaches nothing new
		for _, fn := range funcs[key] {
			for _, p := range e9Primitives(fn.body, fn.imports) {
				w := strings.TrimPrefix(key, fn.pkg+":") + ": " + e9PrimitiveName(p, fn.imports) + " at " + e9Pos(fset, p)
				memo[key] = w
				return w
			}
		}
		for _, fn := range funcs[key] {
			found := ""
			ast.Inspect(fn.body, func(m ast.Node) bool {
				call, ok := m.(*ast.CallExpr)
				if !ok || found != "" {
					return found == ""
				}
				for _, k := range e9CallKeys(call, fn.pkg, fn.imports, fields) {
					if w := waits(k); w != "" {
						found = strings.TrimPrefix(key, fn.pkg+":") + " -> " + w
						return false
					}
				}
				return true
			})
			if found != "" {
				memo[key] = found
				return found
			}
		}
		return ""
	}
	out := map[string]string{}
	for _, f := range e9 {
		imports := e9Imports(f)
		var walk func(n ast.Node, fn string)
		walk = func(n ast.Node, fn string) {
			ast.Inspect(n, func(m ast.Node) bool {
				switch x := m.(type) {
				case *ast.AssignStmt:
					for i, r := range x.Rhs {
						if lit, ok := r.(*ast.FuncLit); ok && i < len(x.Lhs) {
							if id, ok := x.Lhs[i].(*ast.Ident); ok {
								walk(lit.Body, id.Name)
								x.Rhs[i] = &ast.BadExpr{} // walked under its own name
							}
						}
					}
				case *ast.CallExpr:
					for _, k := range e9CallKeys(x, "main_test", imports, fields) {
						if inE9[k] {
							continue
						}
						if w := waits(k); w != "" {
							out[fn+" -> "+k[strings.Index(k, ":")+1:]] = e9Pos(fset, x) + ": " + w
						}
					}
				}
				if p := e9PrimitiveName(m, imports); p != "" {
					out[fn+": "+p] = e9Pos(fset, m)
				}
				return true
			})
		}
		for _, d := range f.Decls {
			if fd, ok := d.(*ast.FuncDecl); ok && fd.Body != nil {
				walk(fd.Body, fd.Name.Name)
			}
		}
	}
	return out
}

func e9Pos(fset *token.FileSet, n ast.Node) string {
	p := fset.Position(n.Pos())
	return filepath.Base(p.Filename) + ":" + itoa(p.Line)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

// The check's own control: a direct wait, a wait reached through a helper
// (two calls deep, a method), an exec WaitDelay, an http.Client timeout and
// a socket deadline are each found under the E9 function that reaches
// them, as is a waiting method handed on as a function value; a clock
// handed on (time.Sleep), or a struct field named like a waiting method,
// is no wait; a call between
// E9 functions is not followed; BoundedPoll-style polling through a handed
// clock is no wait.
func TestE9ReachedWaitsControl(t *testing.T) {
	const e9src = `package main_test
import ("fmt"; "net/http"; "time")
func a() { time.Sleep(time.Second) }
func b() { snapList := func() { h.read() }; snapList() }
func c() { poll(time.Now, time.Sleep) }
func d() { other := func() { _ = &http.Client{Timeout: time.Second} }; other(); a() }
func e(conn interface{ SetDeadline(time.Time) error }, by time.Time) { _ = conn.SetDeadline(by); clean() }
func f(c *x) { load(c.flushNow) }
type lsn struct{ read int }
func g(l lsn) { fmt.Sprint(l.read) }
`
	const helperSrc = `package main_test
import ("context"; "os/exec"; "time")
func (h *harness) read() { run() }
func run() { cmd := exec.Command("x"); cmd.WaitDelay = time.Second; _, c := context.WithTimeout(context.Background(), time.Minute); c() }
func poll(now func() time.Time, sleep func(time.Duration)) { sleep(0) }
func clean() {}
func load(func()) {}
func (c *x) flushNow() { _ = c.conn.SetDeadline(time.Now().Add(time.Minute)) }
`
	fset := token.NewFileSet()
	e9f, err := parser.ParseFile(fset, "x.go", e9src, 0)
	if err != nil {
		t.Fatal(err)
	}
	hf, err := parser.ParseFile(fset, "h.go", helperSrc, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := e9Reach(fset, []*ast.File{e9f}, []*ast.File{hf})
	var keys []string
	for k := range got {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	want := "a: time.Sleep;e: SetDeadline;f -> flushNow;other: http.Client.Timeout;snapList -> read"
	if strings.Join(keys, ";") != want {
		t.Fatalf("found %q, want %q (%v)", strings.Join(keys, ";"), want, got)
	}
	if w := got["snapList -> read"]; !strings.Contains(w, "read -> run: WaitDelay") {
		t.Fatalf("snapList -> read reached %q; want the path to run's WaitDelay", w)
	}
}
