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
// itself; " #n" for the n-th of the same primitive there) or
// "fn -> helper" (a helper outside the E9 files that waits), with waits
// naming every wait the helper reaches, each by its own location
// (e9WaitID), which the bound covers.
type e9Wait struct {
	class e9WaitClass
	bound string
	waits []string
}

// Every wait a shared helper reaches, each by its own location
// (e9WaitID). A method is resolved by its name only, so a call such as
// env.start reaches every helper method named start or stop: the lists
// over-approximate, and a new wait in any of them still fails the check.
var (
	// The helpers named stop a process cleanup or a discarded start reaches.
	e9StopWaits = []string{
		"cluster.go:stop: time.After",
		"g5_4_l2_replication_test.go:stop: time.After",
		"mini_process_linux_test.go:assertStopped: time.Sleep",
		"mini_process_linux_test.go:join: time.After",
		"mini_process_linux_test.go:stop: time.After",
		"mini_process_linux_test.go:stopGroup: time.After",
		"mini_process_linux_test.go:stopGroup: time.Sleep",
		"mini_process_linux_test.go:stopGroup: time.Sleep #2",
		"weed_side_by_side_integration_test.go:census: context.WithTimeout",
	}
	// One weed cluster start: each server listening, the first assign, a
	// failed start's servers stopped.
	e9WeedStartWaits = []string{
		"workspace_weed_integration_test.go:startWorkspaceWeedOnce: context.WithTimeout",
		"workspace_weed_integration_test.go:startWorkspaceWeedOnce: time.Sleep",
		"workspace_weed_integration_test.go:stopProcWithin: time.After",
		"workspace_weed_integration_test.go:w4ListeningWithin: net.DialTimeout",
		"workspace_weed_integration_test.go:w4ListeningWithin: time.Sleep",
	}
	// The helpers named start: the holder's start, its layout id, its
	// cleanup and reap.
	e9HolderStartWaits = []string{
		"planned_handoff_integration_test.go:layoutID: context.WithTimeout",
		"planned_handoff_integration_test.go:layoutID: time.Sleep",
		"planned_handoff_integration_test.go:start: WaitDelay",
		"planned_handoff_integration_test.go:start: time.After",
		"planned_handoff_integration_test.go:waitForKilledReap: time.NewTicker",
		"planned_handoff_integration_test.go:waitForKilledReap: time.NewTimer",
		"startup_systemd_integration_test.go:gap1CleanupUnit: context.WithTimeout",
		"startup_systemd_integration_test.go:gap1CleanupUnit: context.WithTimeout #2",
		"startup_systemd_integration_test.go:gap1ReadUnit: context.WithTimeout",
		"startup_systemd_integration_test.go:start: context.WithTimeout",
		"workspace_layout_move_integration_test.go:start: time.After",
	}
	// One sw-block command through the harness ("ops chunk show", "ops
	// chunk snapshots"): 150 s and a 5 s WaitDelay.
	e9CommandWaits = []string{
		"planned_handoff_integration_test.go:run: WaitDelay",
		"planned_handoff_integration_test.go:run: context.WithTimeout",
	}
	// One sw-block command under its caller's context: a 5 s WaitDelay.
	e9RunCLIWaits = []string{"snapshot_ladder_integration_test.go:runCLI: WaitDelay"}
	// One NVMe/TCP command: its socket deadline.
	e9IOCmdWaits = []string{"planned_handoff_integration_test.go:ioCmd: SetDeadline"}
)

// e9Waits joins wait lists.
func e9Waits(lists ...[]string) []string {
	var out []string
	for _, l := range lists {
		out = append(out, l...)
	}
	return out
}

var e9WaitInventory = map[string]e9Wait{
	// Setup: the cluster, the holder and the fault, around the measured
	// steps. A timeout fails the test before or outside a verdict.
	"TestE9RackOutageOnAReleasedStore -> startWorkspaceWeedWith": {e9Setup,
		"before step 1: up to 3 starts x (master listening 20 s + filer listening 30 s + an assign probe 60 s, its last put 5 s, + 0.5 s) + 2 discards x 5 processes x 5 s: about 6.6 min",
		e9Waits(e9WeedStartWaits, e9StopWaits)},
	"TestE9RackOutageOnAReleasedStore -> startHandoffEnvOnCluster": {e9Setup,
		"before step 1: 3 binary builds x (2 min + 5 s WaitDelay; none with prebuilt binaries) + blockmaster's start line 30 s + one 'ops workspace show' 150 s + 5 s + the layout id 60 s + one 10 s try + 0.5 s: about 10.5 min",
		e9Waits(e9HolderStartWaits, e9StopWaits, e9WeedStartWaits, e9CommandWaits, []string{
			"planned_handoff_integration_test.go:newPlannedHandoffHarness: WaitDelay",
			"planned_handoff_integration_test.go:newPlannedHandoffHarness: context.WithTimeout",
			"planned_handoff_integration_test.go:waitLog: time.Sleep",
		})},
	"TestE9RackOutageOnAReleasedStore -> start": {e9Setup,
		"no wait while the test runs: the holder's 5 s WaitDelay and its cleanup's 10 s (then the reap, at most 15 min or the test's deadline) apply when the test ends",
		e9Waits(e9HolderStartWaits, e9StopWaits)},
	"TestE9RackOutageOnAReleasedStore -> adopt": {e9Setup,
		"before step 1: the adoption line 60 s + a healthy primary 60 s (5 s reads, 1 s apart: at most 66 s) + the frontend ready 60 s (2 s reads: at most 63 s): about 189 s",
		[]string{
			"planned_handoff_integration_test.go:poll: time.Sleep",
			"planned_handoff_integration_test.go:waitLog: time.Sleep",
			"planned_handoff_integration_test.go:waitPrimaryAt: http.Client.Timeout",
			"procedure_gate_integration_test.go:frontendReadyAt: http.Client.Timeout",
		}},
	"e9WriteBaseline -> write": {e9Setup,
		"step 1's baseline image, before any answer is judged: one absolute deadline (e9BaselineBound, 5 min) for the dial, all 3072 writes and every retry; each try's socket deadline is the earlier of 60 s and it",
		e9IOCmdWaits},
	"e9WriteBaseline -> flush": {e9Setup, "under the same e9BaselineBound deadline as the baseline's writes", e9IOCmdWaits},
	"TestE9RackOutageOnAReleasedStore -> AwaitMasterSettled": {e9Setup,
		"step 3, before and after the stop, before the witness: 60 s absolute each (BoundedPoll); each request ends by the earlier of 5 s and that deadline",
		[]string{"settled.go:AwaitMasterSettled: context.WithDeadline", "settled.go:MasterSettled: context.WithTimeout"}},
	"TestE9RackOutageOnAReleasedStore -> stopProc": {e9Setup, "step 3, the fault itself: 10 s for the killed volume server to exit",
		[]string{"workspace_weed_integration_test.go:stopProcWithin: time.After"}},
	"await020: context.WithDeadline": {e9Setup,
		"each 020 put ends by the absolute deadline its caller hands: 60 s from the cluster's start (setup), and at step 9 the recovery deadline the 020 recovery assign ran under (3 min from the restart), so step 9's bound is 3 min in all, not 3 + 3; a put observed after it is no recovery and fails the test",
		nil},

	// Bounded: ends by the step's one absolute deadline.
	"assignAs: context.WithDeadline": {e9Bounded,
		"each assign probe's own deadline, which the recorder hands it and scores it against: the earlier of its own bound (020 30 s, control 10 s) and the step's absolute deadline (step 3's 90 s window, less the 10 s control reserve for a 020 probe; step 9's 3 min recovery deadline); the checks with every rack up hand 30 s and 10 s",
		nil},
	"e9DialNVMe: SetDeadline":          {e9Bounded, "the caller's absolute deadline (the write probe's, the guest load's, the baseline's) on both queues' handshake", nil},
	"e9DialNVMe: context.WithDeadline": {e9Bounded, "the caller's absolute deadline on each queue's dial", nil},
	"e9WriteProbeAt: context.WithDeadline": {e9Bounded,
		"the write probe's absolute deadline (step 7: the earlier of 10 s and the 30 s settlement deadline); at it the probe closes what it opened and answers no answer", nil},
	"e9WriteProbeAt -> tryWrite": {e9Bounded,
		"the probe's deadline (ioDeadline from e9DialNVMe): the earlier of 60 s and it; an answer observed after it is late", e9IOCmdWaits},
	"write -> tryWrite": {e9Bounded,
		"e9GuestLoad's write: the earlier of e9IOBound (20 s) and the load's absolute deadline (e9LoadBound); a result observed after it, or a timeout at it, is late", e9IOCmdWaits},
	"e9GuestLoad -> tryFlush": {e9Bounded, "as the guest load's writes: the earlier of e9IOBound and the load's deadline", e9IOCmdWaits},
	"e9CLIBy: context.WithDeadline": {e9Bounded,
		"the step's absolute deadline on the CLI's context, at most e9AnswerBound (8 min) from the call; an answer observed after it is no_answer (e9Now)", nil},
	"e9CLIBy -> runCLI": {e9Bounded,
		"the step's absolute deadline on the CLI's context, + up to 5 s WaitDelay for its pipes after the kill; an answer observed after the deadline is no_answer (e9Now)", e9RunCLIWaits},
	"e9HandleBy: context.WithDeadline": {e9Bounded,
		"the step's absolute deadline, at most e9AnswerBound (8 min) from the call, on every request and the wait between handle reads; no final answer by it is no_answer", nil},
	"e9SnapshotBy: context.WithDeadline": {e9Bounded,
		"the step's absolute deadline, at most e9AnswerBound (8 min) from the call, on every request and the wait between handle reads; no final answer by it, or one read after it, is no_answer", nil},

	// Deciding: an assertion reads the answer; its time is not asserted.
	"head -> command": {e9Deciding,
		"150 s + 5 s WaitDelay per 'ops chunk show'; HEAD is asserted at steps 1, 7 (before and after the detach), 8 and 11; no answer fails the test", e9CommandWaits},
	"e9SnapshotRoot -> snapshots": {e9Deciding,
		"150 s + 5 s WaitDelay per 'ops chunk snapshots'; the baseline root and step 8's root are compared; no answer fails the test", e9CommandWaits},
	"e9SnapshotDependents -> snapshots": {e9Deciding,
		"150 s + 5 s WaitDelay; step 6 asserts the pending target among the dependents (step 12 only logs them); no answer fails the test", e9CommandWaits},
	"e9SnapshotListed -> snapshots": {e9Deciding,
		"150 s + 5 s WaitDelay; step 10 asserts the resumed snapshot listed; no answer fails the test", e9CommandWaits},
	"e9WrittenLSN: http.Client.Timeout": {e9Deciding,
		"30 s for the whole request and body; step 7's read sets the position step 11 asserts (step 3's is logged only); no answer fails the test; read later it can only be higher, a stricter floor", nil},

	// Diagnostic: printed only.
	"snapList: context.WithTimeout": {e9Diagnostic, "1 min per listing, + the CLI's 5 s WaitDelay; printed in the step logs only", nil},
	"snapList -> listSnapshots":     {e9Diagnostic, "runCLI under snapList's 1 min context, + 5 s WaitDelay; printed in the step logs only", e9RunCLIWaits},
	"e9ReadOrphans: context.WithDeadline": {e9Diagnostic,
		"e9OrphanBound (150 s: the CLI's 2 min pass + 30 s) on the orphan read's context; no answer by it is a log line, never a failure", nil},
	"e9Orphans -> runCLI": {e9Diagnostic,
		"runCLI under e9ReadOrphans' 150 s context, + 5 s WaitDelay; the orphan counts of steps 1 and 8 are printed only, and no answer is a log line, never a failure", e9RunCLIWaits},
}

// e9ReachedWaits lists the inventory keys of the waits the E9 files reach,
// each with where it is ("file:line") and, for a helper, every wait it
// reaches with the path to it.
func e9ReachedWaits(t *testing.T) map[string]e9Reached {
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
	missing, stale, bad := e9InventoryProblems(e9ReachedWaits(t), e9WaitInventory)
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
	"context.WithTimeout": true, "context.WithDeadline": true, "net.DialTimeout": true,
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

// e9Func is one helper function: its body, where it is declared (file
// and name, which name each of its waits), and its file's imports.
type e9Func struct {
	body       ast.Node
	pkg        string
	file, name string
	imports    map[string]bool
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

// e9Reached is one reached entry: where it is, and for a helper every
// wait it reaches, each named by its own location (e9WaitID) with the path
// to it.
type e9Reached struct {
	where string
	waits map[string]string
}

// e9WaitID names one wait by its own location: the file and the function
// it is written in, its primitive, and, for the second and later of the
// same primitive in that function, its ordinal ("x.go:run: time.Sleep #2").
// Line numbers are not part of it, so an edit elsewhere does not move it.
func e9WaitID(file, fn, prim string, n int) string {
	id := file + ":" + fn + ": " + prim
	if n > 1 {
		id += " #" + itoa(n)
	}
	return id
}

// e9Reach maps each wait the E9 files reach to its entry: a wait in an E9
// function ("fn: primitive", with an ordinal for the second and later of
// the same primitive in fn) or a helper outside the E9 files that waits
// ("fn -> helper"), with every wait the helper reaches, through any depth
// of calls. A call from an E9 function to another E9 function is not
// followed: the callee is checked as itself.
func e9Reach(fset *token.FileSet, e9, helpers []*ast.File) map[string]e9Reached {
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
		file := filepath.Base(fset.Position(f.Pos()).Filename)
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
			funcs[key] = append(funcs[key], &e9Func{body: fd.Body, pkg: f.Name.Name, file: file, name: fd.Name.Name, imports: imports})
		}
	}
	for _, f := range helpers {
		index(f, nil)
	}
	inE9 := map[string]bool{}
	for _, f := range e9 {
		index(f, inE9)
	}
	short := func(key string) string { return key[strings.Index(key, ":")+1:] }
	// waits is every wait key reaches, through any depth of calls, each
	// with the first path found to it.
	waits := func(key string) map[string]string {
		out := map[string]string{}
		type step struct{ key, path string }
		seen := map[string]bool{}
		queue := []step{{key, short(key)}}
		for len(queue) > 0 {
			s := queue[0]
			queue = queue[1:]
			if seen[s.key] {
				continue
			}
			seen[s.key] = true
			for _, fn := range funcs[s.key] {
				n := map[string]int{}
				for _, p := range e9Primitives(fn.body, fn.imports) {
					prim := e9PrimitiveName(p, fn.imports)
					n[prim]++
					id := e9WaitID(fn.file, fn.name, prim, n[prim])
					if _, ok := out[id]; !ok {
						out[id] = s.path + ": " + prim + " at " + e9Pos(fset, p)
					}
					return out // the first wait found stands for the helper
				}
				ast.Inspect(fn.body, func(m ast.Node) bool {
					if call, ok := m.(*ast.CallExpr); ok {
						for _, k := range e9CallKeys(call, fn.pkg, fn.imports, fields) {
							if !seen[k] && len(funcs[k]) > 0 {
								queue = append(queue, step{k, s.path + " -> " + short(k)})
							}
						}
					}
					return true
				})
			}
		}
		return out
	}
	out := map[string]e9Reached{}
	for _, f := range e9 {
		imports := e9Imports(f)
		var walk func(n ast.Node, fn string)
		walk = func(n ast.Node, fn string) {
			direct := map[string]int{}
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
						if w := waits(k); len(w) > 0 {
							key := fn + " -> " + short(k)
							r, ok := out[key]
							if !ok {
								r = e9Reached{where: e9Pos(fset, x), waits: map[string]string{}}
							}
							for id, path := range w {
								r.waits[id] = path
							}
							out[key] = r
						}
					}
				}
				if p := e9PrimitiveName(m, imports); p != "" {
					direct[p]++
					key := fn + ": " + p
					if direct[p] > 1 {
						key += " #" + itoa(direct[p])
					}
					out[key] = e9Reached{where: e9Pos(fset, m)}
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

// e9InventoryProblems compares what the E9 files reach with an inventory:
// a reached entry it does not list, a wait inside a listed helper that the
// entry does not name (each wait is keyed by its own location, so a new
// wait inside an already-listed helper is caught), an entry or a named
// wait the code no longer reaches, and an entry without a class or bound.
func e9InventoryProblems(reached map[string]e9Reached, inv map[string]e9Wait) (missing, stale, bad []string) {
	for k, r := range reached {
		w, ok := inv[k]
		if !ok {
			missing = append(missing, k+" ("+r.where+")")
			continue
		}
		listed := map[string]bool{}
		for _, id := range w.waits {
			listed[id] = true
		}
		for id, path := range r.waits {
			if !listed[id] {
				missing = append(missing, k+" reaches "+id+" ("+r.where+": "+path+")")
			}
		}
		for _, id := range w.waits {
			if _, ok := r.waits[id]; !ok {
				stale = append(stale, k+" names "+id)
			}
		}
	}
	for k, w := range inv {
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
	return missing, stale, bad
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
	if w := got["snapList -> read"].waits["h.go:run: WaitDelay"]; !strings.Contains(w, "read -> run: WaitDelay") {
		t.Fatalf("snapList -> read reached %v; want the path to run's WaitDelay", got["snapList -> read"].waits)
	}
	// Every wait a helper reaches is named by its own location, two calls
	// deep included: run's WaitDelay and its context timeout both.
	if w := got["snapList -> read"].waits; len(w) != 2 || w["h.go:run: context.WithTimeout"] == "" {
		t.Fatalf("snapList -> read reached %v; want run's WaitDelay and context.WithTimeout", w)
	}
}

// The inventory keys every reached wait by its own location: a wait added
// inside a helper an entry already lists (beside the one it had, or a
// second of the same kind, or one call deeper), or a second wait of the
// same kind in an E9 function, fails the check against the inventory that
// matched the code before; so does a listed wait the code no longer
// reaches.
func TestE9WaitInventoryKeysEachWait(t *testing.T) {
	const e9src = `package main_test
import "time"
func a() { time.Sleep(time.Second) }
func b() { snapList := func() { h.read() }; snapList() }
`
	const helperSrc = `package main_test
import ("os/exec"; "time")
func (h *harness) read() { run() }
func run() { cmd := exec.Command("x"); cmd.WaitDelay = time.Second; deeper() }
func deeper() {}
`
	reach := func(e9src, helperSrc string) map[string]e9Reached {
		fset := token.NewFileSet()
		e9f, err := parser.ParseFile(fset, "x.go", e9src, 0)
		if err != nil {
			t.Fatal(err)
		}
		hf, err := parser.ParseFile(fset, "h.go", helperSrc, 0)
		if err != nil {
			t.Fatal(err)
		}
		return e9Reach(fset, []*ast.File{e9f}, []*ast.File{hf})
	}
	inv := map[string]e9Wait{
		"a: time.Sleep":    {e9Bounded, "x", nil},
		"snapList -> read": {e9Diagnostic, "x", []string{"h.go:run: WaitDelay"}},
	}
	if m, s, b := e9InventoryProblems(reach(e9src, helperSrc), inv); len(m)+len(s)+len(b) > 0 {
		t.Fatalf("the inventory that matches the code: missing %q stale %q bad %q", m, s, b)
	}
	cases := []struct {
		name, e9src, helperSrc, want string
	}{
		{"a sleep added inside a listed helper", e9src,
			strings.Replace(helperSrc, "deeper() }", "deeper(); time.Sleep(time.Second) }", 1), "h.go:run: time.Sleep"},
		{"a second WaitDelay inside a listed helper", e9src,
			strings.Replace(helperSrc, "deeper() }", "deeper(); cmd.WaitDelay = time.Minute }", 1), "h.go:run: WaitDelay #2"},
		{"a wait one call deeper inside a listed helper", e9src,
			strings.Replace(helperSrc, "func deeper() {}", "func deeper() { time.Sleep(time.Second) }", 1), "h.go:deeper: time.Sleep"},
		{"a second sleep in an E9 function", strings.Replace(e9src, "time.Sleep(time.Second) }", "time.Sleep(time.Second); time.Sleep(time.Second) }", 1),
			helperSrc, "a: time.Sleep #2"},
	}
	for _, c := range cases {
		m, _, _ := e9InventoryProblems(reach(c.e9src, c.helperSrc), inv)
		if !strings.Contains(strings.Join(m, "\n"), c.want) {
			t.Errorf("%s: the check reported missing %q; want %s named", c.name, m, c.want)
		}
	}
	gone := strings.Replace(helperSrc, `cmd.WaitDelay = time.Second; `, "", 1)
	if _, s, _ := e9InventoryProblems(reach(e9src, gone), inv); len(s) == 0 {
		t.Errorf("a listed helper whose only wait is gone: no stale entry reported")
	}
}
