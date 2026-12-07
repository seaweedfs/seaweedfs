package main_test

// The E9 rack outage test waits only through weedtest.BoundedPoll (one
// absolute deadline; every request and pause clamped to it; an answer
// observed after it does not count). This check fails on any relative wait
// in the E9 files outside it, so a new loop cannot slip back in. A
// diagnostic-only read is allowed by name, with the reason it never
// decides a verdict.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"strings"
	"testing"
)

// e9WaitFiles are the E9 files that wait on the product. The controls'
// fixtures (local stand-in servers) are not among them.
var e9WaitFiles = []string{"e9_rack_outage_integration_test.go", "e9_rack_outage_witness_test.go"}

// e9BannedWaits are the relative waits: each starts its own clock.
var e9BannedWaits = map[string]bool{
	"time.Sleep": true, "time.After": true, "time.NewTimer": true, "time.Tick": true, "time.NewTicker": true,
	"context.WithTimeout": true,
}

// e9DiagnosticWaits are the functions allowed a relative wait, each with
// why it never decides a verdict.
var e9DiagnosticWaits = map[string]string{
	"snapList": "a snapshot listing printed in the step logs only; no assertion reads it",
}

func TestE9WaitsOnlyThroughBoundedPoll(t *testing.T) {
	fset := token.NewFileSet()
	var found []string
	for _, name := range e9WaitFiles {
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range e9RelativeWaits(fset, f) {
			found = append(found, w)
		}
	}
	sort.Strings(found)
	if len(found) > 0 {
		t.Fatalf("relative waits outside weedtest.BoundedPoll in the E9 files (use BoundedPoll with the step's absolute deadline, or name a diagnostic-only read in e9DiagnosticWaits):\n  %s", strings.Join(found, "\n  "))
	}
}

// e9RelativeWaits lists the banned calls in f as "file:line in fn: call",
// skipping those inside a function e9DiagnosticWaits names (a declared
// function, or a function literal assigned to that name).
func e9RelativeWaits(fset *token.FileSet, f *ast.File) []string {
	var out []string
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
				sel, ok := x.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				pkg, ok := sel.X.(*ast.Ident)
				if !ok {
					return true
				}
				call := pkg.Name + "." + sel.Sel.Name
				if e9BannedWaits[call] {
					if _, allowed := e9DiagnosticWaits[fn]; !allowed {
						p := fset.Position(x.Pos())
						out = append(out, p.Filename+":"+itoa(p.Line)+" in "+fn+": "+call)
					}
				}
			}
			return true
		})
	}
	for _, d := range f.Decls {
		if fd, ok := d.(*ast.FuncDecl); ok && fd.Body != nil {
			walk(fd.Body, fd.Name.Name)
		}
	}
	return out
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

// The check's own control: a relative wait is found, the same wait in a
// named diagnostic read is not, and a function value passed as a clock is
// not a call.
func TestE9RelativeWaitsControl(t *testing.T) {
	const src = `package p
import ("context"; "time")
func a() { time.Sleep(time.Second) }
func b() { snapList := func() { ctx, c := context.WithTimeout(context.Background(), time.Minute); _ = ctx; c() }; snapList() }
func c() { poll(time.Now, time.Sleep) }
func d() { other := func() { <-time.After(time.Second) }; other() }
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(e9RelativeWaits(fset, f), ";")
	if got != "x.go:3 in a: time.Sleep;x.go:6 in other: time.After" {
		t.Fatalf("found %q", got)
	}
}
