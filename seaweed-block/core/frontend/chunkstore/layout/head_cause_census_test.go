package layout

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

// TestEveryHeadWriteIsACensusRow: every production call that writes a HEAD
// names its cause as a census constant, or forwards the cause parameter of
// the function it is in; and every census row has at least one writer. A
// new writer cannot land without its row, and a row cannot outlive its
// writer.
func TestEveryHeadWriteIsACensusRow(t *testing.T) {
	root := repoRoot(t)
	used := map[HeadWriteCause][]string{}
	var bad []string
	fset := token.NewFileSet()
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
			for _, decl := range f.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				forwards := hasCauseParam(fn)
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					name := calleeName(call.Fun)
					w, writer := headWriters[name]
					idx := w.cause
					if !writer || len(call.Args) != w.args {
						return true // not a HEAD write, or another function of that name
					}
					at := rel + ":" + itoa(fset.Position(call.Pos()).Line)
					switch arg := call.Args[idx].(type) {
					case *ast.Ident:
						if arg.Name == "cause" && forwards {
							return true // forwarded: the caller of fn names the row
						}
						if strings.HasPrefix(arg.Name, "Cause") {
							used[HeadWriteCause(causeValue(arg.Name))] = append(used[HeadWriteCause(causeValue(arg.Name))], at)
							return true
						}
					case *ast.SelectorExpr:
						if strings.HasPrefix(arg.Sel.Name, "Cause") {
							used[HeadWriteCause(causeValue(arg.Sel.Name))] = append(used[HeadWriteCause(causeValue(arg.Sel.Name))], at)
							return true
						}
					}
					bad = append(bad, at+" "+name+": the cause is not a census constant")
					return true
				})
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, b := range bad {
		t.Error(b)
	}
	known := map[HeadWriteCause]bool{}
	for _, c := range HeadWriteCauses {
		known[c] = true
		if len(used[c]) == 0 {
			t.Errorf("census row %q has no writer", c)
		}
	}
	var rows []string
	for c, at := range used {
		if !known[c] {
			t.Errorf("cause %q at %v is not a census row", c, at)
		}
		sort.Strings(at)
		rows = append(rows, string(c)+": "+strings.Join(at, ", "))
	}
	sort.Strings(rows)
	t.Logf("HEAD writers by census row:\n%s", strings.Join(rows, "\n"))
}

// causeValue maps a constant's name to its value through the census.
func causeValue(name string) string {
	for c, n := range causeNames {
		if n == name {
			return string(c)
		}
	}
	return "unknown constant " + name
}

var causeNames = map[HeadWriteCause]string{
	CauseCreate: "CauseCreate", CauseClaim: "CauseClaim", CauseStartRollbackSnap: "CauseStartRollbackSnap",
	CauseStartRollbackClean: "CauseStartRollbackClean", CauseSessionBegin: "CauseSessionBegin",
	CauseSessionRollback: "CauseSessionRollback", CauseCommit: "CauseCommit",
	CauseSnapshotUnchanged: "CauseSnapshotUnchanged", CauseStopAbort: "CauseStopAbort",
	CauseCleanBegin: "CauseCleanBegin", CauseCleanEnd: "CauseCleanEnd", CauseSnapshotRetire: "CauseSnapshotRetire",
	CauseSnapshotDelete: "CauseSnapshotDelete", CauseDependentAdd: "CauseDependentAdd",
	CauseDeleteMarking: "CauseDeleteMarking", CauseDeleteDone: "CauseDeleteDone",
	CauseDependentRelease: "CauseDependentRelease", CauseTombstone: "CauseTombstone",
}

// Every census value has a constant name above, and only those.
func TestTheCensusNamesEveryCause(t *testing.T) {
	if len(causeNames) != len(HeadWriteCauses) {
		t.Fatalf("%d constant names for %d census rows", len(causeNames), len(HeadWriteCauses))
	}
	for _, c := range HeadWriteCauses {
		if _, ok := causeNames[c]; !ok || !c.Known() {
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
	}
	return ""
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
