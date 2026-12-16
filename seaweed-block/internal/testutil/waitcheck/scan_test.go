// Package waitcheck keeps raw waits out of new test code: a time.Sleep, a
// bare receive from time.After, a port-zero loopback address literal, or a
// long negative window (waits.AbsentLong) in test code must already be
// listed in internal/testutil/waitcheck/sites.tsv, keyed by file, enclosing function
// and kind with a count. A new site, or more than listed, fails and names
// the waits helper to use; fewer than listed fails until the list is
// regenerated (TEST_WAITS_UPDATE=1), so the list only shrinks.
package waitcheck

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// The kinds of raw wait, and the helper each points to.
var kinds = map[string]string{
	"sleep":       "waits.Poll, Event, Gate, Recv or Absent (internal/testutil/waits)",
	"after-recv":  "waits.Recv or Closed under a waits.Deadline context, or time.After as a select case",
	"addr0":       "waits.Listen for an in-process server, or the weedtest port claim for a child process",
	"absent-long": "waits.Absent within waits.MaxAbsent, or keep the listed window",
}

// waitsPath is the waits package's import path.
const waitsPath = "github.com/seaweedfs/seaweed-block/internal/testutil/waits"

// addr0 are the port-zero loopback literals: an address picked this way
// and closed for reuse can be taken by another process first.
var addr0 = map[string]bool{"127.0.0.1:0": true, "localhost:0": true, "[::1]:0": true, ":0": true}

// helperDirs are non-test packages that hold test fixtures; their files
// are test code too, as is every file under a testutil directory (the
// spec trace check's test helpers). A new fixture package is added here by
// review.
var helperDirs = []string{"internal/weedtest", "internal/testops"}

// isTestCode reports whether rel (a file) is test code.
func isTestCode(rel string) bool {
	dir := filepath.ToSlash(filepath.Dir(rel))
	return strings.HasSuffix(rel, "_test.go") || under(dir, helperDirs) ||
		strings.HasPrefix(rel, "testutil/") || strings.Contains(rel, "/testutil/")
}

// exempt are the packages that implement the waits and this check.
var exempt = []string{"internal/testutil/waits", "internal/testutil/waitcheck"}

// A site is one raw wait in test code.
type site struct {
	Path string // repository-relative (to seaweed-block), forward slashes
	Func string // enclosing top-level function (Name or Recv.Name), or "var" outside any
	Kind string
	Line int
}

func (s site) key() string { return s.Path + "\t" + s.Func + "\t" + s.Kind }

// A misuse is a non-test file importing the waits package.
type misuse struct{ Path string }

func under(rel string, dirs []string) bool {
	for _, d := range dirs {
		if rel == d || strings.HasPrefix(rel, d+"/") {
			return true
		}
	}
	return false
}

// scan returns every raw-wait site in the test code under root, sorted by
// path and line, and every non-test file outside the helper packages that
// imports the waits package.
func scan(root string) ([]site, []misuse, error) {
	var sites []site
	var misuses []misuse
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			n := d.Name()
			if n == "testdata" || n == "vendor" || n == "node_modules" || (strings.HasPrefix(n, ".") && p != root) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if under(filepath.ToSlash(filepath.Dir(rel)), exempt) {
			return nil
		}
		isTest := isTestCode(rel)
		src, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		found, importsWaits, err := scanSource(src, rel)
		if err != nil {
			return err
		}
		if isTest {
			sites = append(sites, found...)
		} else if importsWaits {
			misuses = append(misuses, misuse{Path: rel})
		}
		return nil
	})
	sort.Slice(sites, func(i, j int) bool {
		if sites[i].Path != sites[j].Path {
			return sites[i].Path < sites[j].Path
		}
		return sites[i].Line < sites[j].Line
	})
	return sites, misuses, err
}

// scanSource returns the raw-wait sites of one file and whether it imports
// the waits package.
func scanSource(src []byte, rel string) ([]site, bool, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, rel, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, false, err
	}
	imports := map[string]string{} // local name -> import path; "." for a dot-import
	dots := map[string]bool{}      // dot-imported paths
	importsWaits := false
	for _, im := range f.Imports {
		p, _ := strconv.Unquote(im.Path.Value)
		if p == waitsPath {
			importsWaits = true
		}
		name := p[strings.LastIndex(p, "/")+1:]
		if im.Name != nil {
			name = im.Name.Name
		}
		if name == "." {
			dots[p] = true
			continue
		}
		imports[name] = p
	}
	// isCall reports whether call is pkgPath.name(...), through an alias or a dot-import.
	isCall := func(e ast.Expr, pkgPath, name string) bool {
		call, ok := e.(*ast.CallExpr)
		if !ok {
			return false
		}
		switch fun := call.Fun.(type) {
		case *ast.SelectorExpr:
			id, ok := fun.X.(*ast.Ident)
			return ok && fun.Sel.Name == name && imports[id.Name] == pkgPath
		case *ast.Ident:
			return fun.Name == name && dots[pkgPath]
		}
		return false
	}
	var out []site
	add := func(fn, kind string, n ast.Node) {
		out = append(out, site{Path: rel, Func: fn, Kind: kind, Line: fset.Position(n.Pos()).Line})
	}
	visit := func(fn string, root ast.Node) {
		inSelect := map[ast.Expr]bool{} // receives that are a select case's communication
		ast.Inspect(root, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CommClause:
				switch c := x.Comm.(type) {
				case *ast.ExprStmt:
					inSelect[c.X] = true
				case *ast.AssignStmt:
					for _, r := range c.Rhs {
						inSelect[r] = true
					}
				}
			case *ast.CallExpr:
				if isCall(x, "time", "Sleep") {
					add(fn, "sleep", x)
				}
				if isCall(x, waitsPath, "AbsentLong") {
					add(fn, "absent-long", x)
				}
			case *ast.UnaryExpr:
				if x.Op == token.ARROW && isCall(x.X, "time", "After") && !inSelect[x] {
					add(fn, "after-recv", x)
				}
			case *ast.BasicLit:
				if x.Kind == token.STRING {
					if v, err := strconv.Unquote(x.Value); err == nil && addr0[v] {
						add(fn, "addr0", x)
					}
				}
			}
			return true
		})
	}
	for _, d := range f.Decls {
		switch decl := d.(type) {
		case *ast.FuncDecl:
			fn := decl.Name.Name
			if decl.Recv != nil && len(decl.Recv.List) > 0 {
				fn = recvName(decl.Recv.List[0].Type) + "." + fn
			}
			visit(fn, decl)
		case *ast.GenDecl:
			visit("var", decl)
		}
	}
	return out, importsWaits, nil
}

// recvName is a method receiver's type name, without pointer or type arguments.
func recvName(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.StarExpr:
		return recvName(x.X)
	case *ast.IndexExpr:
		return recvName(x.X)
	case *ast.IndexListExpr:
		return recvName(x.X)
	case *ast.Ident:
		return x.Name
	}
	return "?"
}
