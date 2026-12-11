package storage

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

// Every HEAD commit of the chunk layer runs the commit's object check
// (checkCommitFirst) before its CAS, with the caller's budget. A commit that
// is not checked first runs its lookups (every new chunk, and the segments
// and root of a new root, even with no new chunk) inside the HEAD step's
// fixed 2 s limit, and they grow with the volume; the fixed-limits table
// states that path as a gap that no production caller takes, and this guard
// keeps that true for every HEAD commit site in the package's sources: a new
// site fails here until it checks first and is listed. The holder's snapshot
// of an unchanged image commits outside this package and outside the HEAD
// step: it calls the commit directly under its caller's limit, so it is not
// this path. A commit by change (the ...By forms, CASHeadDelta) must be
// checked by change first (checkCommitFirstBy): a full check before a delta
// commit checks another proposal.
func TestEveryHeadCommitIsCheckedFirst(t *testing.T) {
	sites := map[string]string{
		"captureInvocationLocked":    "the cut's commit",
		"SettleDetach":               "the cancellation of an unresolved detach",
		"resolvePendingWithProgress": "the re-proposal of an unresolved cut",
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	seen := map[string]int{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") || name == "chunk_head_belt.go" || name == "chunk_memremote.go" {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			var checks, checksBy, commits, commitsBy []token.Pos
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch callee := call.Fun.(type) {
				case *ast.Ident:
					switch callee.Name {
					case "casChunkHead", "casAndConfirmChunkHead", "casAndConfirmChunkHeadMeasured":
						commits = append(commits, call.Pos())
					case "casChunkHeadBy", "casAndConfirmChunkHeadBy":
						commits = append(commits, call.Pos())
						commitsBy = append(commitsBy, call.Pos())
					}
				case *ast.SelectorExpr:
					switch callee.Sel.Name {
					case "checkCommitFirst":
						checks = append(checks, call.Pos())
					case "checkCommitFirstBy":
						checks = append(checks, call.Pos())
						checksBy = append(checksBy, call.Pos())
					case "CASHead":
						commits = append(commits, call.Pos())
					case "CASHeadDelta":
						commits = append(commits, call.Pos())
						commitsBy = append(commitsBy, call.Pos())
					}
				}
				return true
			})
			for _, at := range commits {
				site := fn.Name.Name
				seen[site]++
				if _, ok := sites[site]; !ok {
					t.Errorf("%s: %s commits HEAD and is not a listed site: check the commit first (checkCommitFirst) and list it", fset.Position(at), site)
					continue
				}
				first := false
				for _, c := range checks {
					if c < at {
						first = true
					}
				}
				if !first {
					t.Errorf("%s: %s (%s) commits HEAD without checkCommitFirst before it", fset.Position(at), site, sites[site])
				}
			}
			for _, at := range commitsBy {
				first := false
				for _, c := range checksBy {
					if c < at {
						first = true
					}
				}
				if !first {
					t.Errorf("%s: %s commits by change without checkCommitFirstBy before it", fset.Position(at), fn.Name.Name)
				}
			}
		}
	}
	var missing []string
	for site := range sites {
		if seen[site] == 0 {
			missing = append(missing, site)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("listed HEAD commit sites no longer found: %v; update the list", missing)
	}
}
