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

// Every HEAD commit of the chunk layer that can add chunks runs the commit's
// object check (CheckCommit) before it, with the cut's budget. A commit that
// is not checked first looks up every new chunk inside the HEAD step's fixed
// 2 s limit, which grows with the volume; the fixed-limits table states that
// path as a gap that no production caller takes, and this guard keeps that
// true. Each HEAD commit site in the package's sources is listed with why it
// is bounded; a new site fails here until it is classified.
func TestEveryHeadCommitWithNewChunksIsCheckedFirst(t *testing.T) {
	// Sites that add chunks: the object check must come first in the same
	// function.
	checked := map[string]bool{
		"captureLocked": true, // the cut's commit
	}
	// Sites whose next HEAD adds no chunk the HEAD did not name, so the
	// commit has nothing to look up.
	noNewChunks := map[string]string{
		"SettleDetach":   "cancels an unresolved detach by re-publishing its base's chunks",
		"resolvePending": "re-proposes the unresolved cut's own proposal at the same base; that cut checked it, and the holder keeps the check for the session's attempts",
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	seen := map[string]int{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") || name == "chunk_head_belt.go" {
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
			var checks, commits []token.Pos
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
					}
				case *ast.SelectorExpr:
					switch callee.Sel.Name {
					case "CheckCommit":
						checks = append(checks, call.Pos())
					case "CASHead":
						if name != "chunk_memremote.go" {
							commits = append(commits, call.Pos())
						}
					}
				}
				return true
			})
			for _, at := range commits {
				site := fn.Name.Name
				seen[site]++
				if checked[site] {
					first := false
					for _, c := range checks {
						if c < at {
							first = true
						}
					}
					if !first {
						t.Errorf("%s: %s commits HEAD without the object check before it", fset.Position(at), site)
					}
					continue
				}
				if _, ok := noNewChunks[site]; !ok {
					t.Errorf("%s: %s commits HEAD and is not classified: check the commit first, or list why its next HEAD adds no chunk", fset.Position(at), site)
				}
			}
		}
	}
	var missing []string
	for site := range checked {
		if seen[site] == 0 {
			missing = append(missing, site)
		}
	}
	for site := range noNewChunks {
		if seen[site] == 0 {
			missing = append(missing, site)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("classified HEAD commit sites no longer found: %v; update the lists", missing)
	}
}
