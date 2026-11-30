package chunkstore

import (
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"testing"
)

func TestLayoutRemoteSessionFieldSites(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "layout_remote.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]int{}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			if s, ok := n.(*ast.SelectorExpr); ok && s.Sel.Name == "session" {
				fields[fn.Name.Name]++
			}

			return true
		})
	}
	// Begin returns the session it opened; casHead (CASHead and CASHeadDelta)
	// checks that it survived
	// a concurrent operator HEAD write before retrying. checkCommit
	// (CheckCommit and CheckCommitDelta) records
	// the checked session, isCheckedLocked matches a call against it (for
	// prepareCommitLocked's reuse of its preparation and CheckCommit's
	// immediate return), and clearCheckedLocked forgets it.
	// beginSessionLocked opens a session (openSessionLocked when none is
	// open; prepareCommitLocked when no upload opened the cut's session).
	// writeRootLocked and writeDeltaRootLocked write a commit's objects in it.
	// ProbeSnapshots skips open activity
	// (TestLayoutSnapshotProbeSkipsOpenActivityWithoutReadingHEAD).
	if !reflect.DeepEqual(fields, map[string]int{"openSessionLocked": 1, "beginSessionLocked": 1, "rollBackLocked": 1, "Begin": 1, "PutPaced": 1, "casHead": 2, "checkCommit": 1, "clearCheckedLocked": 1, "isCheckedLocked": 3, "prepareCommitLocked": 2, "CommitPendingSnapshot": 2, "writeRootLocked": 1, "writeDeltaRootLocked": 1, "Clean": 1, "syncSessionLocked": 3, "takeAbandonLocked": 1, "ProbeSnapshots": 1}) {
		t.Fatal("session field sites changed; enumerate and probe them", fields)
	}
}
