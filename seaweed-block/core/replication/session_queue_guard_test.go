package replication

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// These are the steady-session wire operations, their worker-only bodies and
// their public queue doors. A new caller must declare its ownership here.
func TestPeerSessionExchangesHaveOnlyQueuedOwners(t *testing.T) {
	want := []string{
		"peer.go:Barrier:exchange", "peer.go:Fence:exchange",
		"peer.go:Barrier:barrier", "peer.go:Fence:fence",
		"peer.go:barrier:Barrier", "peer.go:fence:FenceSync", "peer.go:learnStore:Barrier",
		"peer.go:shipEntry:FeedLiveWrite",
		"peer.go:syncBarrier:barrier", "peer.go:syncBarrier:barrier", "peer.go:syncBarrier:resumeLive",
		"peer_work_queue.go:newPeerWorkQueue:syncBarrier", "peer_work_queue.go:newPeerWorkQueue:shipEntry",
		"peer_work_queue.go:newPeerWorkQueue:learnStore",
		"peer_work_queue.go:perform:barrier", "peer_work_queue.go:perform:learnStore", "peer_work_queue.go:perform:learnStore",
		"peer.go:exchange:exchange", "peer_work_queue.go:perform:exchange",
		"volume.go:reconcilePeer:exchange", "volume.go:reconcilePeer:barrier", "volume.go:reconcilePeer:barrier",
		"volume.go:reconcilePeer:resumeLive", "peer.go:resumeLive:ResumeLive",
		"volume.go:seedNewPeerLiveCursorsLocked:Barrier",
		"durability.go:SyncLocalAndReplicas:Barrier",
	}
	var got []string
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		source, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := sessionExchangeSites(name, source)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, rows...)
	}
	sort.Strings(got)
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("session exchange owners changed:\n got %v\nwant %v", got, want)
	}
}

func sessionExchangeSites(name string, source []byte) ([]string, error) {
	f, err := parser.ParseFile(token.NewFileSet(), name, source, 0)
	if err != nil {
		return nil, err
	}
	var rows []string
	for _, decl := range f.Decls {
		owner := "<package>"
		if fn, ok := decl.(*ast.FuncDecl); ok {
			owner = fn.Name.Name
		}
		ast.Inspect(decl, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			tracked := false
			switch sel.Sel.Name {
			case "barrier", "syncBarrier", "shipEntry", "learnStore", "fence", "FeedLiveWrite", "FenceSync", "resumeLive", "ResumeLive":
				tracked = true
			case "exchange":
				tracked = true
			case "Barrier":
				// Public ReplicaPeer.Barrier is a queue door; a transport
				// executor call belongs only in the two worker bodies.
				tracked = true
			}
			if tracked {
				rows = append(rows, filepath.Base(name)+":"+owner+":"+sel.Sel.Name)
			}
			return true
		})
	}
	return rows, nil
}

func TestPeerSessionOwnerScanFindsAPackageMethodAlias(t *testing.T) {
	rows, err := sessionExchangeSites("alias.go", []byte(`package replication
var rawBarrier = (*ReplicaPeer).barrier
func bypass(p *ReplicaPeer) { rawBarrier(p, ctx, 0) }`))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rows, []string{"alias.go:<package>:barrier"}) {
		t.Fatalf("missed package method alias: %v", rows)
	}
}

func TestPeerSessionOwnerScanFindsABypass(t *testing.T) {
	rows, err := sessionExchangeSites("bypass.go", []byte(`package replication
func bypass(p *ReplicaPeer) { p.executor.Barrier("r2", lineage, 0) }`))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rows, []string{"bypass.go:bypass:Barrier"}) {
		t.Fatalf("missed bypass: %v", rows)
	}
}
