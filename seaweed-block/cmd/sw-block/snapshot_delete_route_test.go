package main

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	filerpb "github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// opCountingStore counts every write attempt (a failed or torn one too)
// under the snapshot-operation tree: its directory, INDEX and receipts.
type opCountingStore struct {
	*memChunkStore
	writes atomic.Int64
}

func (s *opCountingStore) count(dir, name string) {
	if strings.Contains(dir+"/", "/operations/") || name == "operations" {
		s.writes.Add(1)
	}
}

func (s *opCountingStore) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	s.count(dir, e.GetName())
	return s.memChunkStore.CreateEntry(ctx, dir, e, oExcl)
}

func (s *opCountingStore) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	s.count(dir, e.GetName())
	return s.memChunkStore.UpdateEntry(ctx, dir, e, expected)
}

func (s *opCountingStore) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	s.count(dir, name)
	return s.memChunkStore.DeleteEntry(ctx, dir, name, expected)
}

// useCountingStore routes the CLI's filer through a write counter over mem
// and sets the cluster format level the CLI reads.
func useCountingStore(t *testing.T, mem *memChunkStore, level uint32) *opCountingStore {
	t.Helper()
	useMemChunkStore(t, mem)
	counting := &opCountingStore{memChunkStore: mem}
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return counting, func() error { return nil }, nil
	}
	readClusterFormatLevel = func(context.Context, string) (uint32, error) { return level, nil }
	return counting
}

// toVersion1 makes v's HEAD a version-1 HEAD whose snapshots are stamped, as
// a v1.1 holder's first write leaves it.
func toVersion1(t *testing.T, st *chunkstore.LayoutStore) layout.Head {
	t.Helper()
	ctx := context.Background()
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for name, s := range h.Snapshots {
		s.Gen = h.Gen + 1
		h.Snapshots[name] = s
	}
	h.Version = layout.HeadVersion1
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// At cluster format level 0 a delete by name of a version-0 HEAD's snapshot
// is v1.0's name-only delete: it succeeds, the HEAD stays version 0, and not
// one write is attempted under the snapshot-operation tree.
func TestSnapshotDeleteByNameAtLevel0OnAV0HeadIsTheV10Delete(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	v := cliVolume(t, mem, "v1", "daily")
	counting := useCountingStore(t, mem, 0)
	code, out, logs := runChunk(cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily"})...)
	if code != 0 || !strings.Contains(out, `"state":"absent"`) {
		t.Fatalf("v1.0 delete by name: code=%d out=%s logs=%s", code, out, logs)
	}
	cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
	st, _ := cat.Store(v)
	h, _, err := st.ReadHead(ctx)
	if err != nil || h.Version != 0 || len(h.Snapshots) != 0 {
		t.Fatalf("after the v1.0 delete: %+v %v; want a version-0 HEAD without daily", h, err)
	}
	if n := counting.writes.Load(); n != 0 {
		t.Fatalf("the v1.0 delete attempted %d writes under the operation tree, want 0", n)
	}
}

// The route follows the HEAD's version at any format level. On a version-1
// HEAD a delete by name is an operation delete under an id the CLI makes
// once for this invocation and prints, whose terminal receipt names the
// incarnation it captured; the HEAD stays version 1. On a version-0 HEAD at
// level 1 (a volume that has not adopted v1.1 yet) it is v1.0's name-only
// delete, with no write under the operation tree, as at level 0.
func TestSnapshotDeleteByNameRoutesOnTheHeadVersion(t *testing.T) {
	ctx := context.Background()
	for _, level := range []uint32{0, 1} {
		t.Run(map[uint32]string{0: "v1 head at level 0", 1: "v1 head at level 1"}[level], func(t *testing.T) {
			mem := newMemChunkStore()
			v := cliVolume(t, mem, "v1", "daily")
			cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
			st, _ := cat.Store(v)
			captured := toVersion1(t, st).Snapshots["daily"].Gen
			useCountingStore(t, mem, level)
			code, out, logs := runChunk(cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily"})...)
			m := regexp.MustCompile(`request id (cli-[0-9a-f]+)`).FindStringSubmatch(logs)
			if code != 0 || m == nil {
				t.Fatalf("operation delete by name: code=%d out=%s logs=%s; want success under a printed cli- id", code, out, logs)
			}
			op, found, err := st.ReadSnapshotOperation(ctx, m[1], "delete")
			if err != nil || !found || op.State != "succeeded" || op.Name != "daily" || op.TargetGeneration == nil || *op.TargetGeneration != captured {
				t.Fatalf("the receipt of the printed id %s: %+v found=%v %v; want succeeded for daily@%d", m[1], op, found, err, captured)
			}
			h, _, err := st.ReadHead(ctx)
			if err != nil || h.Version != layout.HeadVersion1 || len(h.Snapshots) != 0 {
				t.Fatalf("after the operation delete: %+v %v; want a version-1 HEAD without daily", h, err)
			}
		})
	}
	t.Run("v0 head at level 1", func(t *testing.T) {
		mem := newMemChunkStore()
		v := cliVolume(t, mem, "v1", "daily")
		counting := useCountingStore(t, mem, 1)
		code, out, logs := runChunk(cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily"})...)
		if code != 0 || !strings.Contains(out, `"state":"absent"`) {
			t.Fatalf("level 1, version-0 HEAD: code=%d out=%s logs=%s; want v1.0's delete by name", code, out, logs)
		}
		cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
		st, _ := cat.Store(v)
		h, _, err := st.ReadHead(ctx)
		if err != nil || h.Version != 0 || len(h.Snapshots) != 0 {
			t.Fatalf("after the delete: %+v %v; want a version-0 HEAD without daily", h, err)
		}
		if n := counting.writes.Load(); n != 0 {
			t.Fatalf("the v1.0 delete at level 1 attempted %d writes under the operation tree, want 0", n)
		}
	})
}

// On a version-0 HEAD only the default delete by name falls back to v1.0's
// delete. With --request-id or --gen (exactly-once, or one incarnation) it
// is refused typed, at level 0 and at level 1, with the HEAD unchanged and
// no write under the operation tree.
func TestSnapshotDeleteExplicitIdentityOnAV0HeadIsRefused(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		args  []string
		level uint32
	}{
		{"request-id at level 0", []string{"--request-id", "exact-once"}, 0},
		{"request-id at level 1", []string{"--request-id", "exact-once"}, 1},
		{"gen at level 0", []string{"--gen", "3"}, 0},
		{"gen at level 1", []string{"--gen", "3"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := newMemChunkStore()
			v := cliVolume(t, mem, "v1", "daily")
			cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
			st, _ := cat.Store(v)
			before, _, err := st.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			counting := useCountingStore(t, mem, tc.level)
			code, out, _ := runChunk(cliArgs("snapshot-delete", volArgs("volume", v), append([]string{"--name", "daily"}, tc.args...))...)
			failure := chunkErrorOut(t, out)
			if code == 0 || failure.Code != "snapshot_generation_unavailable" || !strings.Contains(failure.Message, "until this volume adopts v1.1") {
				t.Fatalf("%s on a version-0 HEAD: code=%d out=%s; want refused, typed", tc.name, code, out)
			}
			after, _, err := st.ReadHead(ctx)
			if err != nil || after.Gen != before.Gen || after.Version != 0 || len(after.Snapshots) != 1 {
				t.Fatalf("the refused delete changed the HEAD: before %+v after %+v %v", before, after, err)
			}
			if n := counting.writes.Load(); n != 0 {
				t.Fatalf("the refused delete attempted %d writes under the operation tree, want 0", n)
			}
		})
	}
}

// An explicit --gen 0 names no incarnation: on a version-0 and on a
// version-1 HEAD it is refused before any read or write, the HEAD unchanged
// and no write under the operation tree (it is not the unpinned delete).
func TestSnapshotDeleteExplicitGenZeroIsRefusedBeforeAdmission(t *testing.T) {
	ctx := context.Background()
	for _, v1 := range []bool{false, true} {
		t.Run(map[bool]string{false: "v0 head", true: "v1 head"}[v1], func(t *testing.T) {
			mem := newMemChunkStore()
			v := cliVolume(t, mem, "v1", "daily")
			cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
			st, _ := cat.Store(v)
			if v1 {
				toVersion1(t, st)
			}
			before, _, err := st.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			counting := useCountingStore(t, mem, 1)
			code, out, logs := runChunk(cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily", "--gen", "0"})...)
			if code == 0 || !strings.Contains(out+logs, "--gen must name a publishing generation") {
				t.Fatalf("--gen 0: code=%d out=%s logs=%s; want refused before admission", code, out, logs)
			}
			after, _, err := st.ReadHead(ctx)
			if err != nil || after.Gen != before.Gen || len(after.Snapshots) != 1 {
				t.Fatalf("--gen 0 changed the HEAD: before %+v after %+v %v", before, after, err)
			}
			if n := counting.writes.Load(); n != 0 {
				t.Fatalf("--gen 0 attempted %d writes under the operation tree, want 0", n)
			}
		})
	}
}

// An old client's name-only delete (the v1.0 call) of a version-1 HEAD's
// snapshot refuses typed and writes nothing.
func TestSnapshotDeleteOldClientNameOnlyRefusesAV1Head(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	v := cliVolume(t, mem, "v1", "daily")
	cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
	st, _ := cat.Store(v)
	before := toVersion1(t, st)
	if _, err := cat.DeleteSnapshot(ctx, v, "daily"); !errors.Is(err, layout.ErrSnapshotDeleteNeedsOperation) {
		t.Fatalf("an old client's name-only delete of a version-1 HEAD: %v; want snapshot_delete_requires_operation", err)
	}
	after, _, err := st.ReadHead(ctx)
	if err != nil || after.Gen != before.Gen {
		t.Fatalf("the refused delete wrote the HEAD: before gen %d after %+v %v", before.Gen, after, err)
	}
}
