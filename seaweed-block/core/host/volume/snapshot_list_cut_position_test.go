package volume

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The snapshot list reports each snapshot's cut as its create answer did: the
// cut LSN is the position recorded with the name and the state is active. The
// generation and epoch are those recorded with the snapshot: an operation's
// generation and epoch when it has one; otherwise the generation that
// published the name (stamped on a version-1 HEAD; 0, unknown, on a legacy
// version-0 HEAD), and epoch 0 (unknown: nothing per snapshot records it).
// Never the current HEAD's, which later commits move. Before this, the list
// left all four zero, so every snapshot listed at cutLSN 0.
func TestSnapshotListReportsTheCutAsCreated(t *testing.T) {
	for _, version := range []int{0, layout.HeadVersion1} {
		t.Run(fmt.Sprintf("head v%d", version), func(t *testing.T) { snapshotListCutAsCreated(t, version) })
	}
}

func snapshotListCutAsCreated(t *testing.T, version int) {
	ctx := context.Background()
	f := &adapterManifestFiler{Filer: chunkstore.NewMemFiler(), blobs: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, f, "/chunks")
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.ParseVolumeID("00112233445566778899aabbccddeeff")
	ref := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	s, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	if version != 0 {
		h0, _, err := cat.ReadHead(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		h0.Version = version
		if err := s.UpdateHead(ctx, h0.Gen, h0, layout.CauseCommit); err != nil {
			t.Fatal(err)
		}
	}
	me := layout.HolderID{Epoch: 1, Holder: "s/r", ClaimID: "k"}
	if _, err := layout.Start(ctx, s, listClaimLease{}, layout.HolderID{Epoch: 1, Holder: "s/r"}, layout.LocalRoot{Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k", Fresh: true, CanStartFrom: func(layout.Head) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	// publish runs one cut through the kernel's own steps (Begin, objects,
	// Commit): one chunk at index 1, its root, at position, naming snapshot.
	var prev map[uint64]layout.Ref
	publish := func(session string, data []byte, position uint64, snapshot string) layout.Head {
		t.Helper()
		if _, err := layout.RunBegin(ctx, s, me, session); err != nil {
			t.Fatal(err)
		}
		ch := layout.NameChunk(1, data)
		if err := layout.EnsureObject(ctx, s, ch.Path(), data, session); err != nil {
			t.Fatal(err)
		}
		next := map[uint64]layout.Ref{1: {Owner: ref.Name, OwnerID: ref.ID, Chunk: ch}}
		root, segs, err := layout.Build(next)
		if err != nil {
			t.Fatal(err)
		}
		for n, b := range segs {
			if err := layout.EnsureObject(ctx, s, n.Path(), b, session); err != nil {
				t.Fatal(err)
			}
		}
		rn, rb, err := layout.NameRoot(root)
		if err != nil {
			t.Fatal(err)
		}
		if err := layout.EnsureObject(ctx, s, rn.Path(), rb, session); err != nil {
			t.Fatal(err)
		}
		h, err := layout.RunCommit(ctx, s, s, ref.Name, me, layout.CommitRequest{Session: session, Prev: prev, Next: next, Position: position, Snapshot: snapshot}, layout.CauseCommit)
		if err != nil {
			t.Fatal(err)
		}
		prev = next
		return h
	}
	const cut = uint64(991)
	h := publish("s1", []byte("chunk one"), cut, "named")
	// The create answer, as the attached and operation paths build it.
	created := chunkstore.SnapshotInfoFromHead(ref.Name, "named", h)
	if created.CutLSN != cut || created.State != chunkstore.SnapActive {
		t.Fatalf("create answer %+v: want cutLSN %d, active", created, cut)
	}
	// A later cut moves the HEAD's position and generation.
	publish("s2", []byte("chunk two"), cut+50, "")
	now, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if now.Gen == created.HeadGen || now.Position == cut {
		t.Fatalf("the later cut did not move HEAD: gen %d position %d", now.Gen, now.Position)
	}

	ctl := NewChunkControl(&fakeChunkProvider{}, cat, ref)
	list, _, err := ctl.ListSnapshots(ctx, "v1", chunkstore.ListOptions{})
	if err != nil || len(list) != 1 {
		t.Fatalf("list: %+v %v", list, err)
	}
	got := list[0]
	if got.CutLSN != created.CutLSN {
		t.Errorf("cutLSN %d, the create answer said %d", got.CutLSN, created.CutLSN)
	}
	if got.State != chunkstore.SnapActive {
		t.Errorf("state %q, want %q", got.State, chunkstore.SnapActive)
	}
	if now.Version != version {
		t.Fatalf("HEAD version %d, want %d", now.Version, version)
	}
	wantGen := created.HeadGen // stamped with the name: the HEAD that published it
	if version == 0 {
		wantGen = 0 // a legacy name records no generation: unknown
	}
	if got.HeadGen != wantGen || got.HeadGen == now.Gen {
		t.Errorf("headGen %d, want %d (the create answer said %d, current HEAD %d)", got.HeadGen, wantGen, created.HeadGen, now.Gen)
	}
	if got.HeadEpoch != 0 {
		t.Errorf("headEpoch %d for a snapshot that records no epoch; want 0 (unknown), never the current HEAD's", got.HeadEpoch)
	}
	raw, err := json.Marshal(chunkstore.NewSnapshotListBody("v1", list, ""))
	if err != nil || !strings.Contains(string(raw), `"cutLSN":991`) || !strings.Contains(string(raw), `"state":"`+chunkstore.SnapActive+`"`) {
		t.Fatalf("list body %s (%v): want cutLSN 991 and the active state", raw, err)
	}
}

// A snapshot published by an operation lists the generation and epoch its
// operation recorded (here epoch 7 on a HEAD at epoch 0), as its create
// answer and every replay report them.
func TestSnapshotListReportsTheOperationsGenerationAndEpoch(t *testing.T) {
	ctx := context.Background()
	f := &adapterManifestFiler{Filer: chunkstore.NewMemFiler(), blobs: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(f, f, "/chunks")
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.ParseVolumeID("00112233445566778899aabbccddeeff")
	ref := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	r := layout.RootName{Hash: layout.Sum([]byte("root"))}
	op := &layout.SnapshotOperationBinding{ID: "req-1", Instance: strings.Repeat("a", 32), Owner: strings.Repeat("b", 32), Sequence: 1, Fingerprint: strings.Repeat("c", 64), Generation: h.Gen + 1, Epoch: 7}
	h.Version = 1 // an operation publication exists only on a v1.1 HEAD
	h.Position = 42
	h.Snapshots = map[string]layout.Snapshot{"named": {Root: r, Position: 42, Gen: h.Gen + 1, Meta: layout.SnapshotMeta{Operation: op}}}
	s, _ := cat.Store(ref)
	if err := s.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	now, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	created := chunkstore.SnapshotInfoFromHead(ref.Name, "named", now)
	ctl := NewChunkControl(&fakeChunkProvider{}, cat, ref)
	list, _, err := ctl.ListSnapshots(ctx, "v1", chunkstore.ListOptions{})
	if err != nil || len(list) != 1 {
		t.Fatalf("list: %+v %v", list, err)
	}
	got := list[0]
	if got.CutLSN != 42 || got.State != chunkstore.SnapActive || got.HeadGen != op.Generation || got.HeadEpoch != op.Epoch {
		t.Fatalf("list cutLSN %d state %q headGen %d headEpoch %d; want 42, %q, %d, %d", got.CutLSN, got.State, got.HeadGen, got.HeadEpoch, chunkstore.SnapActive, op.Generation, op.Epoch)
	}
	if got.HeadGen != created.HeadGen || got.HeadEpoch != created.HeadEpoch || got.CutLSN != created.CutLSN {
		t.Fatalf("list %+v differs from the create answer %+v", got, created)
	}
}

type listClaimLease struct{}

func (listClaimLease) OldLeaseEnded(context.Context, uint64) error { return nil }
