package durable_test

import (
	"bytes"
	"context"
	"log"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/logging"
)

// A snapshot of an unchanged image is a publication on a cut with nothing
// to commit: the cut is a no-op and the snapshot's HEAD write
// (snapshot-unchanged) follows it. That cut is a transition, so its "cut
// phases" record is logged at the default INFO (noop=true, candidates=0);
// an idle no-op cut, with nothing riding on it, is not.
func TestASnapshotOfAnUnchangedImageLogsItsCutRecord(t *testing.T) {
	ctx := context.Background()
	cat, err := chunkstore.NewBCatalog(chunkstore.NewMemFiler(), &layoutProviderBlobs{blobs: map[string][]byte{}}, "/layout-test")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	v := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err = cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	view := newStubView(healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}))
	p, err := durable.NewDurableProvider(durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 4, ChunkHolder: "s/r1",
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(v) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, v, me)
		},
	}, view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	s, err := p.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.(*storage.WALStore).Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CutVolume(ctx, "v1", 0); err != nil { // the image is committed: nothing left to cut
		t.Fatal(err)
	}
	old, flags := log.Writer(), log.Flags()
	t.Cleanup(func() { _ = logging.Configure("info"); log.SetOutput(old); log.SetFlags(flags) })
	var out bytes.Buffer
	log.SetOutput(&out)
	if err := logging.Configure("info"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.CutVolume(ctx, "v1", 0); err != nil { // control: an idle no-op
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "cut phases") {
		t.Fatalf("an idle no-op cut logged its record at INFO: %s", out.String())
	}
	out.Reset()
	if _, err := p.SnapshotVolume(ctx, "v1", "s1", layout.SnapshotMeta{CreatedNs: 1}); err != nil {
		t.Fatal(err)
	}
	var cut string
	for _, l := range strings.Split(out.String(), "\n") {
		if strings.Contains(l, "cut phases") {
			cut = l
		}
	}
	if !strings.Contains(cut, "level=INFO") || !strings.Contains(cut, "noop=true") || !strings.Contains(cut, "candidates=0") {
		t.Fatalf("the snapshot's no-op cut left no INFO record: %q (all: %s)", cut, out.String())
	}
	if !strings.Contains(out.String(), "head_write=snapshot-unchanged") {
		t.Fatalf("setup: the snapshot was not a snapshot of an unchanged image: %s", out.String())
	}
}
