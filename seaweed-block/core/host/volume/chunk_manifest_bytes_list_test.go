package volume

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A listing reports each snapshot's manifest size as its HEAD record holds
// it: the size the naming commit wrote, or null for a snapshot named before
// the size was recorded (unknown, never 0).
func TestListingReportsTheManifestSizeOrUnknown(t *testing.T) {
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
	size := uint64(4242)
	h.Version = layout.HeadVersion1
	h.Snapshots = map[string]layout.Snapshot{"new": {Root: r, ManifestBytes: &size}, "old": {Root: r}}
	s, _ := cat.Store(ref)
	if err := s.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	ctl := NewChunkControl(&fakeChunkProvider{}, cat, ref)
	list, _, err := ctl.ListSnapshots(ctx, "v1", chunkstore.ListOptions{})
	if err != nil || len(list) != 2 {
		t.Fatalf("listing: %d entries, %v", len(list), err)
	}
	got := map[string]*uint64{}
	for _, s := range list {
		got[s.Name] = s.ManifestBytes
	}
	if got["new"] == nil || *got["new"] != size {
		t.Fatalf("a sized snapshot lists %v, want %d", got["new"], size)
	}
	if got["old"] != nil {
		t.Fatalf("a snapshot named before the size lists %d, want unknown (null)", *got["old"])
	}
	b, err := json.Marshal(list)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"manifestBytes":4242`) || !strings.Contains(string(b), `"manifestBytes":null`) {
		t.Fatalf("listing JSON: %s", b)
	}
}
