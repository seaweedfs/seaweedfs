package volume

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The snapshot list reports, for each snapshot, the request id that
// published it (HEAD's Meta.Operation.ID) and its expiry, so an operator who
// lost the first run's printed expiry can read the original value to replay
// with --expires-at-ns. A snapshot named without an operation lists no id. Both
// are additive, read-only JSON fields of the list entry.
func TestSnapshotListReportsThePublishingRequestAndItsExpiry(t *testing.T) {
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
	const expires = int64(4102444800000000000)
	r := layout.RootName{Hash: layout.Sum([]byte("root"))}
	op := &layout.SnapshotOperationBinding{ID: "req-1", Instance: strings.Repeat("a", 32), Owner: strings.Repeat("b", 32), Sequence: 1, Fingerprint: strings.Repeat("c", 64), Generation: h.Gen + 1, Epoch: 1}
	h.Version = 1 // an operation publication exists only on a v1.1 HEAD
	h.Snapshots = map[string]layout.Snapshot{
		"named":  {Root: r, Meta: layout.SnapshotMeta{ExpiresNs: expires, Operation: op}},
		"legacy": {Root: r},
	}
	s, _ := cat.Store(ref)
	if err := s.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	ctl := NewChunkControl(&fakeChunkProvider{}, cat, ref)
	list, _, err := ctl.ListSnapshots(ctx, "v1", chunkstore.ListOptions{})
	if err != nil || len(list) != 2 {
		t.Fatalf("list: %+v %v", list, err)
	}
	byName := map[string]chunkstore.SnapshotInfo{list[0].Name: list[0], list[1].Name: list[1]}
	if got := byName["named"]; got.OperationID != "req-1" || got.ExpiresAtNs != expires {
		t.Fatalf("named: operationID %q expiresAtNs %d; want req-1 and %d", got.OperationID, got.ExpiresAtNs, expires)
	}
	if got := byName["legacy"]; got.OperationID != "" {
		t.Fatalf("a snapshot named without an operation lists operationID %q", got.OperationID)
	}
	raw, err := json.Marshal(chunkstore.NewSnapshotListBody("v1", list, ""))
	if err != nil || !strings.Contains(string(raw), `"operationID":"req-1"`) || strings.Count(string(raw), `"operationID"`) != 1 {
		t.Fatalf("list body %s (%v): want operationID on the named entry only", raw, err)
	}
}
