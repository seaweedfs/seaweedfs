package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
)

// A snapshot after 200 MiB of writes must not advertise the uncomputed zero
// chunk count. The public answer omits it rather than walking the manifest.
func TestSnapshotAfter200MiBWritesOmitsUncomputedChunkCount(t *testing.T) {
	ctx := context.Background()
	const blocks = 200 * 1024 * 1024 / 4096
	const chunkBlocks = 1024
	f := testutil.NewLayoutFixture(t, "v1", blocks, chunkBlocks)
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: blocks, ChunkBlocks: chunkBlocks}
	f.Configure(&cfg)
	dp, err := durable.NewDurableProvider(cfg, healthyView{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dp.Close() })
	s, err := dp.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dp.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	block := bytes.Repeat([]byte{'X'}, 4096)
	for lba := uint32(0); lba < blocks; lba++ {
		if _, err := s.Write(lba, block); err != nil {
			t.Fatalf("write %d: %v", lba, err)
		}
	}
	server := chunkServer(t, NewChunkControl(dp, f.Catalog, f.Ref), true)
	for _, label := range []string{"create", "replay"} {
		w := serve(t, server, http.MethodPost, "/chunk/snapshot", `{"volumeID":"v1","name":"daily","requestID":"count-regression"}`, "")
		if w.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", label, w.Code, w.Body)
		}
		var answer struct {
			Name   string `json:"name"`
			CutLSN uint64 `json:"cutLSN"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil || answer.Name != "daily" || answer.CutLSN != blocks {
			t.Fatalf("%s did not snapshot all 200 MiB of writes: %v %s", label, err, w.Body)
		}
		assertNoSnapshotChunkCount(t, w.Body.Bytes())
	}
	w := serve(t, server, http.MethodGet, "/chunk/snapshots?volume=v1", "", "")
	if w.Code != http.StatusOK {
		t.Fatalf("list: %d %s", w.Code, w.Body)
	}
	var list struct {
		Snapshots []json.RawMessage `json:"snapshots"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &list); err != nil || len(list.Snapshots) != 1 {
		t.Fatalf("list: %v %s", err, w.Body)
	}
	assertNoSnapshotChunkCount(t, list.Snapshots[0])
}

func assertNoSnapshotChunkCount(t *testing.T, b []byte) {
	t.Helper()
	var answer map[string]json.RawMessage
	if err := json.Unmarshal(b, &answer); err != nil {
		t.Fatal(err)
	}
	if count, ok := answer["chunkCount"]; ok {
		t.Fatalf("snapshot advertises an uncomputed chunkCount=%s: %s", count, b)
	}
}
