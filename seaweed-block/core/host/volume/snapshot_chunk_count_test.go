package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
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
	// On a busy disk a write can find the WAL full for longer than its budget.
	// The guest is told "busy" and writes again, and so does this loop.
	busyUntil := time.Now().Add(2 * time.Minute)
	for lba := uint32(0); lba < blocks; lba++ {
		_, err := s.Write(lba, block)
		for errors.Is(err, storage.ErrWALPressureTimeout) && time.Now().Before(busyUntil) {
			_, err = s.Write(lba, block)
		}
		if err != nil {
			t.Fatalf("write %d: %v", lba, err)
		}
	}
	ctl := NewChunkControl(dp, f.Catalog, f.Ref)
	c := ctl.(*chunkControl)
	// Registered after the provider's Close, so it runs first on every path:
	// it cancels the operation worker and joins it, bounded, before storage
	// closes. A worker still alive after the bound exits the test binary at
	// once (a panic would still run the later cleanups), so no storage
	// close, TempDir cleanup or later test runs beside it.
	t.Cleanup(func() {
		jctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := c.closeSnapshotOperations(jctx); err != nil {
			fmt.Fprintln(os.Stderr, "FAIL: snapshot operation worker still running after its 30 s join bound ("+err.Error()+"); exiting the test binary rather than closing storage under it")
			os.Exit(1)
		}
	})
	server := chunkServer(t, ctl, true)
	// A snapshot is an operation: its succeeded result is the public answer.
	request := ChunkSnapshotRequest{Name: "daily", RequestID: "count-regression"}
	for _, label := range []string{"create", "replay"} {
		admitted, err := c.startSnapshotOperation(ctx, "v1", request)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		result := admitted.Result
		bound := time.Now().Add(30 * time.Second)
		for admitted.State != "succeeded" {
			if admitted.State == "refused" || admitted.State == "stalled" || time.Now().After(bound) {
				t.Fatalf("%s did not succeed: %+v", label, admitted)
			}
			time.Sleep(time.Millisecond)
			if admitted, err = c.readSnapshotOperation(ctx, "v1", request.RequestID, "create", admitted.VolumeID.String()); err != nil {
				t.Fatal(err)
			}
			result = admitted.Result
		}
		var answer struct {
			Name   string `json:"name"`
			CutLSN uint64 `json:"cutLSN"`
		}
		if err := json.Unmarshal(result, &answer); err != nil || answer.Name != "daily" || answer.CutLSN != blocks {
			t.Fatalf("%s did not snapshot all 200 MiB of writes: %v %s", label, err, result)
		}
		assertNoSnapshotChunkCount(t, result)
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
