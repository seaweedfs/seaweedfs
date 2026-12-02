package main

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"testing"
)

// The old delete succeeded but its reply was lost. The same legacy argv must
// not delete a same-name replacement after the HEAD has upgraded to v1.1.
func TestSnapshotDeleteLegacyCLIRetryCannotDeleteV11Replacement(t *testing.T) {
	ctx := context.Background()
	memory := newMemChunkStore()
	useMemChunkStore(t, memory)
	volume := cliVolume(t, memory, "v1", "daily")
	cat, err := chunkstore.NewBCatalog(memory, memory, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(volume)
	if err != nil {
		t.Fatal(err)
	}
	old, _, err := st.ReadHead(ctx)
	if err != nil || old.Version != 0 {
		t.Fatalf("legacy fixture: %+v %v", old, err)
	}
	args := cliArgs("snapshot-delete", volArgs("volume", volume), []string{"--name", "daily"})
	if code, out, _ := runChunk(args...); code != 0 {
		t.Fatalf("legacy delete failed: %d %s", code, out)
	}
	// Discard that reply and recreate the name in a v1.1 HEAD.
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	replacement := old.Snapshots["daily"]
	replacement.Gen = h.Gen + 1
	h.Version = layout.HeadVersion1
	if h.Snapshots == nil {
		h.Snapshots = map[string]layout.Snapshot{}
	}
	h.Snapshots["daily"] = replacement
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	before, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	code, out, _ := runChunk(args...)
	var failure chunkErrBody
	if code != 0 {
		failure = chunkErrorOut(t, out)
	}
	if code != chunkExitFailed || failure.Code != "snapshot_delete_requires_operation" || failure.Retryable {
		t.Errorf("legacy retry must refuse v1.1: exit=%d body=%s", code, out)
	}
	after, _, err := st.ReadHead(ctx)
	if err != nil || after.Gen != before.Gen || after.Snapshots["daily"].Gen != replacement.Gen {
		t.Fatalf("lost-reply retry deleted replacement: before=%+v after=%+v err=%v", before, after, err)
	}
}
