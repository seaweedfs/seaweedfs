package main

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// The v1.0 delete by name succeeded but its reply was lost, and the name was
// recreated in a v1.1 HEAD. Running the command again is a new intent: it
// resolves the name again. Pinned to an incarnation the name no longer
// holds (--gen) it is refused typed with the HEAD unchanged; unpinned it
// deletes the replacement, which is what was asked, and names the
// incarnation it removed (name@gen). An old client's name-only call on that
// HEAD is refused (TestSnapshotDeleteOldClientNameOnlyRefusesAV1Head), and
// retries inside one invocation keep their incarnation
// (TestSnapshotDeletePublicOperationKeepsTargetAcrossRecreation).
func TestSnapshotDeleteAfterALostLegacyReplyIsANewIntent(t *testing.T) {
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
	pinned := append(append([]string(nil), args...), "--gen", "1")
	code, out, _ := runChunk(pinned...)
	if failure := chunkErrorOut(t, out); code == 0 || failure.Code != "snapshot_generation_mismatch" || failure.Retryable {
		t.Fatalf("a delete pinned to another incarnation: exit=%d body=%s; want snapshot_generation_mismatch", code, out)
	}
	if after, _, err := st.ReadHead(ctx); err != nil || after.Gen != before.Gen || after.Snapshots["daily"].Gen != replacement.Gen {
		t.Fatalf("the refused pinned delete changed the HEAD: before %+v after %+v %v", before, after, err)
	}
	code, out, logs := runChunk(args...)
	want := fmt.Sprintf("daily@%d", replacement.Gen)
	if code != 0 || !strings.Contains(logs, want) || !strings.Contains(out, fmt.Sprintf(`"gen":%d`, replacement.Gen)) {
		t.Fatalf("a new delete of the replacement: exit=%d out=%s logs=%s; want it deleted, naming %s", code, out, logs, want)
	}
	if after, _, err := st.ReadHead(ctx); err != nil || len(after.Snapshots) != 0 {
		t.Fatalf("after the new delete: %+v %v; want no snapshot", after, err)
	}
}
