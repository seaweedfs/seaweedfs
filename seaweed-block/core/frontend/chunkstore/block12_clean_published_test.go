package chunkstore

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A PUBLISHED RECORD IS NEVER CLEANED: the named
// cleaning of a published image refuses before it lists anything, and
// deletes nothing, not even an object its roots do not name. (Claim, cut,
// recovery and deletion of a published record: layout
// TestNothingLeavesPublished, TestStartRefusesAPublishedRecord,
// TestANamedDeleteRefusesALiveAndAPublishedRecord.)
func TestBlock12CleaningAPublishedRecordRefusesAndDeletesNothing(t *testing.T) {
	ctx := context.Background()
	lh, s, l, r := namedLayerHost(t)
	unbind := r.BindHead(lh.head())
	writeSync(t, s, map[uint32][]byte{lrChunkBlocks + 1: block(0x51)})
	cutUntilDone(t, l)
	if _, err := l.Detach(ctx); err != nil {
		t.Fatal(err)
	}
	unbind()
	_ = l.Close()
	_ = s.Close()
	st, err := lh.cat.Store(lh.v)
	if err != nil {
		t.Fatal(err)
	}
	det := lh.head()
	if det.State != layout.StateDetached {
		t.Fatalf("fixture: the record is %q after the detach; want Detached", det.State)
	}
	if _, err := layout.RunPublish(ctx, st, lh.v.ID, det.Gen); err != nil {
		t.Fatalf("publish: %v", err)
	}
	// An object no root names, of a generation the cleaning would take: on
	// any cleanable record it is garbage.
	orphan := layout.ChunkName{Index: 0, Hash: layout.Sum([]byte("orphan")), SessionGen: 1}
	poolDirs(t, lh.ff, lh.v)
	orphanPath := "/blocks/" + lh.v.Dir() + "/" + orphan.Path()
	plantFile(lh.ff, orphanPath)
	planted := func() bool {
		lh.ff.mu.Lock()
		defer lh.ff.mu.Unlock()
		_, ok := lh.ff.entries[orphanPath]
		return ok
	}
	if !planted() {
		t.Fatal("fixture: the orphan was not planted")
	}
	lists := &listCounter{Filer: lh.ff}
	lcat, err := NewBCatalog(lists, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	deletes := lh.ff.deletes
	res, err := lcat.CleanNamed(ctx, lh.v)
	if !errors.Is(err, ErrCleanRecordState) {
		t.Fatalf("the cleaning of a published record: %+v %v; want ErrCleanRecordState", res, err)
	}
	if lists.n != 0 || lh.ff.deletes != deletes || !planted() {
		t.Fatalf("the refused cleaning listed %d directories, deleted %d objects (orphan kept %t); want none, none, present", lists.n, lh.ff.deletes-deletes, planted())
	}
	if h := lh.head(); h.State != layout.StatePublished {
		t.Fatalf("the record is %q after the cleaning; want Published", h.State)
	}
}
