package chunkstore

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// AN UNCHANGED NAMED SNAPSHOT SENDS A FRESH ROOT:
// its cut uploads no chunk, but the record store creates the
// snapshot's own root object. The create is applied and its reply lost:
// the attempt fails having SENT an object, and the layer's PutsIssued (the
// scheduler's send evidence) must show it, as it shows a chunk PUT.
func TestBlock12AnUnchangedSnapshotsRootIsASend(t *testing.T) {
	ctx := context.Background()
	lh := newNamedLayoutHost(t)
	s, l, r := lh.attachLevel("v.bin", true, true, 1)
	unbind := r.BindHead(lh.head())
	defer func() { unbind(); _ = l.Close(); _ = s.Close() }()
	cutUntilDone(t, l) // the born volume's attach compare
	writeSync(t, s, map[uint32][]byte{3: block(0x73)})
	if _, err := l.Cut(ctx); err != nil { // the image is committed
		t.Fatal(err)
	}
	roots := 0
	lh.ff.mu.Lock()
	lh.ff.failCreateAfterApply = func(p string) error {
		if strings.Contains(p, "/"+layout.RootDir+"/") {
			roots++
			return errors.New("connection reset by peer")
		}
		return nil
	}
	lh.ff.mu.Unlock()
	before := l.Stats()
	r.SetSnapshot("snap", layout.SnapshotMeta{CreatedNs: 1}, s.NextLSN()-1)
	_, err := l.Cut(storage.WithPublishingCut(ctx))
	lh.ff.mu.Lock()
	lh.ff.failCreateAfterApply = nil
	sentRoots := roots
	lh.ff.mu.Unlock()
	if err == nil {
		if err = r.CommitPendingSnapshot(ctx); err == nil {
			t.Fatal("the snapshot committed although its root's reply was lost")
		}
	}
	r.DropSnapshot()
	after := l.Stats()
	if sentRoots == 0 {
		t.Fatal("fixture: no root object was created")
	}
	if got := after.PutsIssued - before.PutsIssued; got < uint64(sentRoots) {
		t.Fatalf("the snapshot sent %d root object(s), the reply lost, but PutsIssued grew by %d; want every object create counted (chunk, segment, root)", sentRoots, got)
	}
}
