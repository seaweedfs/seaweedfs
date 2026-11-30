package chunkstore

import (
	"context"
	"errors"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// timeoutOnceRemote is the holder's layout remote whose first commit check
// runs out of time, as a request whose budget ended after its uploads.
type timeoutOnceRemote struct {
	*LayoutRemote
	failed atomic.Bool
}

func (r *timeoutOnceRemote) CheckCommit(ctx context.Context, e storage.ChunkHeadVersion, n storage.ChunkHead) error {
	if r.failed.CompareAndSwap(false, true) {
		return context.DeadlineExceeded
	}
	return r.LayoutRemote.CheckCommit(ctx, e, n)
}

// A cut whose request ran out of time after its uploads, and whose session
// that request's settlement then aborted, is completed by the next request:
// it reuses the staged uploads (written in the aborted session) and its
// commit adopts them into the new session, without sending them again.
func TestARerunAfterATimedOutRequestCommitsTheUploadsOfItsAbortedSession(t *testing.T) {
	ctx := context.Background()
	lh := newLayoutHost(t)
	s, err := storage.CreateWALStoreWithOptions(filepath.Join(lh.dir, "a"), lrBlocks, 4096, storage.WALStoreOptions{ChunkBlocks: lrChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	inner, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
	if err != nil {
		t.Fatal(err)
	}
	r := &timeoutOnceRemote{LayoutRemote: inner}
	l, err := storage.AttachChunkLayer(s, r, storage.ChunkLayerConfig{ChunkBlocks: lrChunkBlocks, Epoch: lh.me.Epoch, Holder: lh.me.Holder, FreshFromHead: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close(); _ = s.Close() })
	writeSync(t, s, map[uint32][]byte{0: block(7), lrChunkBlocks: block(8)})
	if _, err := l.Cut(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("setup: the first request did not run out of time after its uploads: %v", err)
	}
	// The request's settlement aborts its session on HEAD; the engine keeps
	// what it staged.
	if outcome, err := inner.AbortOpenSession(ctx); err != nil || outcome != "aborted" {
		t.Fatalf("setup: settling the timed-out request: %q, %v", outcome, err)
	}
	blobs := lh.cat.b.(*fakeBlobs)
	putsBefore, _, _ := blobs.counts()
	res, err := l.Cut(ctx)
	if err != nil {
		t.Fatalf("the rerun after a timed-out request: %v; want its commit to adopt the aborted session's uploads", err)
	}
	if res.H == 0 || len(res.Head.Chunks) != 2 {
		t.Fatalf("the rerun published %+v; want chunks 0 and 1 at the written position", res)
	}
	// Nothing unchanged is staged or uploaded again: the rerun commits
	// the two chunks the timed-out request staged.
	if st := res.Stats; st.UploadedChunks != 0 || st.StagedChunks != 0 || st.StagedChunksUsed != 2 {
		t.Fatalf("the rerun uploaded %d and staged %d chunks, used %d staged; want 0, 0 and 2", st.UploadedChunks, st.StagedChunks, st.StagedChunksUsed)
	}
	h := lh.head()
	if h.Current == nil || h.Position != res.H {
		t.Fatalf("HEAD after the rerun: %+v", h)
	}
	// The rerun sends its root and segment; chunk 0 is not sent again.
	if putsAfter, _, _ := blobs.counts(); putsAfter-putsBefore != 2 {
		t.Fatalf("the rerun sent %d objects; want 2 (its root and segment), chunks 0 and 1 adopted, not sent again", putsAfter-putsBefore)
	}
	lh.readBack("reader", map[uint32][]byte{0: block(7), lrChunkBlocks: block(8)})
}

// timedOutCut runs a holder whose first request uploads chunk 0 and runs out
// of time, then settles that request (its session aborted on HEAD, the
// engine notified). It returns the layer, ready for the rerun, and the
// chunk's entry path and relative name.
func timedOutCut(t *testing.T, lh *layoutHost) (storage.ChunkLayer, *LayoutRemote, *LayoutStore, string, string) {
	t.Helper()
	ctx := context.Background()
	s, err := storage.CreateWALStoreWithOptions(filepath.Join(lh.dir, "a"), lrBlocks, 4096, storage.WALStoreOptions{ChunkBlocks: lrChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	inner, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
	if err != nil {
		t.Fatal(err)
	}
	l, err := storage.AttachChunkLayer(s, &timeoutOnceRemote{LayoutRemote: inner}, storage.ChunkLayerConfig{ChunkBlocks: lrChunkBlocks, Epoch: lh.me.Epoch, Holder: lh.me.Holder, FreshFromHead: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close(); _ = s.Close() })
	writeSync(t, s, map[uint32][]byte{0: block(7)})
	if _, err := l.Cut(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("setup: the first request did not run out of time after its uploads: %v", err)
	}
	if outcome, err := inner.AbortOpenSession(ctx); err != nil || outcome != "aborted" {
		t.Fatalf("setup: settling the timed-out request: %q, %v", outcome, err)
	}
	st, err := lh.cat.Store(lh.v)
	if err != nil {
		t.Fatal(err)
	}
	lh.ff.mu.Lock()
	defer lh.ff.mu.Unlock()
	for p := range lh.ff.entries {
		if i := strings.Index(p, "/pool/0/"); i >= 0 {
			return l, inner, st, p, p[i+1:]
		}
	}
	t.Fatal("setup: chunk 0 was not uploaded")
	return nil, nil, nil, "", ""
}

// An object at the chunk's name stamped as another volume's is never
// adopted: the rerun's commit is refused as before, and the entry keeps its
// writer and mark.
func TestTheRerunsCommitDoesNotAdoptAnotherVolumesObject(t *testing.T) {
	ctx := context.Background()
	lh := newLayoutHost(t)
	l, _, _, path, _ := timedOutCut(t, lh)
	lh.ff.mu.Lock()
	ext := lh.ff.entries[path].Extended
	ext[layoutVolume] = []byte(layout.VolumeID{0xEE}.String())
	session, mark := string(ext[layoutSession]), string(ext[layoutMark])
	lh.ff.mu.Unlock()
	if _, err := l.Cut(ctx); err == nil {
		t.Fatal("the rerun committed over another volume's object; want it refused")
	}
	lh.ff.mu.Lock()
	ext = lh.ff.entries[path].Extended
	gotSession, gotMark := string(ext[layoutSession]), string(ext[layoutMark])
	lh.ff.mu.Unlock()
	if gotSession != session || gotMark != mark {
		t.Fatalf("another volume's object was re-stamped: session %q mark %q, was %q %q", gotSession, gotMark, session, mark)
	}
	if h := lh.head(); h.Current != nil {
		t.Fatalf("HEAD names a root after the refused rerun: %+v", h)
	}
}

// A cleaning that marked the object before the rerun loses the race: the
// adoption clears its mark, so the cleaning's delete, conditional on that
// mark, removes nothing, and the committed image still reads back.
func TestACleaningRacingTheAdoptionKeepsTheObject(t *testing.T) {
	ctx := context.Background()
	lh := newLayoutHost(t)
	l, r, st, _, rel := timedOutCut(t, lh)
	meta, found, err := st.Stat(ctx, rel)
	if err != nil || !found {
		t.Fatalf("setup: chunk 0's entry: %+v %t %v", meta, found, err)
	}
	const mark = "clean-race"
	if err := st.Mark(ctx, rel, meta, mark); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctx); err != nil {
		t.Fatalf("the rerun over a marked object of this volume: %v; want it adopted", err)
	}
	// The cleaning's delete is conditional on the entry as it marked it:
	// after the adoption it is refused and removes nothing.
	if err := st.DeleteMarked(ctx, rel, mark); !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("the cleaning's delete after the adoption: %v; want refused (precondition)", err)
	}
	if got, found, err := st.Stat(ctx, rel); err != nil || !found || got.Mark != "" {
		t.Fatalf("after the cleaning's delete: %+v found=%t %v; want the adopted object kept, unmarked", got, found, err)
	}
	// A cleaning pass on the production store never marks an object the
	// committed root names: the adopted chunk stays, unmarked.
	if err := lh.cat.f.CreateEntry(ctx, path.Join(lh.cat.base, lh.v.Dir(), layout.PoolDir), &filerpb.Entry{Name: "0", IsDirectory: true}, false); err != nil {
		t.Fatal(err)
	}
	if err := r.Clean(ctx, func(ctx context.Context, me layout.HolderID, session string) error {
		_, err := lh.cat.RemoveUnreachableAll(ctx, lh.v, me, session)
		return err
	}); err != nil {
		t.Fatalf("clean: %v", err)
	}
	if got, found, err := st.Stat(ctx, rel); err != nil || !found || got.Mark != "" {
		t.Fatalf("after a cleaning pass: %+v found=%t %v; want the root-named chunk kept, unmarked", got, found, err)
	}
	lh.readBack("reader", map[uint32][]byte{0: block(7)})
}

// Between two requests of one cut HEAD is idle, and the holder's cleaning
// could remove an upload no root names yet. While an upload awaits its
// commit the cleaning is refused busy; once the cut commits it runs, and
// the committed chunk stays.
func TestTheCleaningWaitsForAnUploadNotYetCommitted(t *testing.T) {
	ctx := context.Background()
	lh := newLayoutHost(t)
	l, r, st, _, rel := timedOutCut(t, lh)
	if err := lh.cat.f.CreateEntry(ctx, path.Join(lh.cat.base, lh.v.Dir(), layout.PoolDir), &filerpb.Entry{Name: "0", IsDirectory: true}, false); err != nil {
		t.Fatal(err)
	}
	clean := func() error {
		return r.Clean(ctx, func(ctx context.Context, me layout.HolderID, session string) error {
			_, err := lh.cat.RemoveUnreachableAll(ctx, lh.v, me, session)
			return err
		})
	}
	if err := clean(); !errors.Is(err, layout.ErrBusy) {
		t.Fatalf("a cleaning while an upload awaits its commit: %v; want refused busy", err)
	}
	if _, found, err := st.Stat(ctx, rel); err != nil || !found {
		t.Fatalf("the staged upload after the refused cleaning: found=%t %v", found, err)
	}
	if _, err := l.Cut(ctx); err != nil {
		t.Fatalf("the rerun: %v", err)
	}
	if err := clean(); err != nil {
		t.Fatalf("a cleaning after the commit: %v", err)
	}
	if got, found, err := st.Stat(ctx, rel); err != nil || !found || got.Mark != "" {
		t.Fatalf("the committed chunk after the cleaning: %+v found=%t %v", got, found, err)
	}
}
