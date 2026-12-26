package chunkstore

import (
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/protobuf/proto"
)

// Cleaning as Block 1.2 says, for object-named volumes: garbage is
// derived from ONE raw read of the record R: a named-form object no root of R
// names, whose session ended in R (g <= R's generation, not R's open session).
// The delete is unconditional; the cleaner writes no record.

// poolDirs adds the pool shard directories a real filer lists (the fake keeps
// entries only).
func poolDirs(t *testing.T, ff *fakeFiler, v VolumeRef) {
	t.Helper()
	pool := path.Join("/blocks", v.Dir(), layout.PoolDir)
	for _, d := range []string{"0", "1"} {
		if err := ff.CreateEntry(context.Background(), pool, &filerpb.Entry{Name: d, IsDirectory: true}, false); err != nil && !errors.Is(err, ErrExists) {
			t.Fatal(err)
		}
	}
}

func objectPresent(t *testing.T, cat *BCatalog, v VolumeRef, n layout.ChunkName) bool {
	t.Helper()
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	return present(t, s, n)
}

// readBackAll reads every chunk HEAD names through a cold remote.
func readBackAll(t *testing.T, cat *BCatalog, v VolumeRef, want map[uint64]string) {
	t.Helper()
	ctx := context.Background()
	cold, err := NewLayoutRemote(cat, v, namedHolder)
	if err != nil {
		t.Fatal(err)
	}
	h, err := cold.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for idx, data := range want {
		ref, ok := h.Chunks[idx]
		if !ok {
			t.Fatalf("HEAD names no chunk %d", idx)
		}
		got, err := cold.Get(ctx, ref.Key)
		if err != nil || string(got) != data {
			t.Fatalf("cold read of chunk %d: %q %v; want %q", idx, got, err, data)
		}
	}
}

// readBackHead reads every chunk HEAD names through a cold remote.
func readBackHead(t *testing.T, cat *BCatalog, v VolumeRef) {
	t.Helper()
	ctx := context.Background()
	cold, err := NewLayoutRemote(cat, v, namedHolder)
	if err != nil {
		t.Fatal(err)
	}
	h, err := cold.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for idx, ref := range h.Chunks {
		if _, err := cold.Get(ctx, ref.Key); err != nil {
			t.Fatalf("HEAD names chunk %d, which no longer reads: %v", idx, err)
		}
	}
}

func abort(t *testing.T, ctx context.Context, r *LayoutRemote) {
	t.Helper()
	if got, err := r.AbortOpenSession(ctx); err != nil || got != SessionAborted {
		t.Fatalf("abort: %q %v", got, err)
	}
}

// C1 stale view: the cleaner derives from R; a later session commits (a new
// object and its base's references) before the deletes; every byte of the
// later HEAD reads back.
func TestCleanNamedStaleViewSparesALaterCommit(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	a := namedPut(t, ctx, r, 1, "a")
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
		t.Fatal(err)
	}
	garbage := objectOf(t, namedPut(t, ctx, r, 2, "aborted"))
	abort(t, ctx, r)
	var later layout.ChunkName
	cleanNamedAfterReadHook = func() { // between the read of R and the listing
		cleanNamedAfterReadHook = nil
		b := namedPut(t, ctx, r, 5, "later")
		later = objectOf(t, b)
		if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{5: &b}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { cleanNamedAfterReadHook = nil })
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatal(err)
	}
	if objectPresent(t, cat, v, garbage) || !objectPresent(t, cat, v, later) {
		t.Fatalf("after the clean: aborted object present %t, later commit's object present %t; want false, true", objectPresent(t, cat, v, garbage), objectPresent(t, cat, v, later))
	}
	readBackAll(t, cat, v, map[uint64]string{1: "a", 5: "later"})
}

// C2 a cleaner on a host that does not hold the volume (a catalog of its own,
// no binding), and the holder's own cleaner while a record write of its is
// unresolved and its settlement held: garbage goes, the cleaner sends ZERO
// record writes.
func TestCleanNamedWritesNoRecord(t *testing.T) {
	t.Run("another host", func(t *testing.T) {
		ctx, ff, _, v, r := namedVolume(t)
		poolDirs(t, ff, v)
		garbage := objectOf(t, namedPut(t, ctx, r, 2, "aborted"))
		abort(t, ctx, r)
		other, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		w := &recordWrites{}
		w.install(ff)
		res, err := other.CleanNamed(ctx, v)
		heads, _ := w.counts()
		if err != nil || heads != 0 || objectPresent(t, other, v, garbage) {
			t.Fatalf("clean from another host: %+v %v, %d record writes, garbage present %t", res, err, heads, objectPresent(t, other, v, garbage))
		}
	})
	t.Run("holder with an unresolved write", func(t *testing.T) {
		ctx, ff, cat, v, r := namedVolume(t)
		poolDirs(t, ff, v)
		garbage := objectOf(t, namedPut(t, ctx, r, 2, "aborted"))
		abort(t, ctx, r)
		hold, entered := make(chan struct{}), make(chan struct{})
		settleHoldTestHook = func() { close(entered); <-hold }
		t.Cleanup(func() {
			<-entered // the run has read the hook: resetting it is ordered after that read
			close(hold)
			settleHoldTestHook = nil
		})
		lost := true
		ff.failUpdate = func(p string) error { // the next record write is not applied: unresolved
			if lost && isRecordPath(p) {
				lost = false
				return errors.New("connection reset by peer")
			}
			return nil
		}
		if _, err := r.Begin(ctx); err == nil {
			t.Fatal("a begin with no answer reported success")
		}
		<-entered // the settlement run is held before its first read
		st, _ := cat.Store(v)
		if !st.binding().Pending() {
			t.Fatal("the holder's write is not unresolved")
		}
		w := &recordWrites{}
		w.install(ff)
		res, err := cat.CleanNamed(ctx, v)
		heads, _ := w.counts()
		if err != nil || heads != 0 || objectPresent(t, cat, v, garbage) {
			t.Fatalf("the holder's clean: %+v %v, %d record writes, garbage present %t; want it cleaned with none", res, err, heads, objectPresent(t, cat, v, garbage))
		}
	})
}

// C3 an unreadable segment of the LAST snapshot, after garbage was already
// found elsewhere: the whole derivation precedes the first delete, so
// nothing is deleted in any shard.
func TestCleanNamedUnreadableSegmentDeletesNothing(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	a := namedPut(t, ctx, r, 1, "a")
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
		t.Fatal(err)
	}
	far := uint64(layout.ShardSize + 3) // shard 1
	b := namedPut(t, ctx, r, far, "b")
	r.SetSnapshot("zz-last", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
	if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{far: &b}); err != nil {
		t.Fatal(err)
	}
	b2 := namedPut(t, ctx, r, far, "b2") // the current root gets a shard-1 segment of its own
	if err := namedCommit(ctx, r, 3, map[uint64]*storage.ChunkRef{far: &b2}); err != nil {
		t.Fatal(err)
	}
	garbage := objectOf(t, namedPut(t, ctx, r, 2, "aborted"))
	abort(t, ctx, r)
	h, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := cat.Store(v)
	rd, err := readerOf(v, s)
	if err != nil {
		t.Fatal(err)
	}
	img, err := rd.Open(ctx, h.Snapshots["zz-last"].Root)
	if err != nil {
		t.Fatal(err)
	}
	seg := img.Root().Segments[1]
	cur, err := rd.Open(ctx, *h.Current)
	if err != nil {
		t.Fatal(err)
	}
	if cur.Root().Segments[1] == seg {
		t.Fatal("the snapshot's shard-1 segment is shared with the current root")
	}
	ff.mu.Lock()
	delete(ff.entries, path.Join("/blocks", v.Dir(), seg.Path()))
	ff.mu.Unlock()
	w := &recordWrites{}
	w.install(ff)
	ff.mu.Lock()
	deletes := ff.deletes
	ff.mu.Unlock()
	_, err = cat.CleanNamed(ctx, v)
	ff.mu.Lock()
	deleted := ff.deletes - deletes
	ff.mu.Unlock()
	if !errors.Is(err, ErrCleanUnreadable) || deleted != 0 || !objectPresent(t, cat, v, garbage) {
		t.Fatalf("clean with the last snapshot's segment unreadable: %v, %d deletes, garbage present %t; want ErrCleanUnreadable, none", err, deleted, objectPresent(t, cat, v, garbage))
	}
	readBackAll(t, cat, v, map[uint64]string{1: "a", far: "b2"}) // the current image still reads
}

// C4 a delete, however late or repeated, never removes something reachable:
// an ended session's create whose delivery is late (both sends before its
// abort) lands after the abort; cleaning removes it; its retry's delivery
// lands; a repeated clean removes it again. A chunk referenced only by a
// snapshot stays through all of it and reads back cold.
func TestCleanNamedLateCreatesNeverReachable(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	y := namedPut(t, ctx, r, 1, "snapshot-only")
	r.SetSnapshot("keep", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &y}); err != nil {
		t.Fatal(err)
	}
	y2 := namedPut(t, ctx, r, 1, "current")
	if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{1: &y2}); err != nil {
		t.Fatal(err)
	}
	// Session A sends a create twice, both retained by the server, then ends.
	if _, err := r.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	data := []byte("late")
	key := r.ChunkKey(9, layout.Sum(data))
	late := objectOf(t, storage.ChunkRef{Key: key})
	ff.deferCreate = func(p string, _ *filerpb.Entry) bool { return strings.HasSuffix(p, late.String()) }
	for i := 0; i < 2; i++ {
		if err := r.Put(ctx, key, data); err == nil {
			t.Fatal("a retained create reported success")
		}
	}
	ff.deferCreate = nil
	abort(t, ctx, r)
	for round := 0; round < 2; round++ {
		if applied, any := ff.releaseOneDeferredCreate(); !applied || !any {
			t.Fatalf("round %d: the late delivery did not land (applied %t)", round, applied)
		}
		if round == 0 {
			// Between the cleaner's read and its deletes, a new session tries
			// to name the late object (adoption): the naming rules refuse it,
			// so the stale delete can take nothing reachable.
			cleanNamedAfterReadHook = func() {
				cleanNamedAfterReadHook = nil
				lateRef := storage.ChunkRef{Key: key, SHA256: layout.Sum(data), Encoding: "full"}
				if _, err := r.Begin(ctx); err != nil {
					t.Fatal(err)
				}
				_ = namedCommit(ctx, r, 3, map[uint64]*storage.ChunkRef{9: &lateRef})
			}
			t.Cleanup(func() { cleanNamedAfterReadHook = nil })
		}
		if _, err := cat.CleanNamed(ctx, v); err != nil {
			t.Fatal(err)
		}
		readBackHead(t, cat, v) // whatever HEAD names reads back
		if objectPresent(t, cat, v, late) {
			t.Fatalf("round %d: the late object of the ended session survived the clean", round)
		}
		if !objectPresent(t, cat, v, objectOf(t, y)) {
			t.Fatalf("round %d: the snapshot-only chunk was deleted", round)
		}
	}
	readBackAll(t, cat, v, map[uint64]string{1: "current"})
	s, _ := cat.Store(v)
	rd, _ := readerOf(v, s)
	h, _, _ := cat.ReadHead(ctx, v)
	var snapRef layout.Ref
	if err := rd.EachRef(ctx, h.Snapshots["keep"].Root, layout.AllShards, func(_ uint64, ref layout.Ref) bool { snapRef = ref; return false }); err != nil {
		t.Fatal(err)
	}
	if got, err := rd.ReadRef(ctx, snapRef); err != nil || string(got) != "snapshot-only" {
		t.Fatalf("cold read of the snapshot-only chunk: %q %v", got, err)
	}
}

// C5 cleaning during an open session: its uploads stay; its commit reads back.
func TestCleanNamedDuringAnOpenSession(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	z := namedPut(t, ctx, r, 3, "open")
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatal(err)
	}
	if !objectPresent(t, cat, v, objectOf(t, z)) {
		t.Fatal("the open session's upload was deleted")
	}
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{3: &z}); err != nil {
		t.Fatal(err)
	}
	readBackAll(t, cat, v, map[uint64]string{3: "open"})
}

// C6 a name that does not parse in the named form (an old-form name, a stray
// file) is left alone and reported.
func TestCleanNamedLeavesUnclassifiableNames(t *testing.T) {
	ctx, ff, cat, v, _ := namedVolume(t)
	poolDirs(t, ff, v)
	pool0 := path.Join("/blocks", v.Dir(), layout.PoolDir, "0")
	old := layout.ChunkName{Index: 4, Hash: layout.Sum([]byte("old"))}.String() // no -g<g>
	for _, n := range []string{old, "stray-file"} {
		if err := ff.CreateEntry(ctx, pool0, &filerpb.Entry{Name: n, Content: []byte("x")}, true); err != nil {
			t.Fatal(err)
		}
	}
	res, err := cat.CleanNamed(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	ff.mu.Lock()
	_, oldThere := ff.entries[path.Join(pool0, old)]
	_, strayThere := ff.entries[path.Join(pool0, "stray-file")]
	ff.mu.Unlock()
	if !oldThere || !strayThere || len(res.Unclassified) != 2 {
		t.Fatalf("unclassifiable names: old present %t, stray present %t, reported %v; want both left and reported", oldThere, strayThere, res.Unclassified)
	}
}

// C7 an aborted session's objects are garbage as soon as a record shows the
// session ended: deleted with no later commit.
func TestCleanNamedAbortedSessionWithoutALaterCommit(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	x := objectOf(t, namedPut(t, ctx, r, 2, "aborted"))
	abort(t, ctx, r)
	res, err := cat.CleanNamed(ctx, v)
	if err != nil || objectPresent(t, cat, v, x) {
		t.Fatalf("clean after the abort, no commit since: %+v %v, aborted object present %t", res, err, objectPresent(t, cat, v, x))
	}
}

// C8 for a named volume: the maintenance streak's yield
// (DiscardStagedIfUnchanged) is still refused, but the failed attempt has
// already ended its session (the abort pair): the next attempt aborts it,
// begins anew and commits there, uploading the whole dirty set again.
func TestNamedVolumeStartsOverAfterAFailedAttempt(t *testing.T) {
	lh, s, l, r := namedLayerHost(t)
	defer func() { _ = l.Close(); _ = s.Close() }()
	defer r.BindHead(lh.head())()
	w := map[uint32][]byte{}
	for c := uint32(0); c < 6; c++ {
		w[c*lrChunkBlocks+3] = block(byte(0x90 + c))
	}
	writeSync(t, s, w)
	var mu sync.Mutex
	applied := 0
	lh.ff.failCreate = func(p string) error {
		if strings.Contains(p, "/"+layout.PoolDir+"/") {
			mu.Lock()
			defer mu.Unlock()
			if applied >= 3 {
				return errors.New("store unavailable")
			}
			applied++
		}
		return nil
	}
	attempt, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err := l.Cut(attempt)
	cancel()
	lh.ff.failCreate = nil
	if err == nil {
		t.Fatal("the stalled attempt reported success")
	}
	open := lh.head()
	st := l.Stats()
	if drop, ok := l.(storage.ChunkStagedDiscarder); !ok || drop.DiscardStagedIfUnchanged(st.StagedChunks, st.CutSeq) {
		t.Fatalf("the strikes' yield discarded a named volume's session (implements %t)", ok)
	}
	res := cutUntilDone(t, l)
	if h := lh.head(); open.Activity.Kind != layout.ActSnap || h.Gen != open.Gen+3 || res.Stats.UploadedChunks != 6 {
		t.Fatalf("after the failed attempt: session %+v, HEAD gen %d (was %d), uploaded %d; want abort, a new begin and its commit (gen +3) with all 6 uploaded", open.Activity, h.Gen, open.Gen, res.Stats.UploadedChunks)
	}
}

// The old batch refuses a named volume at its own entry, typed, before its
// first record write and with no mark.
func TestOldCleaningBatchRefusesANamedVolume(t *testing.T) {
	for name, run := range map[string]func(ctx context.Context, cat *BCatalog, v VolumeRef, r *LayoutRemote) error{
		"LayoutRemote.Clean": func(ctx context.Context, cat *BCatalog, v VolumeRef, r *LayoutRemote) error {
			return r.Clean(ctx, func(ctx context.Context, me layout.HolderID, s string) error {
				_, err := cat.RemoveUnreachableAll(ctx, v, me, s)
				return err
			})
		},
		"BCatalog.RemoveUnreachableAll": func(ctx context.Context, cat *BCatalog, v VolumeRef, r *LayoutRemote) error {
			_, err := cat.RemoveUnreachableAll(ctx, v, namedHolder, "c-99")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, ff, cat, v, r := namedVolume(t)
			poolDirs(t, ff, v)
			x := namedPut(t, ctx, r, 2, "aborted")
			abort(t, ctx, r)
			ff.mu.Lock()
			updates, written := ff.updates, len(ff.written)
			ff.mu.Unlock()
			err := run(ctx, cat, v, r)
			ff.mu.Lock()
			wrote := ff.updates != updates || len(ff.written) != written
			ff.mu.Unlock()
			if !errors.Is(err, ErrNamedVolume) || wrote || !objectPresent(t, cat, v, objectOf(t, x)) {
				t.Fatalf("%s on a named volume: %v, wrote %t; want ErrNamedVolume, no record write, no mark", name, err, wrote)
			}
		})
	}
}

// A holder whose cleaner reads a
// record OLDER than the one it remembers stops: zero deletes, and the
// observation goes through the existing fence (the layer latches fenced, so
// no further guest write is admitted). An ordinary read timeout does not fence.
func TestCleanNamedOlderRecordFencesTheHolder(t *testing.T) {
	for _, c := range []struct {
		name  string
		older bool
	}{{"record went back", true}, {"read timeout (control)", false}} {
		t.Run(c.name, func(t *testing.T) {
			lh, s, l, r := namedLayerHost(t)
			defer func() { _ = l.Close(); _ = s.Close() }()
			defer r.BindHead(lh.head())()
			poolDirs(t, lh.ff, lh.v)
			writeSync(t, s, map[uint32][]byte{1: block(0x11)})
			cutUntilDone(t, l)
			headPath := path.Join(recordDirOf(lh.v), recordNameOf(lh.v))
			lh.ff.mu.Lock()
			older := proto.Clone(lh.ff.entries[headPath]).(*filerpb.Entry)
			lh.ff.mu.Unlock()
			writeSync(t, s, map[uint32][]byte{9: block(0x22)})
			cutUntilDone(t, l) // the holder now remembers a later record
			if c.older {
				lh.ff.mu.Lock()
				lh.ff.entries[headPath] = older // the store answers an older record
				lh.ff.mu.Unlock()
			} else {
				lh.ff.failLookup = func(p string) error {
					if isRecordPath(p) {
						return context.DeadlineExceeded
					}
					return nil
				}
			}
			lh.ff.mu.Lock()
			deletes := lh.ff.deletes
			lh.ff.mu.Unlock()
			_, err := lh.cat.CleanNamed(context.Background(), lh.v)
			lh.ff.failLookup = nil
			lh.ff.mu.Lock()
			deleted := lh.ff.deletes - deletes
			lh.ff.mu.Unlock()
			if err == nil || deleted != 0 {
				t.Fatalf("clean: %v, %d deletes; want refused, none", err, deleted)
			}
			obs, ok := l.(interface{ ObserveRemoteError(error) error })
			if !ok {
				t.Fatal("the layer observes no remote error")
			}
			_ = obs.ObserveRemoteError(LayoutErr(err)) // as the maintenance hands it on
			if c.older && !l.Fenced() {
				t.Fatalf("a record older than the holder's own did not fence it: %v", err)
			}
			if !c.older && l.Fenced() {
				t.Fatalf("an ordinary read timeout fenced the holder: %v", err)
			}
		})
	}
}
