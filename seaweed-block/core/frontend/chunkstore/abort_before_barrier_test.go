package chunkstore

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A bound remote on a born (named) volume: an attempt that began (the begin acknowledged)
// fails, after the barrier (one dirty chunk, uploaded under the barrier)
// or while staging (three dirty chunks, a staging bound of one). Its
// abort is owed. (a) The abort's record write gets no answer (not applied,
// or applied with the reply lost): the next attempt does not go on in the
// old session: its begin fails, so it takes no barrier and writes no
// chunk object. (b) Then the abort is verified on the record, the next
// begin is under a NEW generation, the cut stages and commits there, and
// every block reads back on a fresh layer.
func TestBlock12Abort_NoSecondBarrierUntilTheAbortIsWrittenAndConfirmed(t *testing.T) {
	for _, c := range []struct {
		name   string
		chunks int
		spill  int64 // COWSpillLimit: 0 = the default (no staging for one chunk)
	}{
		{"post-barrier upload failure", 1, 0},
		{"staging failure", 3, 2 * lrChunkBlocks * 4096},
	} {
		for _, landed := range []bool{false, true} {
			t.Run(c.name+map[bool]string{false: ", abort not applied", true: ", abort applied, reply lost"}[landed], func(t *testing.T) {
				lh := newNamedLayoutHost(t)
				s, err := storage.CreateWALStoreWithOptions(filepath.Join(lh.dir, "v.bin"), lrBlocks, 4096, storage.WALStoreOptions{ChunkBlocks: lrChunkBlocks})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s.Recover(); err != nil {
					t.Fatal(err)
				}
				r, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
				if err != nil {
					t.Fatal(err)
				}
				l, err := storage.AttachChunkLayer(s, r, storage.ChunkLayerConfig{ChunkBlocks: lrChunkBlocks, Epoch: lh.me.Epoch, Holder: lh.me.Holder, FreshFromHead: true, COWSpillLimit: c.spill, FormatLevel: 1, CreatedThisStart: true})
				if err != nil {
					t.Fatal(err)
				}
				unbind := r.BindHead(lh.head())
				defer func() { unbind(); _ = l.Close(); _ = s.Close() }()
				cutUntilDone(t, l) // the born volume's attach compare
				want := map[uint32][]byte{}
				for i := 0; i < c.chunks; i++ {
					want[uint32(i*lrChunkBlocks+1)] = block(byte(0x31 + i))
				}
				writeSync(t, s, want)

				// The failed attempt: every chunk object write refused.
				lh.blobs.mu.Lock()
				lh.blobs.failPut = func(int) error { return errors.New("store away") }
				lh.blobs.mu.Unlock()
				fctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err = l.Cut(fctx)
				cancel()
				if err == nil {
					t.Fatal("the failing attempt committed")
				}
				old := lh.head()
				if old.Activity.Kind != layout.ActSnap {
					t.Fatalf("after the failed attempt HEAD shows %+v; want its begun session still open (the abort owed)", old.Activity)
				}
				lh.blobs.mu.Lock()
				lh.blobs.failPut = nil
				lh.blobs.mu.Unlock()

				// (a) The owed abort's record write gets no answer.
				var lost atomic.Bool
				lost.Store(true)
				hook := func(p string) error {
					if isRecordPath(p) && lost.Load() {
						return errors.New("connection reset by peer")
					}
					return nil
				}
				lh.ff.mu.Lock()
				if landed {
					lh.ff.failUpdateAfterApply = hook
				} else {
					lh.ff.failUpdate = hook
				}
				lh.ff.mu.Unlock()
				lh.blobs.mu.Lock()
				puts := lh.blobs.puts
				lh.blobs.mu.Unlock()
				if _, err := l.Cut(context.Background()); err == nil {
					t.Fatal("a cut committed while the abort it owed had no answer")
				}
				lh.blobs.mu.Lock()
				wrote := lh.blobs.puts - puts
				lh.blobs.mu.Unlock()
				if wrote != 0 {
					t.Fatalf("the attempt after an unanswered abort wrote %d chunk objects; want none (no staging, no barrier)", wrote)
				}
				// (b) The store answers again: the abort verified, a fresh begin.
				lost.Store(false)
				lh.ff.mu.Lock()
				lh.ff.failUpdate, lh.ff.failUpdateAfterApply = nil, nil
				lh.ff.mu.Unlock()
				if h := lh.head(); h.Activity.Kind == layout.ActSnap && h.Gen != old.Gen {
					t.Fatalf("after the unanswered abort HEAD is at gen %d in session %s; want the old session untouched at gen %d, or aborted", h.Gen, h.Activity.Session, old.Gen)
				}
				res, err := l.Cut(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				// The old session s-g sits at gen g. Its abort is one record
				// write, the fresh begin a second, the commit a third: gen g+3
				// at least. Going on in the re-adopted old session commits at
				// g+1.
				h := lh.head()
				if res.Head.Gen == 0 || h.Activity.Kind != layout.ActIdle || h.Gen < old.Gen+3 {
					t.Fatalf("HEAD after the cut: gen %d, %+v; want idle at gen >= %d (abort, fresh begin, commit after the failed attempt's gen %d)", h.Gen, h.Activity, old.Gen+3, old.Gen)
				}
				lh.readBack("fresh.bin", want)
			})
		}
	}
}

// A snapshot of an unchanged image (empty, and with data) on a bound
// remote is written by its own cut's commit, under that cut's capture: the
// cut returns with HEAD idle and no session open, so a competing cut has no
// session to go on in and must begin anew; the name survives a cold reopen.
func TestBlock12Abort_AnUnchangedSnapshotCommitsInItsOwnCut(t *testing.T) {
	for _, withData := range []bool{false, true} {
		t.Run(map[bool]string{false: "empty image", true: "image with data"}[withData], func(t *testing.T) {
			ctx := context.Background()
			lh := newNamedLayoutHost(t)
			s, l, r := lh.attachLevel("v.bin", true, true, 1)
			unbind := r.BindHead(lh.head())
			defer func() { unbind(); _ = l.Close(); _ = s.Close() }()
			cutUntilDone(t, l) // the born volume's attach compare
			want := map[uint32][]byte{}
			if withData {
				want[3] = block(0x33)
				writeSync(t, s, want)
			}
			if _, err := l.Cut(ctx); err != nil { // the image is committed: the snapshot's cut has nothing to change
				t.Fatal(err)
			}
			before := lh.head()
			r.SetSnapshot("snap", layout.SnapshotMeta{CreatedNs: 1}, s.NextLSN()-1)
			res, err := l.Cut(storage.WithPublishingCut(ctx))
			if err != nil {
				t.Fatal(err)
			}
			if res.Noop {
				t.Fatal("the snapshot's cut was a no-op; want its own zero-change commit")
			}
			h := lh.head()
			if h.Activity.Kind != layout.ActIdle || h.Gen <= before.Gen || h.Current == nil || h.Snapshots["snap"].Root != *h.Current {
				t.Fatalf("after the snapshot's cut: gen %d (was %d), %+v, snapshots %v; want the name committed by the cut, HEAD idle", h.Gen, before.Gen, h.Activity, h.Snapshots)
			}
			if err := r.CommitPendingSnapshot(ctx); err != nil { // nothing left pending: no write
				t.Fatal(err)
			}
			if g := lh.head().Gen; g != h.Gen {
				t.Fatalf("CommitPendingSnapshot wrote HEAD (gen %d -> %d) after the cut recorded the name", h.Gen, g)
			}
			cold, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
			if err != nil {
				t.Fatal(err)
			}
			ch, err := cold.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := ch.Snapshots["snap"]; !ok {
				t.Fatalf("a cold reopen does not see the snapshot: %v", ch.Snapshots)
			}
			lh.readBack("fresh.bin", want)
		})
	}
}

// An explicit cut that changes nothing leaves the record idle when it
// returns, on a bound remote of a born volume (nothing written since the
// last committed barrier, in the same process and after a reopen): its
// session is ended on the record before it answers.
// Then a snapshot delete and a retention retire succeed at once, with no
// other write by the guest or a cut.
func TestBlock12Abort_ANoOpCutLeavesTheRecordIdleForDeleteAndRetire(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(map[bool]string{false: "nothing written", true: "reopened, nothing written"}[reopen], func(t *testing.T) {
			ctx := context.Background()
			lh := newNamedLayoutHost(t)
			s, l, r := lh.attachLevel("v.bin", true, true, 1)
			unbind := r.BindHead(lh.head())
			defer func() { unbind(); _ = l.Close(); _ = s.Close() }()
			cutUntilDone(t, l) // the born volume's attach compare
			want := map[uint32][]byte{3: block(0x33), uint32(lrChunkBlocks + 1): block(0x44)}
			writeSync(t, s, want)
			if _, err := l.Cut(ctx); err != nil {
				t.Fatal(err)
			}
			keep := map[string]string{retain.LabelScheduleKeep: "1"}
			for i, name := range []string{"d", "s-old", "s-new"} {
				meta := layout.SnapshotMeta{CreatedNs: int64(i + 1)}
				if name != "d" {
					meta.Class, meta.Labels = layout.ClassScheduled, keep
				}
				r.SetSnapshot(name, meta, s.NextLSN()-1)
				if _, err := l.Cut(storage.WithPublishingCut(ctx)); err != nil {
					t.Fatalf("snapshot %s: %v", name, err)
				}
			}
			if reopen {
				unbind()
				_ = l.Close()
				_ = s.Close()
				s, l, r = lh.attachLevel("v.bin", false, false, 1)
				unbind = r.BindHead(lh.head())
			}
			res, err := l.Cut(storage.WithCutReason(ctx, storage.CutReasonCommand))
			if err != nil || !res.Noop {
				t.Fatalf("explicit cut: noop=%v candidates=%d uploaded=%d err=%v; want a no-op success", res.Noop, res.Stats.CandidateChunks, res.Stats.UploadedChunks, err)
			}
			h := lh.head()
			if h.Activity.Kind != layout.ActIdle {
				t.Fatalf("after the no-op cut returned the record shows %+v; want idle (no session open)", h.Activity)
			}
			st, err := lh.cat.Store(lh.v)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := layout.RunDeleteNamedSnapshotAt(ctx, st, "d", h.Snapshots["d"].Gen); err != nil {
				t.Fatalf("delete right after the no-op cut: %v", err)
			}
			got, err := lh.cat.Retain(ctx, lh.v, time.Unix(0, 10), false)
			if err != nil || len(got.Deleted) != 1 || got.Deleted[0] != "s-old" {
				t.Fatalf("retire right after the no-op cut: %+v %v; want s-old retired", got, err)
			}
			lh.readBack("fresh.bin", want)
		})
	}
}
