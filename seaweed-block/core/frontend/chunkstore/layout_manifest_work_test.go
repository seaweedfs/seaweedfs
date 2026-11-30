package chunkstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// manifestWork reads every count of one observed attempt.
type manifestWork struct{ rootReads, segReads, rootWrites, segWrites, bytes int64 }

func readWork(get func(storage.CutWorkCount) int64) manifestWork {
	return manifestWork{get(storage.CountRootReads), get(storage.CountSegmentReads), get(storage.CountRootWrites), get(storage.CountSegmentWrites), get(storage.CountManifestBytesWritten)}
}

// expectedSends computes, from the layout alone, the bytes of the segment
// of shard 1 and of the root after the commit adds ref at i to head's map.
func expectedSends(t *testing.T, head storage.ChunkHead, i uint64, ref storage.ChunkRef) (seg, root int64) {
	t.Helper()
	m := map[uint64]layout.Ref{}
	for idx, c := range storage.ApplyChunkChanges(head.Chunks, map[uint64]*storage.ChunkRef{i: &ref}) {
		r, err := ParseLayoutKey(c.Key)
		if err != nil {
			t.Fatal(err)
		}
		m[idx] = r
	}
	rt, segs, err := layout.Build(m)
	if err != nil {
		t.Fatal(err)
	}
	rb, err := rt.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return int64(len(segs[rt.Segments[layout.Shard(i)]])), int64(len(rb))
}

// A commit counts the manifest objects it reads and the ones it actually
// sends, with their bytes, against totals computed from the layout. On a
// three-shard volume a one-chunk change in shard 1:
//   - the full commit reads the root and all three segments, and sends only
//     shard 1's new segment and the root (the two unchanged segments are
//     already present: no create, nothing counted);
//   - the commit by change reads the root and shard 1's segment only, and
//     sends the same two objects.
func TestCommitCountsTheManifestObjectsItReadsAndSends(t *testing.T) {
	i := uint64(layout.ShardSize + 9)
	for _, c := range []struct {
		name     string
		byChange bool
		segReads int64
	}{{"full", false, 3}, {"by change", true, 1}} {
		t.Run(c.name, func(t *testing.T) {
			ctx, _, r, h1 := threeShardVolume(t)
			ref := putChunk(t, ctx, r, i, "second")
			segBytes, rootBytes := expectedSends(t, h1, i, ref)
			octx, get := storage.ObserveCutWork(ctx)
			exp := storage.ChunkHeadVersion{Gen: h1.Gen, Epoch: 1}
			next := storage.ChunkHead{Epoch: 1, RemoteLSN: 2}
			var err error
			if c.byChange {
				changes := map[uint64]*storage.ChunkRef{i: &ref}
				if err = r.CheckCommitDelta(octx, exp, next, changes); err == nil {
					_, err = r.CASHeadDelta(octx, exp, next, changes)
				}
			} else {
				next.Chunks = storage.ApplyChunkChanges(h1.Chunks, map[uint64]*storage.ChunkRef{i: &ref})
				if err = r.CheckCommit(octx, exp, next); err == nil {
					_, err = r.CASHead(octx, exp, next)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			want := manifestWork{rootReads: 1, segReads: c.segReads, rootWrites: 1, segWrites: 1, bytes: segBytes + rootBytes}
			if got := readWork(get); got != want {
				t.Fatalf("manifest work %+v; want %+v (segment %d bytes + root %d bytes)", got, want, segBytes, rootBytes)
			}
		})
	}
}

// Work is counted as it completes. A commit whose root send fails keeps the
// segment it sent; the retry in the same session finds that segment present
// (nothing sent, nothing counted) and sends the root.
func TestCommitCountsPartialWorkAndAnAlreadyPresentRetry(t *testing.T) {
	ctx, ff, r, h1 := threeShardVolume(t)
	i := uint64(layout.ShardSize + 9)
	ref := putChunk(t, ctx, r, i, "second")
	segBytes, rootBytes := expectedSends(t, h1, i, ref)
	changes := map[uint64]*storage.ChunkRef{i: &ref}
	exp := storage.ChunkHeadVersion{Gen: h1.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: 2}
	failed := false
	ff.failCreate = func(p string) error {
		if !failed && strings.Contains(p, "/root/") {
			failed = true
			return errors.New("root create refused")
		}
		return nil
	}
	octx, get := storage.ObserveCutWork(ctx)
	if err := r.CheckCommitDelta(octx, exp, next, changes); err == nil {
		t.Fatal("setup: the commit whose root send failed passed its check")
	}
	if got, want := readWork(get), (manifestWork{rootReads: 1, segReads: 1, segWrites: 1, bytes: segBytes}); got != want {
		t.Fatalf("after the failed root send: %+v; want %+v", got, want)
	}
	octx, get = storage.ObserveCutWork(ctx)
	if err := r.CheckCommitDelta(octx, exp, next, changes); err != nil {
		t.Fatal(err)
	}
	if got, want := readWork(get), (manifestWork{rootReads: 1, segReads: 1, rootWrites: 1, bytes: rootBytes}); got != want {
		t.Fatalf("the retry: %+v; want %+v (the segment already present sends nothing)", got, want)
	}
}

// Outside a cut attempt counting is a no-op, and an unknown kind reads 0.
func TestCutWorkCountsOutsideAnAttempt(t *testing.T) {
	storage.CountCutWork(context.Background(), storage.CountSegmentReads, 5) // no observation: no-op, no panic
	octx, get := storage.ObserveCutWork(context.Background())
	storage.CountCutWork(octx, storage.CountSegmentReads, 2)
	storage.CountCutWork(octx, storage.CutWorkCount(250), 7)
	if get(storage.CountSegmentReads) != 2 || get(storage.CutWorkCount(250)) != 0 {
		t.Fatalf("segment reads %d, unknown kind %d; want 2 and 0", get(storage.CountSegmentReads), get(storage.CutWorkCount(250)))
	}
}

// A HEAD read under an attach fetch (the cut's own HEAD re-read after a lost
// answer reads HEAD this way) counts the root and each segment as it reads
// them: 1 and 3 on three shards. When a later segment fetch fails, the reads
// that completed before it stay counted.
func TestBoundedHeadReadCountsItsRootAndSegments(t *testing.T) {
	t.Run("all fetches", func(t *testing.T) {
		ctx, _, r, _ := threeShardVolume(t)
		octx, get := storage.ObserveCutWork(ctx)
		if _, err := r.GetHead(storage.WithAttachFetch(octx, storage.AttachFetch{Bound: 5 * time.Second})); err != nil {
			t.Fatal(err)
		}
		if got, want := readWork(get), (manifestWork{rootReads: 1, segReads: 3}); got != want {
			t.Fatalf("bounded HEAD read: %+v; want %+v", got, want)
		}
	})
	t.Run("a later fetch fails", func(t *testing.T) {
		ctx, ff, r, _ := threeShardVolume(t)
		ff.failLookup = func(p string) error {
			if strings.Contains(p, "/seg/1-") {
				return errors.New("segment fetch failed")
			}
			return nil
		}
		octx, get := storage.ObserveCutWork(ctx)
		if _, err := r.GetHead(storage.WithAttachFetch(octx, storage.AttachFetch{Bound: 5 * time.Second})); err == nil {
			t.Fatal("setup: the HEAD read with a failing segment fetch succeeded")
		}
		if got, want := readWork(get), (manifestWork{rootReads: 1, segReads: 1}); got != want {
			t.Fatalf("bounded HEAD read failing at shard 1: %+v; want %+v (the root and shard 0 completed)", got, want)
		}
	})
}
