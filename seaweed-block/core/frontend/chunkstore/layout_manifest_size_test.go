package chunkstore

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// withManifestSizes turns the v1.1 manifest sizes on for one test.
func withManifestSizes(t *testing.T, on bool) {
	t.Helper()
	prev := manifestSizesTestOverride
	manifestSizesTestOverride = func() bool { return on }
	t.Cleanup(func() { manifestSizesTestOverride = prev })
}

// currentSize recomputes the size HEAD's current manifest has, from all of
// its objects: what the commits must have kept without lookups.
func currentSize(t *testing.T, ctx context.Context, r *LayoutRemote) (layout.Head, uint64) {
	t.Helper()
	h, _, err := r.st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m, err := r.manifest(ctx, *h.Current)
	if err != nil {
		t.Fatal(err)
	}
	root, segs, err := layout.Build(m)
	if err != nil {
		t.Fatal(err)
	}
	n, err := manifestSize(root, segs)
	if err != nil {
		t.Fatal(err)
	}
	return h, n
}

// On the v1.1 format every commit keeps HEAD's CurrentBytes equal to the
// manifest's real size: the full commit sums every object; a commit by change
// takes the replaced objects out and the new ones in, with no lookups, and
// stays exact (a change in shard 1, then one that empties shard 2). HEAD is
// version 1. On the v1.0 format no size is written and HEAD stays version 0.
func TestCommitsKeepTheManifestSizeExact(t *testing.T) {
	t.Run("v1.1", func(t *testing.T) {
		withManifestSizes(t, true)
		ctx, _, r, h1 := threeShardVolume(t)
		h, want := currentSize(t, ctx, r)
		if h.Version != layout.HeadVersion1 || h.CurrentBytes == nil || *h.CurrentBytes != want {
			t.Fatalf("after the full commit: version %d, size %v, want %d", h.Version, h.CurrentBytes, want)
		}
		gen, lsn := h1.Gen, uint64(2)
		for _, step := range []struct {
			name    string
			changes func() map[uint64]*storage.ChunkRef
		}{
			{"a change in shard 1", func() map[uint64]*storage.ChunkRef {
				ref := putChunk(t, ctx, r, layout.ShardSize+9, "second")
				return map[uint64]*storage.ChunkRef{layout.ShardSize + 9: &ref}
			}},
			{"shard 2 emptied", func() map[uint64]*storage.ChunkRef {
				return map[uint64]*storage.ChunkRef{2*layout.ShardSize + 7: nil}
			}},
		} {
			changes := step.changes()
			exp := storage.ChunkHeadVersion{Gen: gen, Epoch: 1}
			next := storage.ChunkHead{Epoch: 1, RemoteLSN: lsn}
			if err := r.CheckCommitDelta(ctx, exp, next, changes); err != nil {
				t.Fatal(err)
			}
			g, err := r.CASHeadDelta(ctx, exp, next, changes)
			if err != nil {
				t.Fatal(err)
			}
			gen, lsn = g, lsn+1
			h, want := currentSize(t, ctx, r)
			if h.CurrentBytes == nil || *h.CurrentBytes != want {
				t.Fatalf("%s: size %v, want %d (the sum of the manifest's objects)", step.name, h.CurrentBytes, want)
			}
		}
	})
	t.Run("v1.0", func(t *testing.T) {
		withManifestSizes(t, false)
		ctx, _, r, _ := threeShardVolume(t)
		h, _, err := r.st.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if h.Version != 0 || h.CurrentBytes != nil {
			t.Fatalf("a v1.0-format commit wrote v1.1 fields: version %d, size %v", h.Version, h.CurrentBytes)
		}
	})
}

// A HEAD with no recorded size (a v1.0 HEAD) stays unknown through commits
// by change: they cannot know the objects they did not replace. The first
// v1.1 commit still writes HEAD at version 1: the version follows the
// format, never whether a size is known (an upgraded volume's first cut is a
// commit by change, and a v1.0 binary must refuse what it wrote).
func TestACommitByChangeKeepsAnUnknownSizeUnknown(t *testing.T) {
	withManifestSizes(t, false)
	ctx, _, r, h1 := threeShardVolume(t) // a v1.0 HEAD: no size
	withManifestSizes(t, true)
	ref := putChunk(t, ctx, r, layout.ShardSize+9, "second")
	changes := map[uint64]*storage.ChunkRef{layout.ShardSize + 9: &ref}
	exp := storage.ChunkHeadVersion{Gen: h1.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: 2}
	if err := r.CheckCommitDelta(ctx, exp, next, changes); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CASHeadDelta(ctx, exp, next, changes); err != nil {
		t.Fatal(err)
	}
	h, _, err := r.st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if h.CurrentBytes != nil {
		t.Fatalf("a commit by change over an unknown size wrote %d", *h.CurrentBytes)
	}
	if h.Version != layout.HeadVersion1 {
		t.Fatalf("the first v1.1 commit (a commit by change, size unknown) wrote HEAD version %d, want %d", h.Version, layout.HeadVersion1)
	}
}

// A commit by change that touches a shard but leaves its segment unchanged
// (a replacement equal to the ref it replaces) keeps that segment: the size
// takes out only the segments the new root no longer names. Mixed witness:
// shard 0 touched and unchanged, shard 1 changed.
func TestACommitByChangeKeepsAnUnchangedTouchedSegmentInTheSize(t *testing.T) {
	withManifestSizes(t, true)
	ctx, _, r, h1 := threeShardVolume(t)
	same, ok := h1.Chunks[7]
	if !ok {
		t.Fatal("setup: no chunk 7 in HEAD")
	}
	changed := putChunk(t, ctx, r, layout.ShardSize+9, "second")
	changes := map[uint64]*storage.ChunkRef{7: &same, layout.ShardSize + 9: &changed}
	exp := storage.ChunkHeadVersion{Gen: h1.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: 2}
	if err := r.CheckCommitDelta(ctx, exp, next, changes); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CASHeadDelta(ctx, exp, next, changes); err != nil {
		t.Fatal(err)
	}
	h, want := currentSize(t, ctx, r)
	if h.CurrentBytes == nil || *h.CurrentBytes != want {
		t.Fatalf("size %v, want %d (the sum of the manifest's objects)", h.CurrentBytes, want)
	}
}

// The remote's HEAD format follows the attaching layer (SetHeadFormat),
// not the build: a remote left at v1.0 commits version 0, and once its layer
// sets v1.1 the next commit writes version 1 and HeadV11 reports it.
func TestLayoutRemoteHeadFormatFollowsItsLayer(t *testing.T) {
	ctx, _, r, h1 := threeShardVolume(t) // no override: the remote's own format, v1.0 by default
	h, _, err := r.st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if h.Version != 0 || r.HeadV11() {
		t.Fatalf("a remote never set to v1.1 committed version %d (HeadV11 %v)", h.Version, r.HeadV11())
	}
	r.SetHeadFormat(true, 1)
	ref := putChunk(t, ctx, r, layout.ShardSize+9, "second")
	changes := map[uint64]*storage.ChunkRef{layout.ShardSize + 9: &ref}
	exp := storage.ChunkHeadVersion{Gen: h1.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: 2}
	if err := r.CheckCommitDelta(ctx, exp, next, changes); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CASHeadDelta(ctx, exp, next, changes); err != nil {
		t.Fatal(err)
	}
	h, _, err = r.st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if h.Version != layout.HeadVersion1 {
		t.Fatalf("after the layer set v1.1: HEAD version %d, want 1", h.Version)
	}
	if _, err := r.GetHeadRoot(ctx); err != nil || !r.HeadV11() {
		t.Fatalf("HeadV11 after reading a version-1 HEAD: %v %v", r.HeadV11(), err)
	}
}

// A remote whose layer set the v1.1 format at format level 0 (a layer that
// wrongly chose v1.1 below the level) cannot raise HEAD: the layout's one
// HEAD write guard refuses the commit, typed, and HEAD stays version 0.
func TestALevelZeroCommitCannotRaiseHeadToVersionOne(t *testing.T) {
	ctx, _, r, h1 := threeShardVolume(t)
	r.SetHeadFormat(true, 0)
	ref := putChunk(t, ctx, r, layout.ShardSize+9, "second")
	changes := map[uint64]*storage.ChunkRef{layout.ShardSize + 9: &ref}
	exp := storage.ChunkHeadVersion{Gen: h1.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: 2}
	_, err := r.CASHeadDelta(ctx, exp, next, changes)
	if !errors.Is(err, layout.ErrFormatLevelBelowHeadVersion) {
		t.Fatalf("a v1.1 commit at level 0 over a version-0 HEAD: %v, want format_level_below_head_version", err)
	}
	h, _, err := r.st.ReadHead(ctx)
	if err != nil || h.Version != 0 {
		t.Fatalf("HEAD after the refused commit: version %d %v, want 0", h.Version, err)
	}
}

// A holder that adopted the finalized level at a lease renewal writes at it:
// the remote's HEAD writes run at the higher of the attach's level and the
// holder's live one. Attached at level 0, the commit that raises HEAD to
// version 1 is refused; once the holder's level reads 1, the same commit
// writes version 1, with no new attach. (A remote that kept its attach-time
// level refused it until a restart.)
func TestAHeadWriteFollowsTheHoldersLiveFormatLevel(t *testing.T) {
	ctx, _, r, h1 := threeShardVolume(t)
	r.SetHeadFormat(true, 0)
	var level uint8 // the holder's live level, 0 until its renewal carries 1
	r.SetFormatLevelSource(func() uint8 { return level })
	ref := putChunk(t, ctx, r, layout.ShardSize+9, "second")
	changes := map[uint64]*storage.ChunkRef{layout.ShardSize + 9: &ref}
	exp := storage.ChunkHeadVersion{Gen: h1.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: 2}
	if _, err := r.CASHeadDelta(ctx, exp, next, changes); !errors.Is(err, layout.ErrFormatLevelBelowHeadVersion) {
		t.Fatalf("before the holder adopted level 1: %v, want format_level_below_head_version", err)
	}
	level = 1 // the finalize reached the holder at a renewal
	if _, err := r.CASHeadDelta(ctx, exp, next, changes); err != nil {
		t.Fatalf("after the holder adopted level 1: %v, want the commit to write", err)
	}
	h, _, err := r.st.ReadHead(ctx)
	if err != nil || h.Version != layout.HeadVersion1 {
		t.Fatalf("HEAD after the commit at the adopted level: version %d %v, want 1", h.Version, err)
	}
}
