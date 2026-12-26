package mount

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// foldMergeSaver stands in for wfs.saveDataAsChunk when a test folds chunks:
// each saved manifest gets a fresh file id.
type foldMergeSaver struct{ saved uint64 }

func (s *foldMergeSaver) save(reader io.Reader, name string, offset int64, tsNs int64, expectedDataSize uint64) (*filer_pb.FileChunk, error) {
	if _, err := io.Copy(io.Discard, reader); err != nil {
		return nil, err
	}
	s.saved++
	return &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 9, FileKey: s.saved, Cookie: 1}, ModifiedTsNs: tsNs}, nil
}

// mergeFoldFile is a file of n small appended chunks (base) whose handle
// appended one more chunk and folded on flush, as flushMetadataToFiler does
// (local, fold).
func mergeFoldFile(t *testing.T, n int) (base, local *filer_pb.Entry, fold *chunkFold) {
	t.Helper()
	var chunks []*filer_pb.FileChunk
	for i := 0; i < n; i++ {
		chunks = append(chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i) * 300, Size: 300, ModifiedTsNs: int64(i + 1)})
	}
	attrs := &filer_pb.FuseAttributes{Inode: 7, FileSize: uint64(n) * 300, FileMode: 0644}
	base = &filer_pb.Entry{Name: "progress.jsonl", Attributes: attrs, Chunks: chunks}

	appended := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: uint64(n + 1), Cookie: 1}, Offset: int64(n) * 300, Size: 300, ModifiedTsNs: int64(n + 1)}
	before := append(append([]*filer_pb.FileChunk(nil), chunks...), appended)
	saver := &foldMergeSaver{}
	after, err := filer.MaybeManifestize(saver.save, nil, before)
	require.NoError(t, err)
	fold = newChunkFold(before, after)
	require.NotNil(t, fold)
	localAttrs := proto.Clone(attrs).(*filer_pb.FuseAttributes)
	localAttrs.FileSize = uint64(n+1) * 300
	local = &filer_pb.Entry{Name: "progress.jsonl", Attributes: localAttrs, Chunks: after}
	return base, local, fold
}

func referenceCounts(chunks []*filer_pb.FileChunk) map[string]int {
	keys := make(map[string]int, len(chunks))
	for _, c := range chunks {
		keys[contentChunkKey(c)]++
	}
	return keys
}

func TestChunkFoldUnfoldsToTheChunksItHolds(t *testing.T) {
	base, local, fold := mergeFoldFile(t, filer.SmallChunkManifestBatch+44)
	manifests, _ := filer.SeparateManifestChunks(local.Chunks)
	require.Len(t, manifests, 1)
	require.Len(t, fold.members, filer.SmallChunkManifestBatch)

	unfolded := fold.unfoldChunks(local.Chunks)
	want := referenceCounts(base.Chunks)
	got := referenceCounts(unfolded)
	require.Len(t, got, len(want)+1, "the base chunks and the appended one")
	for key := range want {
		require.Equal(t, 1, got[key], "chunk %s", key)
	}

	// a list that is missing one of the fold's manifests is left alone
	require.Equal(t, base.Chunks, fold.unfoldChunks(base.Chunks))
	var nilFold *chunkFold
	require.Equal(t, local.Chunks, nilFold.unfoldChunks(local.Chunks))
	require.Nil(t, newChunkFold(base.Chunks, base.Chunks))
}

// A peer that folded the same chunks: the merge keeps the peer's manifest and
// does not add the handle's, so each chunk is referenced once.
func TestMergeAfterFoldKeepsThePeersFoldOnly(t *testing.T) {
	base, local, fold := mergeFoldFile(t, filer.SmallChunkManifestBatch+44)
	peerSaver := &foldMergeSaver{saved: 1000}
	peerChunks, err := filer.MaybeManifestize(peerSaver.save, nil, append([]*filer_pb.FileChunk(nil), base.Chunks...))
	require.NoError(t, err)
	peerManifests, _ := filer.SeparateManifestChunks(peerChunks)
	require.Len(t, peerManifests, 1)
	stored := proto.Clone(base).(*filer_pb.Entry)
	stored.Chunks = peerChunks

	merged, ok := mergeContentEntry(stored, base, fold.unfold(local), fold.unfold(local), -1, false)
	require.True(t, ok)
	manifests, _ := filer.SeparateManifestChunks(merged.Chunks)
	require.Len(t, manifests, 1)
	require.Equal(t, contentChunkKey(peerManifests[0]), contentChunkKey(manifests[0]))

	// without the unfold the handle's manifest of the same chunks is added too
	merged, ok = mergeContentEntry(stored, base, local, local, -1, false)
	require.True(t, ok)
	manifests, _ = filer.SeparateManifestChunks(merged.Chunks)
	require.Len(t, manifests, 2)
}

// A peer that rewrote the whole file: the merge must not bring the base
// chunks back inside the handle's manifest, where they would cover the peer's
// rewritten bytes wherever their stamps are newer.
func TestMergeAfterFoldDoesNotRestoreChunksThePeerDropped(t *testing.T) {
	base, local, fold := mergeFoldFile(t, filer.SmallChunkManifestBatch+44)
	stored := proto.Clone(base).(*filer_pb.Entry)
	stored.Chunks = []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 2, FileKey: 1, Cookie: 1}, Offset: 0, Size: base.Attributes.FileSize, ModifiedTsNs: 1}}

	merged, ok := mergeContentEntry(stored, base, fold.unfold(local), fold.unfold(local), -1, false)
	require.True(t, ok)
	keys := referenceCounts(merged.Chunks)
	require.Len(t, keys, 2, "the peer's rewrite and the handle's appended chunk")
	for _, c := range merged.Chunks {
		require.False(t, c.IsChunkManifest, "no manifest of dropped chunks")
	}
	for _, c := range base.Chunks {
		require.Zero(t, keys[contentChunkKey(c)], "base chunk %s came back", contentChunkKey(c))
	}

	// without the unfold the manifest of base chunks is added as a local write
	merged, ok = mergeContentEntry(stored, base, local, local, -1, false)
	require.True(t, ok)
	manifests, _ := filer.SeparateManifestChunks(merged.Chunks)
	require.Len(t, manifests, 1)
}

// A flush that truncated, folded and committed but lost the answer: the next
// merge finds the fold's manifest stored and takes it for the handle's own
// chunks, not for a peer's write across the truncate.
func TestMergeTakesAFailedFlushsFoldForItsOwn(t *testing.T) {
	base := flushConditionEntry(1, 2)
	var written []*filer_pb.FileChunk
	for i := 0; i < filer.SmallChunkManifestBatch+4; i++ {
		written = append(written, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i) * 300, Size: 300, ModifiedTsNs: int64(100 + i)})
	}
	after, err := filer.MaybeManifestize((&foldMergeSaver{}).save, nil, written)
	require.NoError(t, err)
	fold := newChunkFold(written, after)
	require.NotNil(t, fold)
	local := proto.Clone(base).(*filer_pb.Entry)
	local.Chunks = written
	local.Attributes.FileSize = uint64(len(written)) * 300
	stored := proto.Clone(local).(*filer_pb.Entry)
	stored.Chunks = after

	_, ok := mergeContentEntry(stored, base, local, local, 0, false)
	require.False(t, ok, "an unknown manifest across the truncate is a peer's")

	fh := &FileHandle{}
	fh.baseEntry.Store(base)
	fh.noteFailedFlush(fold, nil, nil)
	mark := fh.markSince(base)
	require.Len(t, mark.folds, 1)
	merged, ok := mergeContentEntry(mark.unfoldOwn(stored, local), base, local, local, 0, false)
	require.True(t, ok)
	require.Equal(t, referenceCounts(written), referenceCounts(merged.Chunks))
	require.Equal(t, local.Attributes.FileSize, merged.Attributes.FileSize)

	fh.adoptPeerBase(stored)
	require.Empty(t, fh.markSince(stored).folds)
}

// foldMergeFiler keeps the stored entry and its IF_ENTRY_EQUAL condition like
// contentFlushConditionFiler, and points AssignVolume at a volume stub, so a
// flush can store the manifests it folds.
type foldMergeFiler struct {
	contentFlushConditionFiler
	volume  string
	assigns atomic.Int32
}

func (s *foldMergeFiler) AssignVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	n := s.assigns.Add(1)
	return &filer_pb.AssignVolumeResponse{
		FileId:   fmt.Sprintf("3,%02x637037d6", n),
		Count:    1,
		Location: &filer_pb.Location{Url: s.volume, PublicUrl: s.volume},
	}, nil
}

// A flush that folds the handle's chunks finds the entry rewritten by a peer
// (a bloat merge on another mount: one chunk, stamped older than the bytes it
// replaced). The merged commit carries the peer's rewrite and the handle's own
// append, not a manifest of the base chunks the peer dropped.
func TestFlushMergeAfterFoldLeavesThePeersRewrite(t *testing.T) {
	const n = filer.SmallChunkManifestBatch + 44
	wfs := newInvalidateTestWFS(t)
	wfs.option.ConcurrentWriteMerge = true
	wfs.option.ConcurrentWriters = 4
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	fake := &foldMergeFiler{volume: newVolumeStub(t)}
	startFakeFiler(t, wfs, fake)
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerClient = wdclient.NewFilerClient(wfs.option.FilerAddresses, wfs.option.GrpcDialOption, "")

	attrs := &filer_pb.FuseAttributes{Inode: 42, FileMode: 0644, Uid: 2000, Gid: 20, FileSize: n * 300}
	base := &filer_pb.Entry{Name: "file", Attributes: attrs}
	for i := 0; i < n; i++ {
		base.Chunks = append(base.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i) * 300, Size: 300, ModifiedTsNs: int64(100 + i)})
	}
	rewrite := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 2, FileKey: 999, Cookie: 1}, Offset: 0, Size: n * 300, ModifiedTsNs: 1}
	peer := proto.Clone(base).(*filer_pb.Entry)
	peer.Chunks = []*filer_pb.FileChunk{rewrite}
	fake.entry = peer

	appended := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: n + 1, Cookie: 1}, Offset: n * 300, Size: 300, ModifiedTsNs: 100 + n}
	live := proto.Clone(base).(*filer_pb.Entry)
	live.Chunks = append(live.Chunks, appended)
	live.Attributes.FileSize = (n + 1) * 300
	observed := proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(observed)
	wfs.mapPbIdFromFilerToLocal(live)
	fh := newFileHandle(wfs, 1, 42, live)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.baseEntry.Store(observed)
	fh.RememberPath(util.FullPath("/dir/file"))
	fh.dirtyMetadata.Store(true)

	require.Equal(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	require.NotZero(t, fake.assigns.Load(), "the flush folded and stored a manifest")

	fake.mu.Lock()
	defer fake.mu.Unlock()
	keys := referenceCounts(fake.entry.Chunks)
	require.Len(t, keys, 2, "the peer's rewrite and the handle's append: %v", keys)
	require.Equal(t, 1, keys[contentChunkKey(rewrite)])
	require.Equal(t, 1, keys[contentChunkKey(appended)])
}

// lostAnswerFiler fails every create without a verdict while stalled, then
// stores the first create and fails it like a dropped
// connection, so the client retries the same request.
type lostAnswerFiler struct {
	foldMergeFiler
	lost        atomic.Bool
	failLookups atomic.Int32
	stall       atomic.Bool
}

func (s *lostAnswerFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if s.failLookups.Add(-1) >= 0 {
		return nil, status.Error(codes.Internal, "lookup failed")
	}
	return s.foldMergeFiler.LookupDirectoryEntry(ctx, r)
}

func (s *lostAnswerFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if s.stall.Load() {
		return nil, status.Error(codes.Internal, "store stalled")
	}
	resp, err := s.foldMergeFiler.CreateEntry(ctx, r)
	if err == nil && resp.GetError() == "" && s.lost.CompareAndSwap(false, true) {
		return nil, status.Error(codes.Unavailable, "connection lost after commit")
	}
	return resp, err
}

// A flush that truncated, or rewrote, and folded its writes commits, loses the
// answer, and retries the same request: the retry is refused over the manifest it
// stored itself, which the merge must take for the flush's own chunks.
func TestFlushRetryAfterLostAnswerTakesItsOwnFold(t *testing.T) {
	for _, rewritten := range []bool{false, true} {
		for _, failLookups := range []int32{0, 1} {
			t.Run(fmt.Sprintf("rewritten %v, failed lookups %d", rewritten, failLookups), func(t *testing.T) {
				testFlushRetryAfterLostAnswer(t, rewritten, failLookups)
			})
		}
	}
}

// With the refusal lookup failing, the flush fails; the next flush must still
// know the stored manifest for its own.
func testFlushRetryAfterLostAnswer(t *testing.T, rewritten bool, failLookups int32) {
	const n = filer.SmallChunkManifestBatch + 4
	wfs := newInvalidateTestWFS(t)
	wfs.option.ConcurrentWriters = 4
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	fake := &lostAnswerFiler{foldMergeFiler: foldMergeFiler{volume: newVolumeStub(t)}}
	startFakeFiler(t, wfs, fake)
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerClient = wdclient.NewFilerClient(wfs.option.FilerAddresses, wfs.option.GrpcDialOption, "")

	base := flushConditionEntry(1, 2)
	fake.entry = proto.Clone(base).(*filer_pb.Entry)
	live := proto.Clone(base).(*filer_pb.Entry)
	live.Chunks = nil
	for i := 0; i < n; i++ {
		live.Chunks = append(live.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i) * 300, Size: 300, ModifiedTsNs: int64(100 + i)})
	}
	live.Attributes.FileSize = n * 300
	observed := proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(observed)
	wfs.mapPbIdFromFilerToLocal(live)
	fh := newFileHandle(wfs, 1, 42, live)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.baseEntry.Store(observed)
	if rewritten {
		fh.noteRewrite()
	} else {
		fh.noteTruncate(0)
	}
	fh.RememberPath(util.FullPath("/dir/file"))
	fh.dirtyMetadata.Store(true)

	fake.failLookups.Store(failLookups)
	if failLookups > 0 {
		require.NotEqual(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
		require.Len(t, fh.markSince(fh.baseEntry.Load()).folds, 1, "the fold the filer may hold is kept")
	}
	require.Equal(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	require.True(t, fake.lost.Load(), "the first commit's answer was dropped")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Equal(t, referenceCounts(live.Chunks), referenceCounts(fake.entry.Chunks))
}

// rewriteFoldedByTheFiler is a handle that rewrote a file into n chunks, over a
// filer that folds what it stores and drops the first answer, as it does when
// the mount cannot fold. Its manifests resolve to the rewritten chunks.
func rewriteFoldedByTheFiler(t *testing.T, n int) (*WFS, *FileHandle, *lostAnswerFiler) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.ConcurrentWriters = 4
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	fake := &lostAnswerFiler{foldMergeFiler: foldMergeFiler{volume: newVolumeStub(t)}}
	startFakeFiler(t, wfs, &refoldingLostAnswerFiler{lostAnswerFiler: fake, saver: foldMergeSaver{saved: 500}})
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerClient = wdclient.NewFilerClient(wfs.option.FilerAddresses, wfs.option.GrpcDialOption, "")

	base := flushConditionEntry(1, 2)
	fake.entry = proto.Clone(base).(*filer_pb.Entry)
	live := proto.Clone(base).(*filer_pb.Entry)
	live.Chunks = nil
	for i := 0; i < n; i++ {
		live.Chunks = append(live.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i) * 300, Size: 300, ModifiedTsNs: int64(100 + i)})
	}
	live.Attributes.FileSize = uint64(n) * 300
	observed := proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(observed)
	wfs.mapPbIdFromFilerToLocal(live)
	written := proto.Clone(live).(*filer_pb.Entry).Chunks
	fh := newFileHandle(wfs, 1, 42, live)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.baseEntry.Store(observed)
	fh.noteRewrite()
	fh.RememberPath(util.FullPath("/dir/file"))
	fh.dirtyMetadata.Store(true)

	saved := truncateManifestResolver
	t.Cleanup(func() { truncateManifestResolver = saved })
	truncateManifestResolver = func(ctx context.Context, wfs *WFS, manifest *filer_pb.FileChunk) (held []*filer_pb.FileChunk, err error) {
		for _, c := range written {
			if c.Offset >= manifest.Offset && chunkSpanEnd(c) <= chunkSpanEnd(manifest) {
				held = append(held, proto.Clone(c).(*filer_pb.FileChunk))
			}
		}
		return held, nil
	}
	return wfs, fh, fake
}

// The retry of a rewrite the filer folded and stored, its answer lost, reads
// the filer's manifest and takes what it holds for the rewrite.
func TestFlushRetryOfRewriteReadsTheFilersFold(t *testing.T) {
	const n = filer.SmallChunkManifestBatch + 4
	wfs, fh, fake := rewriteFoldedByTheFiler(t, n)

	require.Equal(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	require.True(t, fake.lost.Load(), "the first commit's answer was dropped")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	manifests, _ := filer.SeparateManifestChunks(fake.entry.Chunks)
	require.NotEmpty(t, manifests, "the filer folded the chunks")
	require.Equal(t, uint64(n*300), fake.entry.Attributes.FileSize)
}

// A rewrite fails unstored. The next flush, with a chunk appended since, is
// stored with the rewrite in the filer's manifest and fails for its lost
// answer. A peer then cuts the appended chunk. Without that chunk the manifest
// holds just the first rewrite, but the entry is the peer's, and the rewrite
// must not go over it.
func TestFlushOfRewriteOverAPeersCutOfWhatItAppended(t *testing.T) {
	wfs, fh, fake := rewriteFoldedByTheFiler(t, filer.SmallChunkManifestBatch)
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = oldSleep })

	fake.stall.Store(true)
	require.NotEqual(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	fake.stall.Store(false)
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 999, Cookie: 1}, Offset: int64(e.Attributes.FileSize), Size: 300, ModifiedTsNs: 999})
		e.Attributes.FileSize += 300
	})
	fh.dirtyMetadata.Store(true)
	fake.failLookups.Store(1 << 20)
	require.NotEqual(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	require.True(t, fake.lost.Load(), "the second flush was stored, its answer dropped")
	fake.failLookups.Store(0)

	fake.mu.Lock()
	manifests, plain := filer.SeparateManifestChunks(fake.entry.Chunks)
	require.Len(t, manifests, 1)
	require.Len(t, plain, 1)
	plain[0].Size = 150
	fake.entry.Attributes.FileSize -= 150
	cut := proto.Clone(fake.entry).(*filer_pb.Entry)
	fake.mu.Unlock()

	require.Equal(t, fuse.EIO, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.True(t, proto.Equal(cut, fake.entry), "the filer has %v, want the peer's cut", fake.entry.Chunks[len(fake.entry.Chunks)-1])
}

// A flush commits the handle's appended chunks, loses the answer and fails;
// the handle then truncates them away. The next flush is refused over the
// stored chunks, which are the handle's own cut writes, not a peer's: it must
// publish the truncate instead of refusing the merge.
// When the filer folded the chunks itself, the merge reads its manifest.
// With the handle's folds full from flushes that got no answer, the lost
// flush also sent a chunk none of them did.
func TestFlushAfterLostAnswerTakesItsOwnTruncate(t *testing.T) {
	for _, c := range []struct {
		n          int
		filerFolds bool
		foldsFull  bool
	}{{1, false, false}, {filer.SmallChunkManifestBatch + 4, false, false}, {filer.SmallChunkManifestBatch + 4, true, false}, {filer.SmallChunkManifestBatch + 4, false, true}} {
		t.Run(fmt.Sprintf("%d appended, filer folds %v, folds full %v", c.n, c.filerFolds, c.foldsFull), func(t *testing.T) {
			testFlushAfterLostAnswerTakesItsOwnTruncate(t, c.n, c.filerFolds, c.foldsFull)
		})
	}
}

// refoldingLostAnswerFiler assigns no volume, so the mount cannot fold, and
// folds a create before lostAnswerFiler stores it.
type refoldingLostAnswerFiler struct {
	*lostAnswerFiler
	saver foldMergeSaver
}

func (s *refoldingLostAnswerFiler) AssignVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{Error: "no writable volumes"}, nil
}

func (s *refoldingLostAnswerFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	r = proto.Clone(r).(*filer_pb.CreateEntryRequest)
	folded, err := filer.MaybeManifestize(s.saver.save, nil, r.Entry.Chunks)
	if err != nil {
		return nil, err
	}
	r.Entry.Chunks = folded
	return s.lostAnswerFiler.CreateEntry(ctx, r)
}

func testFlushAfterLostAnswerTakesItsOwnTruncate(t *testing.T, n int, filerFolds, foldsFull bool) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.ConcurrentWriters = 4
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	fake := &lostAnswerFiler{foldMergeFiler: foldMergeFiler{volume: newVolumeStub(t)}}
	var server filer_pb.SeaweedFilerServer = fake
	if filerFolds {
		server = &refoldingLostAnswerFiler{lostAnswerFiler: fake, saver: foldMergeSaver{saved: 500}}
	}
	startFakeFiler(t, wfs, server)
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerClient = wdclient.NewFilerClient(wfs.option.FilerAddresses, wfs.option.GrpcDialOption, "")

	base := flushConditionEntry(1, 2)
	fake.entry = proto.Clone(base).(*filer_pb.Entry)
	live := proto.Clone(base).(*filer_pb.Entry)
	for i := 0; i < n; i++ {
		live.Chunks = append(live.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: uint64(i + 1), Cookie: 1}, Offset: 3 + int64(i)*300, Size: 300, ModifiedTsNs: int64(100 + i)})
	}
	live.Attributes.FileSize = 3 + uint64(n)*300
	observed := proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(observed)
	wfs.mapPbIdFromFilerToLocal(live)
	fh := newFileHandle(wfs, 1, 42, live)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.baseEntry.Store(observed)
	fh.RememberPath(util.FullPath("/dir/file"))
	fh.dirtyMetadata.Store(true)
	if foldsFull {
		oldSleep := metadataFlushSleep
		metadataFlushSleep = func(context.Context, time.Duration) {}
		t.Cleanup(func() { metadataFlushSleep = oldSleep })
		fake.stall.Store(true)
		failUntilFoldsFull(t, wfs, fh, observed)
		fake.stall.Store(false)
		fh.UpdateEntry(func(e *filer_pb.Entry) {
			e.Chunks = append(e.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 999, Cookie: 1}, Offset: int64(e.Attributes.FileSize), Size: 300, ModifiedTsNs: 999})
			e.Attributes.FileSize += 300
		})
	}

	if filerFolds || foldsFull {
		var written []*filer_pb.FileChunk
		fh.UpdateEntry(func(e *filer_pb.Entry) { written = proto.Clone(e).(*filer_pb.Entry).Chunks })
		saved := truncateManifestResolver
		t.Cleanup(func() { truncateManifestResolver = saved })
		truncateManifestResolver = func(ctx context.Context, wfs *WFS, manifest *filer_pb.FileChunk) (held []*filer_pb.FileChunk, err error) {
			for _, c := range written {
				if c.Offset >= manifest.Offset && chunkSpanEnd(c) <= chunkSpanEnd(manifest) {
					held = append(held, proto.Clone(c).(*filer_pb.FileChunk))
				}
			}
			return held, nil
		}
	}

	fake.failLookups.Store(1)
	require.NotEqual(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	require.True(t, fake.lost.Load(), "the first commit's answer was dropped")

	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = e.Chunks[:2]
		e.Attributes.FileSize = 3
	})
	fh.noteTruncate(3)
	require.Equal(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Equal(t, referenceCounts(base.Chunks), referenceCounts(fake.entry.Chunks))
	require.Equal(t, uint64(3), fake.entry.Attributes.FileSize)
}

// noAnswerFiler fails every create without a verdict, as a stalled store
// does: the filer may hold any of them.
type noAnswerFiler struct{ foldMergeFiler }

func (s *noAnswerFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return nil, status.Error(codes.Internal, "store stalled")
}

// Flushes that keep failing without an answer keep at most maxFailedFolds
// folds, and the later ones still fold.
func TestFailedFlushesKeepBoundedFolds(t *testing.T) {
	const n = filer.SmallChunkManifestBatch + 4
	wfs := newInvalidateTestWFS(t)
	wfs.option.ConcurrentWriters = 4
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	fake := &noAnswerFiler{foldMergeFiler{volume: newVolumeStub(t)}}
	startFakeFiler(t, wfs, fake)
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerClient = wdclient.NewFilerClient(wfs.option.FilerAddresses, wfs.option.GrpcDialOption, "")

	base := flushConditionEntry(1, 2)
	fake.entry = proto.Clone(base).(*filer_pb.Entry)
	live := proto.Clone(base).(*filer_pb.Entry)
	for i := 0; i < n; i++ {
		live.Chunks = append(live.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i) * 300, Size: 300, ModifiedTsNs: int64(100 + i)})
	}
	live.Attributes.FileSize = n * 300
	observed := proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(observed)
	wfs.mapPbIdFromFilerToLocal(live)
	fh := newFileHandle(wfs, 1, 42, live)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.baseEntry.Store(observed)
	fh.RememberPath(util.FullPath("/dir/file"))
	fh.dirtyMetadata.Store(true)

	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = oldSleep })

	failUntilFoldsFull(t, wfs, fh, observed)
	assigns := fake.assigns.Load()
	for i := 0; i < 2; i++ {
		require.NotEqual(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	}
	require.Len(t, fh.markSince(observed).folds, maxFailedFolds)
	require.Greater(t, fake.assigns.Load(), assigns)
}

// failUntilFoldsFull fails flushes until the handle keeps maxFailedFolds
// folds over base.
func failUntilFoldsFull(t *testing.T, wfs *WFS, fh *FileHandle, base *filer_pb.Entry) {
	for i := 0; i < maxFailedFolds && len(fh.markSince(base).folds) < maxFailedFolds; i++ {
		require.NotEqual(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))
	}
	require.Len(t, fh.markSince(base).folds, maxFailedFolds)
}

// refoldingFiler folds the small chunks of a create before it stores and
// acknowledges it, as the filer's cleanupChunks does.
type refoldingFiler struct {
	foldMergeFiler
	saver foldMergeSaver
}

func (s *refoldingFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	r = proto.Clone(r).(*filer_pb.CreateEntryRequest)
	folded, err := filer.MaybeManifestize(s.saver.save, nil, r.Entry.Chunks)
	if err != nil {
		return nil, err
	}
	r.Entry.Chunks = folded
	return s.foldMergeFiler.CreateEntry(ctx, r)
}

// A peer's chmod refuses the flush's first commit; the merged retry sends the
// handle's 256 small chunks unfolded and the filer folds them before storing.
// The handle must hold what the filer stored, which is also its base: holding
// the flat chunks against a base that lists a manifest, a later merge would
// take them for writes of its own, after a peer truncated the file too.
func TestFlushMergeInstallsTheEntryTheFilerStored(t *testing.T) {
	const n = filer.SmallChunkManifestBatch - 1
	wfs := newInvalidateTestWFS(t)
	wfs.option.ConcurrentWriters = 4
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	fake := &refoldingFiler{foldMergeFiler: foldMergeFiler{volume: newVolumeStub(t)}, saver: foldMergeSaver{saved: 500}}
	startFakeFiler(t, wfs, fake)
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerClient = wdclient.NewFilerClient(wfs.option.FilerAddresses, wfs.option.GrpcDialOption, "")

	attrs := &filer_pb.FuseAttributes{Inode: 42, FileMode: 0644, Uid: 2000, Gid: 20, FileSize: n * 300}
	base := &filer_pb.Entry{Name: "file", Attributes: attrs}
	for i := 0; i < n; i++ {
		base.Chunks = append(base.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i) * 300, Size: 300, ModifiedTsNs: int64(100 + i)})
	}
	peer := proto.Clone(base).(*filer_pb.Entry)
	peer.Attributes.FileMode = 0600 // a chmod on another mount
	fake.entry = peer

	live := proto.Clone(base).(*filer_pb.Entry)
	live.Chunks = append(live.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: n + 1, Cookie: 1}, Offset: n * 300, Size: 300, ModifiedTsNs: 100 + n})
	live.Attributes.FileSize = (n + 1) * 300
	observed := proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(observed)
	wfs.mapPbIdFromFilerToLocal(live)
	fh := newFileHandle(wfs, 1, 42, live)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.baseEntry.Store(observed)
	fh.RememberPath(util.FullPath("/dir/file"))
	fh.dirtyMetadata.Store(true)

	require.Equal(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))

	fake.mu.Lock()
	stored := referenceCounts(fake.entry.Chunks)
	fake.mu.Unlock()
	manifests, _ := filer.SeparateManifestChunks(fake.entry.Chunks)
	require.Len(t, manifests, 1, "the filer folded the merged chunks")
	require.Equal(t, stored, referenceCounts(fh.GetEntry().GetEntry().Chunks), "the handle holds what the filer stored")
	require.Equal(t, stored, referenceCounts(fh.baseEntry.Load().Chunks), "the base is what the filer stored")
}

// noAssignFiler assigns no volume, so the mount cannot fold, and folds a
// create itself like refoldingFiler.
type noAssignFiler struct{ refoldingFiler }

func (s *noAssignFiler) AssignVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{Error: "no writable volumes"}, nil
}

// A flush the filer folds and acknowledges leaves the handle holding what the
// filer stored, as after a merge: its flat chunks under the folded base would
// count as writes of its own.
func TestFlushInstallsTheChunksTheFilerFolded(t *testing.T) {
	const n = filer.SmallChunkManifestBatch - 1
	wfs := newInvalidateTestWFS(t)
	wfs.option.ConcurrentWriters = 4
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	wfs.readAuth = newReadAuth(wfs)
	fake := &noAssignFiler{refoldingFiler{foldMergeFiler: foldMergeFiler{volume: newVolumeStub(t)}, saver: foldMergeSaver{saved: 500}}}
	startFakeFiler(t, wfs, fake)
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerClient = wdclient.NewFilerClient(wfs.option.FilerAddresses, wfs.option.GrpcDialOption, "")

	attrs := &filer_pb.FuseAttributes{Inode: 42, FileMode: 0644, Uid: 2000, Gid: 20, FileSize: n * 300}
	base := &filer_pb.Entry{Name: "file", Attributes: attrs}
	for i := 0; i < n; i++ {
		base.Chunks = append(base.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i) * 300, Size: 300, ModifiedTsNs: int64(100 + i)})
	}
	fake.entry = proto.Clone(base).(*filer_pb.Entry)

	live := proto.Clone(base).(*filer_pb.Entry)
	live.Chunks = append(live.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: n + 1, Cookie: 1}, Offset: n * 300, Size: 300, ModifiedTsNs: 100 + n})
	live.Attributes.FileSize = (n + 1) * 300
	observed := proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(observed)
	wfs.mapPbIdFromFilerToLocal(live)
	fh := newFileHandle(wfs, 1, 42, live)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.baseEntry.Store(observed)
	fh.RememberPath(util.FullPath("/dir/file"))
	fh.dirtyMetadata.Store(true)

	require.Equal(t, fuse.OK, wfs.doFlush(context.Background(), fh, 1000, 20, false, 0))

	fake.mu.Lock()
	stored := referenceCounts(fake.entry.Chunks)
	fake.mu.Unlock()
	manifests, _ := filer.SeparateManifestChunks(fake.entry.Chunks)
	require.Len(t, manifests, 1, "the filer folded the chunks")
	require.Equal(t, stored, referenceCounts(fh.GetEntry().GetEntry().Chunks), "the handle holds what the filer stored")
	require.Equal(t, stored, referenceCounts(fh.baseEntry.Load().Chunks), "the base is what the filer stored")
	wfs.readAuth.mu.Lock()
	defer wfs.readAuth.mu.Unlock()
	require.Equal(t, util.FullPath("/dir/file"), wfs.readAuth.paths[manifests[0].GetFileIdString()], "its manifest reads with the file's token")
}

func chunkSpanEnd(chunk *filer_pb.FileChunk) int64 {
	return chunk.Offset + int64(chunk.Size)
}
