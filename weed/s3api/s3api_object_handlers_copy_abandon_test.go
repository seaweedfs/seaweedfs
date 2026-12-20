package s3api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// abandonFixture is a source object of 12 readable chunks whose copy is
// abandoned (its request context ends) when the first chunk reaches the
// destination volume.
func abandonFixture(t *testing.T) (f *chunkCopyFixture, ctx context.Context) {
	t.Helper()
	f = newChunkCopyFixture(t)
	f.volume.mu.Lock()
	f.volume.stored[f.srcFids[0]] = []byte("data")
	f.volume.mu.Unlock()
	for i := 4; i < 12; i++ {
		fid := fmt.Sprintf("3,%016x%08x", 101+2*i, 202+2*i)
		f.srcFids = append(f.srcFids, fid)
		f.entry.Chunks = append(f.entry.Chunks, &filer_pb.FileChunk{FileId: fid, Offset: int64(4 * i), Size: 4})
		f.volume.mu.Lock()
		f.volume.stored[fid] = []byte("data")
		f.volume.mu.Unlock()
	}
	f.entry.Attributes.FileSize = 48

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var once sync.Once
	f.volume.beforeStore = func(string) { once.Do(cancel) }
	return f, ctx
}

// assertAbandoned checks what every abandoned copy must leave behind: the
// abandon error, no chunk copy started after the client left (at most the
// chunkCopyConcurrency that were in flight), and every chunk it wrote deleted.
func assertAbandoned(t *testing.T, f *chunkCopyFixture, dstChunks []*filer_pb.FileChunk, err error) {
	t.Helper()
	if !errors.Is(err, errCopyAbandoned) || !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want errCopyAbandoned wrapping the context's cause", err)
	}
	if dstChunks != nil {
		t.Fatalf("an abandoned copy returned %d chunks", len(dstChunks))
	}
	copied := f.copiedFids()
	if len(copied) == 0 || len(copied) > chunkCopyConcurrency {
		t.Fatalf("%d of 12 chunks were copied; want only the up to %d in flight when the client left", len(copied), chunkCopyConcurrency)
	}
	if deleted := f.deletedFids(); !slices.Equal(deleted, copied) {
		t.Fatalf("deleted chunks = %v, want exactly the copied chunks %v", deleted, copied)
	}
}

func TestCopyChunksStopsWhenItsClientIsGone(t *testing.T) {
	f, ctx := abandonFixture(t)
	dstChunks, err := f.s3a.copyChunks(ctx, f.entry, "/buckets/b/dst")
	assertAbandoned(t, f, dstChunks, err)
}

// The range copy behind UploadPartCopy stops the same way.
func TestCopyChunksForRangeStopsWhenItsClientIsGone(t *testing.T) {
	f, ctx := abandonFixture(t)
	dstChunks, _, err := f.s3a.copyChunksForRange(ctx, f.entry, 0, 47, "/buckets/b/dst")
	assertAbandoned(t, f, dstChunks, err)
}

// The sequential SSE loops check before each chunk.
func TestCopyMultipartSSEKMSChunksStopsWhenItsClientIsGone(t *testing.T) {
	f, ctx := abandonFixture(t)
	dstChunks, _, err := f.s3a.copyMultipartSSEKMSChunks(ctx, f.entry, "", nil, false, "/buckets/b/dst", "b")
	assertAbandoned(t, f, dstChunks, err)
}

// A copy whose client stays is not disturbed: every chunk is copied and kept.
func TestCopyChunksWithALiveClientCopiesEveryChunk(t *testing.T) {
	f, _ := abandonFixture(t)
	f.volume.beforeStore = nil
	dstChunks, err := f.s3a.copyChunks(context.Background(), f.entry, "/buckets/b/dst")
	if err != nil || len(dstChunks) != 12 {
		t.Fatalf("copyChunks = %d chunks, %v; want 12, nil", len(dstChunks), err)
	}
	if deleted := f.deletedFids(); len(deleted) != 0 {
		t.Fatalf("a finished copy deleted %v", deleted)
	}
}

// A context that is already over starts nothing.
func TestCopyChunksOfAnAlreadyAbandonedRequestStartsNothing(t *testing.T) {
	f, _ := abandonFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dstChunks, err := f.s3a.copyChunks(ctx, f.entry, "/buckets/b/dst")
	if !errors.Is(err, errCopyAbandoned) || dstChunks != nil {
		t.Fatalf("copyChunks = %v, %v", dstChunks, err)
	}
	if copied := f.copiedFids(); len(copied) != 0 {
		t.Fatalf("an already abandoned copy wrote %v", copied)
	}
}

// An abandoned copy is the client's doing: it must not count as a 5xx.
func TestAbandonedCopyIsAClientDisconnect(t *testing.T) {
	f, ctx := abandonFixture(t)
	_, err := f.s3a.copyChunks(ctx, f.entry, "/buckets/b/dst")
	if got := f.s3a.mapCopyErrorToS3Error(err); got != s3err.ErrClientDisconnected {
		t.Fatalf("mapCopyErrorToS3Error(%v) = %v, want ErrClientDisconnected", err, got)
	}
}
