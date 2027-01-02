package s3api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// chunkCopyConcurrency bounds the chunk copies one request runs at once.
const chunkCopyConcurrency = 4

// copyChunksConcurrently runs copyOne for chunk indexes 0..n-1, at most
// chunkCopyConcurrency at a time, and returns the copied chunks in index order.
//
// Every copy that started is waited for before it returns: a copy left running
// would write a needle after the request is over, with nothing to ever reference
// it. When a copy fails, no further copy is started, and the chunks the others
// wrote are deleted, since the failed request leaves no entry that holds them.
//
// ctx is the copy request's: once its client is gone no further chunk copy is
// started, the ones running are waited for, and the copy fails like any other
// (its chunks are deleted). A copy nobody waits for would otherwise keep its
// upload slot and move every remaining byte through the volumes. A copy whose
// every chunk was copied is finished and returned, even if its client left
// after the last chunk started.
func (s3a *S3ApiServer) copyChunksConcurrently(ctx context.Context, n int, copyOne func(i int) (*filer_pb.FileChunk, error)) ([]*filer_pb.FileChunk, error) {
	dstChunks := make([]*filer_pb.FileChunk, n)
	executor := util.NewLimitedConcurrentExecutor(chunkCopyConcurrency)
	errChan := make(chan error, n)
	var failed atomic.Bool

	started := 0
	for i := 0; i < n && !failed.Load() && ctx.Err() == nil; i++ {
		chunkIndex := i
		started++
		executor.Execute(func() {
			if failed.Load() || ctx.Err() != nil {
				errChan <- nil
				return
			}
			dstChunk, err := copyOne(chunkIndex)
			if err != nil {
				failed.Store(true)
				errChan <- fmt.Errorf("chunk %d: %w", chunkIndex, err)
				return
			}
			dstChunks[chunkIndex] = dstChunk
			errChan <- nil
		})
	}

	// Collect every started copy, not just up to the first error; the first
	// error reported is the one returned.
	var firstErr error
	for i := 0; i < started; i++ {
		if err := <-errChan; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	// Without a failure, a chunk is left uncopied only because the client left
	// before its copy started.
	if firstErr == nil && slices.Contains(dstChunks, nil) {
		firstErr = copyAbandoned(ctx)
	}
	if firstErr != nil {
		s3a.deleteCopiedChunks(dstChunks)
		return nil, firstErr
	}
	return dstChunks, nil
}

// errCopyAbandoned is why a copy stopped before its last chunk: the client
// that asked for it is gone.
var errCopyAbandoned = errors.New("copy abandoned by its client")

// copyAbandoned returns errCopyAbandoned once ctx, a copy request's context,
// has ended, and nil before. The chunk loops call it before each chunk.
func copyAbandoned(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", errCopyAbandoned, context.Cause(ctx))
	}
	return nil
}

// errCopyOverUploadBudget is why a copy stopped that would have held more in memory
// than the uploads in flight left room for.
var errCopyOverUploadBudget = errors.New("no room for the chunks of the copy among the uploads in flight")

// holdCopyBuffer reserves the size bytes that a copy is about to hold in memory in the
// budget of the uploads: its own slot is charged for the body, which is empty. A copy
// that streams its chunks holds nothing. The caller calls release, also after an error.
func (s3a *S3ApiServer) holdCopyBuffer(ctx context.Context, size int64) (release func(), err error) {
	if !s3a.cb.uploadLimited() {
		return func() {}, nil
	}
	charged := util.GatewayUploadCharge(size, size, s3a.option.ConcurrentUploadLimit)
	if errCode := s3a.cb.acquireUploadBudget(ctx, charged, 0); errCode != s3err.ErrNone {
		return func() {}, cmp.Or(copyAbandoned(ctx), errCopyOverUploadBudget)
	}
	return func() { s3a.cb.releaseUploadBudget(charged, 0) }, nil
}

// holdLargestChunk is holdCopyBuffer for a copy that holds one chunk after the other.
func (s3a *S3ApiServer) holdLargestChunk(ctx context.Context, chunks []*filer_pb.FileChunk) (release func(), err error) {
	largest := uint64(0)
	for _, chunk := range chunks {
		largest = max(largest, chunk.Size)
	}
	return s3a.holdCopyBuffer(ctx, int64(largest))
}

// deleteCopiedChunks removes chunks a copy wrote for an entry that was never
// written. It is best-effort: a failed delete is logged and leaves the needles
// for volume.fsck, and never changes the error the client is answered with.
func (s3a *S3ApiServer) deleteCopiedChunks(chunks []*filer_pb.FileChunk) {
	written := make([]*filer_pb.FileChunk, 0, len(chunks))
	for _, chunk := range chunks {
		if chunk != nil {
			written = append(written, chunk)
		}
	}
	if len(written) == 0 {
		return
	}
	glog.V(1).Infof("copy failed, deleting %d chunks it wrote", len(written))
	s3a.deleteOrphanedChunks(context.Background(), written)
}

// chunkCopyRollback collects the chunks a sequential, multi-step copy writes
// and deletes them if the copy ends without commit.
type chunkCopyRollback struct {
	s3a       *S3ApiServer
	chunks    []*filer_pb.FileChunk
	committed bool
}

func (s3a *S3ApiServer) newChunkCopyRollback() *chunkCopyRollback {
	return &chunkCopyRollback{s3a: s3a}
}

func (c *chunkCopyRollback) add(chunk *filer_pb.FileChunk) {
	c.chunks = append(c.chunks, chunk)
}

// commit keeps the chunks: the copy succeeded and the caller owns them now.
func (c *chunkCopyRollback) commit() { c.committed = true }

// release is deferred by the copy; it deletes the chunks unless commit ran.
func (c *chunkCopyRollback) release() {
	if !c.committed {
		c.s3a.deleteCopiedChunks(c.chunks)
	}
}

// chunkFidKey identifies a chunk's needle independent of how its file id is
// spelled.
func chunkFidKey(c *filer_pb.FileChunk) string {
	fid := c.GetFid()
	if fid == nil {
		fid, _ = filer_pb.ToFileIdObject(c.GetFileIdString())
	}
	if fid == nil {
		return c.GetFileIdString()
	}
	return fmt.Sprintf("%d,%x,%x", fid.VolumeId, fid.FileKey, fid.Cookie)
}

// copyOwnedChunks returns the chunks a failed copy may delete: the chunks it
// wrote (dstChunks) and the manifest chunks folded over them (entryChunks),
// minus any needle the source entry also holds. A copy that reuses the source's
// chunks (SSE-KMS key rotation onto the same key) writes none of its own for
// them, so those must stay.
func copyOwnedChunks(srcChunks, dstChunks, entryChunks []*filer_pb.FileChunk) []*filer_pb.FileChunk {
	shared := make(map[string]struct{}, len(srcChunks))
	for _, chunk := range srcChunks {
		shared[chunkFidKey(chunk)] = struct{}{}
	}
	var owned []*filer_pb.FileChunk
	seen := make(map[string]struct{}, len(dstChunks))
	take := func(chunk *filer_pb.FileChunk) {
		if chunk == nil {
			return
		}
		key := chunkFidKey(chunk)
		if _, isShared := shared[key]; isShared {
			return
		}
		if _, dup := seen[key]; dup {
			return
		}
		seen[key] = struct{}{}
		owned = append(owned, chunk)
	}
	for _, chunk := range dstChunks {
		take(chunk)
	}
	for _, chunk := range entryChunks {
		if chunk.GetIsChunkManifest() {
			take(chunk)
		}
	}
	return owned
}
