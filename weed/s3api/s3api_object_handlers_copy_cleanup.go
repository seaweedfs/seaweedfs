package s3api

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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
func (s3a *S3ApiServer) copyChunksConcurrently(n int, copyOne func(i int) (*filer_pb.FileChunk, error)) ([]*filer_pb.FileChunk, error) {
	dstChunks := make([]*filer_pb.FileChunk, n)
	executor := util.NewLimitedConcurrentExecutor(chunkCopyConcurrency)
	errChan := make(chan error, n)
	var failed atomic.Bool

	started := 0
	for i := 0; i < n && !failed.Load(); i++ {
		chunkIndex := i
		started++
		executor.Execute(func() {
			if failed.Load() {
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
	if firstErr != nil {
		s3a.deleteCopiedChunks(dstChunks)
		return nil, firstErr
	}
	return dstChunks, nil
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
	s3a.deleteOrphanedChunks(written)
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
	seen := make(map[string]struct{}, len(dstChunks)+len(entryChunks))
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

// deleteCopiedChunksIfNotLanded deletes chunks a copy wrote when its write of
// the entry at dir/name failed, but only if no filer holds an entry there that
// references them. A failed write does not prove the entry is absent (the
// response can be lost after the commit), and chunks deleted under a stored
// entry would break the object, which is worse than the leak; an answer the
// lookups cannot settle keeps the chunks.
func (s3a *S3ApiServer) deleteCopiedChunksIfNotLanded(bucket, object, dir, name string, chunks []*filer_pb.FileChunk) {
	if len(chunks) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), createLookupTimeout)
	defer cancel()

	targets := s3a.createTargetFilers(s3a.routableWriteOwner(bucket, object), bucket, object)
	existing, uncertain := s3a.lookupCommittedEntry(ctx, targets, dir, name)
	if len(targets) == 0 || uncertain {
		glog.Warningf("copy to %s/%s failed and its outcome could not be confirmed, keeping %d copied chunks", dir, name, len(chunks))
		return
	}
	if existing != nil {
		dataChunks, manifestChunks, err := filer.ResolveChunkManifest(ctx, s3a.createLookupFileIdFunction(), existing.GetChunks(), 0, math.MaxInt64, s3a.filerClient, false)
		if err != nil {
			glog.Warningf("copy to %s/%s failed and the stored entry could not be resolved, keeping %d copied chunks: %v", dir, name, len(chunks), err)
			return
		}
		held := make(map[string]struct{}, len(dataChunks)+len(manifestChunks))
		for _, chunk := range dataChunks {
			held[chunkFidKey(chunk)] = struct{}{}
		}
		for _, chunk := range manifestChunks {
			held[chunkFidKey(chunk)] = struct{}{}
		}
		for _, chunk := range chunks {
			if _, ok := held[chunkFidKey(chunk)]; ok {
				glog.Warningf("copy to %s/%s failed but the entry exists, keeping its chunks", dir, name)
				return
			}
		}
	}
	s3a.deleteOrphanedChunks(chunks)
}
