package operation

import (
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/seaweedfs/seaweedfs/weed/security"
)

const abandonedChunkDeleteConcurrency = 16

// DeleteAbandonedChunks best-effort deletes uploaded chunks that nobody will
// use. It ends once ctx is done.
func (uploader *Uploader) DeleteAbandonedChunks(ctx context.Context, chunkUrls []string, jwt func() security.EncodedJwt) {
	var group errgroup.Group
	group.SetLimit(abandonedChunkDeleteConcurrency)
	for _, chunkUrl := range chunkUrls {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error {
			if ctx.Err() == nil {
				uploader.deleteAbandonedChunk(ctx, chunkUrl, jwt())
			}
			return nil
		})
	}
	group.Wait()
}
