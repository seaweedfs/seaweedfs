package mount

import (
	"context"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// truncateManifestWait bounds all the manifest reads of one truncate, which
// hold the handle's locks.
const truncateManifestWait = time.Minute

// truncateManifestResolver reads the chunks of one manifest for a truncate.
// Tests replace it.
var truncateManifestResolver = func(ctx context.Context, wfs *WFS, manifest *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
	return filer.ResolveOneChunkManifest(ctx, wfs.LookupFn(), manifest, wfs.CacheInvalidator())
}

// cutThroughManifests returns chunks with each manifest a cut at size goes
// through replaced by the chunks it holds (filer.ExpandManifestsAt), and
// whether it replaced one. The manifest reads share one deadline. The chunks
// are first registered for filer-issued read tokens under path: a truncate by
// path, with no open handle, has not registered them, and a mount without a
// signing key reads a manifest only with such a token.
func (wfs *WFS) cutThroughManifests(ctx context.Context, path util.FullPath, chunks []*filer_pb.FileChunk, size int64) ([]*filer_pb.FileChunk, bool, error) {
	if !slices.ContainsFunc(chunks, func(chunk *filer_pb.FileChunk) bool { return filer.CutGoesThrough(chunk, size) }) {
		return chunks, false, nil
	}
	wfs.readAuth.Track(path, chunks)
	ctx, cancel := context.WithTimeout(ctx, truncateManifestWait)
	defer cancel()
	return filer.ExpandManifestsAt(chunks, size, func(manifest *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
		return truncateManifestResolver(ctx, wfs, manifest)
	})
}
