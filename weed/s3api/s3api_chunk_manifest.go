package s3api

import (
	"context"
	"io"
	"math"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// saveManifestChunk stores manifest blobs, assigning volumes against the
// object's filer path so bucket placement rules apply. They are encrypted when
// cipher is set or the gateway encrypts all.
func (s3a *S3ApiServer) saveManifestChunk(filePath string, bucket string, ttlSec int32, cipher bool) filer.SaveDataAsChunkFunctionType {
	collection := ""
	if s3a.option.FilerGroup != "" {
		collection = s3a.getCollectionName(bucket)
	}
	return func(reader io.Reader, name string, offset int64, tsNs int64, expectedDataSize uint64) (*filer_pb.FileChunk, error) {
		return filer.SaveGatewayDataAsChunk(filer.GatewayChunkUploadRequest{
			FilerClient: s3a,
			Reader:      reader,
			FullPath:    filePath,
			Offset:      offset,
			TsNs:        tsNs,
			Collection:  collection,
			TtlSec:      ttlSec,
			DataCenter:  s3a.option.DataCenter,
			Cipher:      cipher || s3a.cipher,
		})
	}
}

// manifestizeChunks folds a large flat chunk list into manifest chunks. A
// failed fold falls back to the flat list, which is still a correct object.
func (s3a *S3ApiServer) manifestizeChunks(filePath string, bucket string, ttlSec int32, chunks []*filer_pb.FileChunk) []*filer_pb.FileChunk {
	folded, err := filer.MaybeManifestize(s3a.saveManifestChunk(filePath, bucket, ttlSec, filer.HasCipherKey(chunks)), func(orphaned []*filer_pb.FileChunk) { s3a.deleteOrphanedChunks(context.Background(), orphaned) }, chunks)
	if err != nil {
		glog.V(0).Infof("MaybeManifestize %s: %v", filePath, err)
	}
	return folded
}

// manifestResolveErrorCode answers a failure to read manifest chunks: SlowDown
// when their volume servers refused the read for load, as CopyObject answers
// a refused source read, and InternalError otherwise.
func manifestResolveErrorCode(err error) s3err.ErrorCode {
	if isVolumeReadRefused(err) {
		return s3err.ErrTooManyRequest
	}
	return s3err.ErrInternalError
}

// flattenManifestChunks resolves manifest chunks into flat data chunks, cut to
// each manifest's span since the flat list no longer carries it, returning the
// resolved-away manifests for callers that must delete the superseded blobs
// once they own the data chunks.
func (s3a *S3ApiServer) flattenManifestChunks(ctx context.Context, entry *filer_pb.Entry) ([]*filer_pb.FileChunk, error) {
	if entry == nil || !filer.HasChunkManifest(entry.GetChunks()) {
		return nil, nil
	}
	dataChunks, manifestChunks, err := filer.ResolveChunkManifest(ctx, s3a.createLookupFileIdFunction(), entry.GetChunks(), 0, math.MaxInt64, s3a.filerClient, true)
	if err != nil {
		return nil, err
	}
	entry.Chunks = dataChunks
	return manifestChunks, nil
}
