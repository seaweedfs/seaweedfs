package mount

import (
	"fmt"
	"io"
	"syscall"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// shouldCacheUploadedChunk decides whether a just-uploaded chunk's bytes are
// put in the local chunk cache. The first chunk (small files) is always cached.
// Peer sharing needs every chunk cached so it can be served back on FetchChunk.
// A read-auth mount needs every chunk cached too: it holds no volume read key
// and reads a chunk with a filer-issued per-fid token the filer can mint only
// after the chunk's entry is published, so a chunk this handle just uploaded
// has no token until the next metadata flush; caching it lets a read-after-write
// of that chunk be served locally instead of failing on a token-less volume
// fetch. Gated on chunkCache != nil (-cacheCapacityMB=0 disables the cache).
func (wfs *WFS) shouldCacheUploadedChunk(offset int64) bool {
	return wfs.chunkCache != nil && (offset == 0 || wfs.peerAnnouncer != nil || wfs.readAuth != nil)
}

// maybeManifestize folds a file's chunks into manifests as
// filer.MaybeManifestize does, except on a mount with a scoped filer token: a
// filer serving a scoped token stores only the manifests it wrote itself and
// refuses any other, since a manifest could name chunks the token may not
// reach. Such a mount keeps chunk lists flat and leaves folding to the filer;
// its later commits send the filer's manifests back as they were stored.
func (wfs *WFS) maybeManifestize(fullPath util.FullPath, chunks []*filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
	if wfs.chunkProofs != nil && wfs.filerTokenScoped() {
		return chunks, nil
	}
	return filer.MaybeManifestize(wfs.uploadAsChunk(fullPath, wfs.option.Cipher || filer.HasCipherKey(chunks)), nil, chunks)
}

func (wfs *WFS) saveDataAsChunk(fullPath util.FullPath) filer.SaveDataAsChunkFunctionType {
	return wfs.uploadAsChunk(fullPath, wfs.option.Cipher)
}

func (wfs *WFS) uploadAsChunk(fullPath util.FullPath, cipher bool) filer.SaveDataAsChunkFunctionType {

	// Backstop: FUSE entry points sanitize names before they reach
	// inodeToPath, but async flush paths (e.g. writebackCache, handles whose
	// RememberPath was set from an older code path) may still carry bytes
	// that predate sanitization. Proto3 string fields require valid UTF-8,
	// so scrub the full path once here before every AssignVolume call.
	assignPath := fullPath.Sanitized()

	return func(reader io.Reader, filename string, offset int64, tsNs int64, _ uint64) (chunk *filer_pb.FileChunk, err error) {
		if wfs.option.SSES3CSIWrite {
			return nil, syscall.EOPNOTSUPP
		}
		uploader, err := operation.NewUploader()
		if err != nil {
			return
		}

		// WantMd5 gives mount writes a real filer.ETag (server echoes Content-MD5 back).
		uploadOption := &operation.UploadOption{
			Filename:          filename,
			Cipher:            cipher,
			IsInputCompressed: false,
			MimeType:          "",
			PairMap:           nil,
			WantMd5:           true,
		}
		if wfs.option.VolumeServerAccess == "filerProxy" {
			// getCurrentFiler() can change on failover, so read it per attempt.
			uploadOption.GenUploadUrl = func(host, fileId string) string {
				return util_http.ProxyChunkUrl(wfs.getCurrentFiler().ToHttpAddress(), fileId)
			}
		}

		// A filer serving a scoped token stores the chunk only with the
		// assignment proof it returns, so make room to keep it first.
		if err = wfs.chunkProofs.reserve(1); err != nil {
			glog.V(0).Infof("upload data %v: %v", filename, err)
			return nil, fmt.Errorf("upload data: %w", err)
		}
		fileId, uploadResult, err, data := uploader.UploadWithRetry(
			wfs,
			&filer_pb.AssignVolumeRequest{
				Count:       1,
				Replication: wfs.option.Replication,
				Collection:  wfs.option.Collection,
				TtlSec:      wfs.option.TtlSec,
				DiskType:    string(wfs.option.DiskType),
				DataCenter:  wfs.option.DataCenter,
				Path:        assignPath,
			},
			uploadOption, reader,
		)

		if err != nil {
			wfs.chunkProofs.unreserve(1)
			glog.V(0).Infof("upload data %v: %v", filename, err)
			return nil, fmt.Errorf("upload data: %w", err)
		}
		if uploadResult.Error != "" {
			wfs.chunkProofs.unreserve(1)
			glog.V(0).Infof("upload failure %v: %v", filename, err)
			return nil, fmt.Errorf("upload result: %v", uploadResult.Error)
		}
		wfs.chunkProofs.keep(fileId, uploadResult.AssignAuth, 1)

		// shouldCacheUploadedChunk explains when and why every uploaded
		// chunk is cached (peer sharing, and read-auth read-after-write).
		shouldCache := wfs.shouldCacheUploadedChunk(offset)
		if shouldCache {
			wfs.chunkCache.SetChunk(fileId, data)
		}
		// Announce every uploaded chunk so the tier-2 directory fills
		// in as the file is written. Without this, the per-fetch
		// announce path only bootstraps after someone else has already
		// pulled a chunk via peer — which can't happen if nobody has
		// told the directory who holds the chunk. Skip the announce
		// when we couldn't cache (no point advertising bytes we can't
		// actually serve back).
		if wfs.peerAnnouncer != nil && shouldCache {
			wfs.peerAnnouncer.EnqueueAnnounce(fileId)
		}

		chunk = uploadResult.ToPbFileChunk(fileId, offset, tsNs)
		return chunk, nil
	}
}
