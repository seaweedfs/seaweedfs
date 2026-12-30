package filersink

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// chunkCleanupTimeout bounds the best-effort deletes of a failed copy, so a
// target that hangs holds up the retry only this long.
const chunkCleanupTimeout = time.Minute

// storedFileIds are the file ids one copy stored on the target, those inside
// manifests included.
type storedFileIds struct {
	mu      sync.Mutex
	fileIds []string
}

func (s *storedFileIds) add(fileId string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fileIds = append(s.fileIds, fileId)
}

// replicateChunks copies the chunks of an entry. When one of them fails, no
// entry will name the others, so those already stored are deleted again.
func (fs *FilerSink) replicateChunks(ctx context.Context, sourceChunks []*filer_pb.FileChunk, path string, replayed *filer_pb.Entry, topLevelId string) (replicatedChunks []*filer_pb.FileChunk, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	stored := &storedFileIds{}
	replicatedChunks, err = fs.copyChunks(ctx, sourceChunks, path, replayed, topLevelId, stored)
	if err != nil {
		fs.deleteAbandonedChunks(ctx, path, stored.fileIds)
		return nil, err
	}
	return replicatedChunks, nil
}

// deleteAbandonedChunks best-effort deletes chunks of path from the target. Only
// for chunks that no save has named: a save that failed may have stored its entry.
func (fs *FilerSink) deleteAbandonedChunks(ctx context.Context, path string, fileIds []string) {
	if len(fileIds) == 0 {
		return
	}
	glog.V(0).Infof("delete %d chunks of %s, which was not copied whole", len(fileIds), path)
	ctx, cancel := context.WithTimeout(ctx, chunkCleanupTimeout)
	defer cancel()

	if fs.writeChunkByFiler {
		fs.deleteChunksByFiler(ctx, path, fileIds)
		return
	}
	// The upload tokens are likely to have expired, and a batch delete needs none.
	for _, result := range operation.DeleteFileIdsWithCookies(ctx, fs.grpcDialOption, fileIds, func(vids []string) (map[string]*operation.LookupResult, error) {
		return fs.lookupTargetVolumes(ctx, vids)
	}) {
		if result.Error != "" && result.Status != http.StatusNotFound {
			glog.Warningf("delete chunk %s of %s: %s", result.FileId, path, result.Error)
		}
	}
}

func (fs *FilerSink) deleteChunksByFiler(ctx context.Context, path string, fileIds []string) {
	uploader, err := fs.getUploader()
	if err != nil {
		glog.Warningf("delete chunks of %s: %v", path, err)
		return
	}
	jwt := func() security.EncodedJwt {
		if fs.jwtForFiler != nil {
			return fs.jwtForFiler(true)
		}
		return security.EncodedJwt(util_http.JwtForFilerServer(true))
	}
	chunkUrls := make([]string, len(fileIds))
	for i, fileId := range fileIds {
		chunkUrls[i] = util_http.ProxyChunkUrl(fs.address, fileId)
	}
	uploader.DeleteAbandonedChunks(ctx, chunkUrls, jwt)
}

func (fs *FilerSink) lookupTargetVolumes(ctx context.Context, vids []string) (map[string]*operation.LookupResult, error) {
	results := make(map[string]*operation.LookupResult, len(vids))
	err := fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.LookupVolume(ctx, &filer_pb.LookupVolumeRequest{VolumeIds: vids})
		if err != nil {
			return err
		}
		for vid, locations := range resp.LocationsMap {
			result := &operation.LookupResult{VolumeOrFileId: vid}
			for _, location := range locations.Locations {
				result.Locations = append(result.Locations, operation.Location{
					Url:        location.Url,
					PublicUrl:  location.PublicUrl,
					DataCenter: location.DataCenter,
					GrpcPort:   int(location.GrpcPort),
				})
			}
			results[vid] = result
		}
		return nil
	})
	return results, err
}
