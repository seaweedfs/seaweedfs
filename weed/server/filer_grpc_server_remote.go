package weed_server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (fs *FilerServer) CacheRemoteObjectToLocalCluster(ctx context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	// Use singleflight to deduplicate concurrent caching requests for the same object.
	// This benefits all clients: S3 API, filer HTTP, Hadoop, etc.
	cacheKey := req.Directory + "/" + req.Name

	// A caller's size bound is enforced on the entry it resolves, before it
	// joins the shared download: the rejection stays with the bounded caller
	// while allowed downloads still dedupe by path across all callers.
	if req.MaxSize > 0 {
		if entry, _, err := fs.fencedFindEntry(ctx, util.JoinPath(req.Directory, req.Name)); err == nil &&
			entry.IsInRemoteOnly() && entry.Remote.RemoteSize > req.MaxSize {
			return nil, &remoteObjectTooLargeError{path: cacheKey, size: entry.Remote.RemoteSize, limit: req.MaxSize}
		}
	}

	// Detach from caller ctx: on failure the error path deletes every chunk
	// already written, so cancelling mid-download loses all progress. For
	// blobs large enough that the download outlasts the caller's timeout
	// the retry loop never converges.
	bgCtx := context.WithoutCancel(ctx)

	for {
		// DoChan (vs Do) so the caller can bail out on ctx.Done() while the
		// singleflight goroutine keeps caching on bgCtx; otherwise this handler
		// goroutine stays blocked for the full download after the client is gone.
		ch := fs.remoteCacheGroup.DoChan(cacheKey, func() (interface{}, error) {
			return fs.doCacheRemoteObjectToLocalCluster(bgCtx, req)
		})

		select {
		case <-ctx.Done():
			// Caller gave up; the detached cache keeps running and a later
			// request will find the entry cached (or join the same singleflight).
			return nil, ctx.Err()
		case res := <-ch:
			if res.Shared {
				glog.V(2).Infof("CacheRemoteObjectToLocalCluster: shared result for %s", cacheKey)
			}
			if res.Err != nil {
				var tooLarge *remoteObjectTooLargeError
				if errors.As(res.Err, &tooLarge) && (req.MaxSize == 0 || tooLarge.size <= req.MaxSize) {
					// The shared flight ran under a co-tenant's tighter bound; this
					// caller's own bound allows the object, so it starts a fresh
					// flight rather than share that rejection.
					continue
				}
				return nil, cacheRemoteObjectError(res.Err)
			}
			if res.Val == nil {
				return nil, fmt.Errorf("unexpected nil result from singleflight")
			}
			resp, ok := res.Val.(*filer_pb.CacheRemoteObjectToLocalClusterResponse)
			if !ok {
				return nil, fmt.Errorf("unexpected result type from singleflight")
			}
			return resp, nil
		}
	}
}

// remoteObjectTooLargeError reports that the entry a shared download resolved
// exceeds a bound. It travels through the singleflight result, so callers
// whose own bound permits the size retry instead of inheriting the rejection.
type remoteObjectTooLargeError struct {
	path  string
	size  int64
	limit int64
}

func (e *remoteObjectTooLargeError) Error() string {
	return fmt.Sprintf("remote object %s is %d bytes, over the %d byte limit", e.path, e.size, e.limit)
}

// doCacheRemoteObjectToLocalCluster performs the actual caching operation.
// This is called from singleflight, so only one instance runs per object.
func (fs *FilerServer) doCacheRemoteObjectToLocalCluster(ctx context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (resp *filer_pb.CacheRemoteObjectToLocalClusterResponse, err error) {
	for range 3 { // the object can be replaced again while it downloads
		if resp, err = fs.cacheRemoteObjectOnce(ctx, req); err != errRemoteEntryFollowed {
			break
		}
	}
	return resp, err
}

// errRemoteEntryFollowed asks for another try: the remote had another object
// than the entry described, and by now the entry describes that one.
var errRemoteEntryFollowed = fmt.Errorf("%w while it was read", remote_storage.ErrRemoteObjectChanged)

func (fs *FilerServer) cacheRemoteObjectOnce(ctx context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	lockPath := util.JoinPath(req.Directory, req.Name)
	entry, logTsNs, err := fs.fencedFindEntry(ctx, lockPath)

	if err == filer_pb.ErrNotFound {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("find entry %s/%s: %v", req.Directory, req.Name, err)
	}

	resp := &filer_pb.CacheRemoteObjectToLocalClusterResponse{LogTsNs: logTsNs, LogSignature: fs.filer.Signature}

	// Early return if not a remote-only object or already cached
	if entry.Remote == nil || entry.Remote.RemoteSize == 0 || filer_pb.IsRemoteCut(entry.Extended, entry.Remote) {
		resp.Entry = entry.ToProtoEntry()
		return resp, nil
	}
	if len(entry.GetChunks()) > 0 {
		// Already has local chunks - already cached
		glog.V(2).Infof("CacheRemoteObjectToLocalCluster: %s/%s already cached (%d chunks)", req.Directory, req.Name, len(entry.GetChunks()))
		resp.Entry = entry.ToProtoEntry()
		return resp, nil
	}

	// Enforce the bound on the entry this flight downloads: the caller's
	// pre-flight check read an entry a remote metadata refresh can replace.
	if req.MaxSize > 0 && entry.Remote.RemoteSize > req.MaxSize {
		return nil, &remoteObjectTooLargeError{path: string(lockPath), size: entry.Remote.RemoteSize, limit: req.MaxSize}
	}

	glog.V(1).Infof("CacheRemoteObjectToLocalCluster: caching %s/%s (remote size: %d)", req.Directory, req.Name, entry.Remote.RemoteSize)

	readDir, readName := fs.filer.RemoteReadPath(entry, req.Directory, req.Name)
	storageConf, remoteLocation, err := fs.resolveMountedRemote(ctx, readDir, readName)
	if err != nil {
		return nil, err
	}
	remoteLocation.IfMatchEtag = entry.Remote.RemoteETag

	// The fill serves a read, so it is refused only where the folder itself is
	// read-only, not for a rule of the objects in it.
	placementCtx := ctx
	if !fs.filer.FilerConf.MatchStorageRule(req.Directory).ReadOnly {
		placementCtx = context.WithValue(ctx, pastReadOnlyKey{}, true)
	}
	so, err := fs.detectStorageOption(placementCtx, string(lockPath), "", "", 0, "", "", "", "")
	if err != nil {
		return resp, err
	}
	// The entry never expires, and with chunks listed nothing fetches them again.
	so.TtlSeconds = 0
	if err := fs.checkRemoteObjectFits(ctx, entry, so.Replication, storageConf, remoteLocation); err != nil {
		return nil, fs.convergeOnRemote(ctx, lockPath, entry, storageConf, remoteLocation, err)
	}
	assignRequest, altRequest := so.ToAssignRequests(1)

	// adaptive chunk size: target ~32 chunks per file to balance
	// per-chunk overhead (volume assign, gRPC, needle write) against parallelism
	chunkSize := int64(5 * 1024 * 1024) // 5MB floor
	maxChunkSize := min(max(int64(fs.option.MaxMB)*1024*1024, chunkSize), maxRemoteCacheChunkSize)
	targetChunks := int64(32)
	if entry.Remote.RemoteSize/targetChunks > chunkSize {
		chunkSize = entry.Remote.RemoteSize / targetChunks
		if chunkSize > maxChunkSize {
			chunkSize = maxChunkSize
		}
	}
	// no more than 1000 chunks, unless a thousandth of the object is over the limit
	chunkSize = max(chunkSize, min((entry.Remote.RemoteSize-1)/1000+1, maxRemoteCacheChunkSize))

	// Now that chunkSize is known, hint it to the master so per-chunk
	// assigns don't fall back to the 1 MB default estimate. Slightly over-
	// estimates for the final partial chunk (< chunkSize) by design.
	assignRequest.ExpectedDataSize = uint64(chunkSize)
	if altRequest != nil {
		altRequest.ExpectedDataSize = uint64(chunkSize)
	}

	var chunks []*filer_pb.FileChunk
	var failedFileIds []string
	var chunksMu sync.Mutex
	var fetchAndWriteErr error
	var wg sync.WaitGroup

	chunkConcurrency := int(req.ChunkConcurrency)
	if chunkConcurrency <= 0 {
		chunkConcurrency = 8
	} else if chunkConcurrency > 1024 {
		glog.V(0).Infof("capping chunkConcurrency from %d to 1024", chunkConcurrency)
		chunkConcurrency = 1024
	}
	downloadConcurrency := req.DownloadConcurrency
	if downloadConcurrency > 1024 {
		glog.V(0).Infof("capping downloadConcurrency from %d to 1024", downloadConcurrency)
		downloadConcurrency = 1024
	}

	// A failed chunk fails the object, so none is started after it. Those that
	// start side by side can still find the object replaced.
	goesOn := func(offset int64) bool {
		chunksMu.Lock()
		defer chunksMu.Unlock()
		return fetchAndWriteErr == nil || offset/chunkSize < int64(chunkConcurrency)
	}

	limitedConcurrentExecutor := util.NewLimitedConcurrentExecutor(chunkConcurrency)
	for offset := int64(0); offset < entry.Remote.RemoteSize && goesOn(offset); offset += chunkSize {
		localOffset := offset

		wg.Add(1)
		limitedConcurrentExecutor.Execute(func() {
			defer wg.Done()
			chunksMu.Lock()
			replaced := errors.Is(fetchAndWriteErr, remote_storage.ErrRemoteObjectChanged)
			chunksMu.Unlock()
			if replaced {
				return // the remote refuses the other chunks just the same
			}
			size := min(chunkSize, entry.Remote.RemoteSize-localOffset)

			// assign one volume server
			assignResult, err := operation.Assign(ctx, fs.filer.GetMaster, fs.masterGrpcDialOption(), assignRequest, altRequest)
			if err != nil {
				chunksMu.Lock()
				if fetchAndWriteErr == nil {
					fetchAndWriteErr = err
				}
				chunksMu.Unlock()
				return
			}
			if assignResult.Error != "" {
				chunksMu.Lock()
				if fetchAndWriteErr == nil {
					fetchAndWriteErr = fmt.Errorf("assign: %v", assignResult.Error)
				}
				chunksMu.Unlock()
				return
			}
			fileId, parseErr := needle.ParseFileIdFromString(assignResult.Fid)
			if parseErr != nil {
				chunksMu.Lock()
				if fetchAndWriteErr == nil {
					fetchAndWriteErr = fmt.Errorf("unrecognized file id %s: %v", assignResult.Fid, parseErr)
				}
				chunksMu.Unlock()
				return
			}

			var replicas []*volume_server_pb.FetchAndWriteNeedleRequest_Replica
			for _, r := range assignResult.Replicas {
				replicas = append(replicas, &volume_server_pb.FetchAndWriteNeedleRequest_Replica{
					Url:       r.Url,
					PublicUrl: r.PublicUrl,
					GrpcPort:  int32(r.GrpcPort),
				})
			}

			// tell filer to tell volume server to download into needles
			assignedServerAddress := pb.NewServerAddressWithGrpcPort(assignResult.Url, assignResult.GrpcPort)
			var etag string
			err = operation.WithVolumeServerClient(false, assignedServerAddress, fs.volumeGrpcDialOption(), func(volumeServerClient volume_server_pb.VolumeServerClient) error {
				resp, fetchErr := volumeServerClient.FetchAndWriteNeedle(context.Background(), &volume_server_pb.FetchAndWriteNeedleRequest{
					VolumeId:            uint32(fileId.VolumeId),
					NeedleId:            uint64(fileId.Key),
					Cookie:              uint32(fileId.Cookie),
					Offset:              localOffset,
					Size:                size,
					Replicas:            replicas,
					Auth:                string(assignResult.Auth),
					DownloadConcurrency: downloadConcurrency,
					RemoteConf:          storageConf,
					RemoteLocation:      remoteLocation,
				})
				if fetchErr != nil {
					return fetchAndWriteError(assignResult.Url, remoteLocation.Path, fetchErr)
				}
				etag = resp.ETag
				return nil
			})

			if err != nil {
				chunksMu.Lock()
				// a replaced object has the entry follow it, whatever else failed first
				if fetchAndWriteErr == nil || errors.Is(err, remote_storage.ErrRemoteObjectChanged) {
					fetchAndWriteErr = err
				}
				failedFileIds = append(failedFileIds, assignResult.Fid)
				chunksMu.Unlock()
				return
			}

			chunk := &filer_pb.FileChunk{
				FileId:       assignResult.Fid,
				Offset:       localOffset,
				Size:         uint64(size),
				ModifiedTsNs: time.Now().UnixNano(),
				ETag:         etag,
				Fid: &filer_pb.FileId{
					VolumeId: uint32(fileId.VolumeId),
					FileKey:  uint64(fileId.Key),
					Cookie:   uint32(fileId.Cookie),
				},
			}
			chunksMu.Lock()
			chunks = append(chunks, chunk)
			chunksMu.Unlock()
		})
	}

	wg.Wait()

	chunksMu.Lock()
	err = fetchAndWriteErr
	// Sort chunks by offset to maintain file order
	sort.Slice(chunks, func(i, j int) bool {
		return chunks[i].Offset < chunks[j].Offset
	})
	chunksMu.Unlock()
	if err != nil {
		// Clean up every chunk sent to a volume server: a failed write can still
		// have stored some of its copies. Without this, partial downloads leave
		// orphaned needles in volume servers that accumulate across retry cycles
		// and cannot be reclaimed by vacuum.
		fs.filer.DeleteFailedUploads(failedFileIds...)
		fs.filer.DeleteUncommittedChunks(ctx, chunks)
		// Compact only for chunks known to be stored: the master compacts a
		// requested volume even when it has no garbage.
		if fs.option.RemoteCacheEvictThreshold > 0 && isRemoteCacheCapacityError(err) {
			fileIds := make([]string, 0, len(chunks))
			for _, chunk := range chunks {
				fileIds = append(fileIds, chunk.GetFileIdString())
			}
			fs.notePendingRemoteCacheVids(fileIds)
			go fs.reclaimRemoteCacheSpace(fs.evictCtx(), entry.Remote.RemoteSize, nil)
		}
		return nil, fs.convergeOnRemote(ctx, lockPath, entry, storageConf, remoteLocation, err)
	}

	chunks, err = filer.MaybeManifestize(fs.saveAsChunk(ctx, so, false), fs.filer.DeleteChunksNotRecursive, chunks)
	if err != nil {
		glog.V(0).InfofCtx(ctx, "MaybeManifestize %s: %v", lockPath, err) // the flat list is correct too
	}

	// Commit under the mutation path lock so a fenced lookup cannot land
	// between the store update and its notification, handing out
	// under-versioned state. Re-read under it: the entry may have changed
	// during the unlocked download, and the stale base would clobber it.
	unlock, _, err := fs.lockEntryWrite("CacheRemoteObjectToLocalCluster", lockPath)
	if err != nil {
		fs.filer.DeleteUncommittedChunks(ctx, chunks)
		return nil, err
	}
	// with its ancestors: a rename above would move the entry it listed uncached
	defer unlock()

	current, err := fs.filer.FindEntry(ctx, lockPath)
	// After the re-read, which can import the object from the remote and log
	// that event itself.
	commitLogTsNs := fs.filer.LogFenceTsNs()
	if err != nil {
		fs.filer.DeleteUncommittedChunks(ctx, chunks)
		if err == filer_pb.ErrNotFound {
			// Deleted while the download ran; keep the sentinel so callers
			// still surface a 404 rather than a generic failure.
			return nil, err
		}
		return nil, fmt.Errorf("find entry %s before commit: %v", lockPath, err)
	}
	if !filer.EqualEntry(current, entry) {
		// Changed during the download: that writer supersedes the cached
		// content. Return the current state, fenced at this read.
		fs.filer.DeleteUncommittedChunks(ctx, chunks)
		resp.Entry = current.ToProtoEntry()
		resp.LogTsNs = commitLogTsNs
		resp.LogSignature = fs.filer.Signature
		return resp, nil
	}

	garbage := entry.GetChunks()

	newEntry := entry.ShallowClone()
	newEntry.Chunks = chunks
	newEntry.Remote = proto.Clone(entry.Remote).(*filer_pb.RemoteEntry)
	newEntry.Remote.LastLocalSyncTsNs = time.Now().UnixNano()

	// this skips meta data log events

	fs.filer.StampEntryCommitTsNs(newEntry)
	if err := fs.filer.Store.UpdateEntry(context.Background(), newEntry); err != nil {
		fs.filer.ReleaseEntryCommitTsNs(newEntry.CommitTsNs)
		fs.filer.DeleteUncommittedChunks(ctx, chunks)
		return nil, err
	}
	fs.filer.DeleteChunks(ctx, entry.FullPath, garbage)

	ctx, eventSink := filer.WithMetadataEventSink(ctx)
	fs.filer.NotifyUpdateEvent(ctx, entry, newEntry, true, false, nil)

	resp.Entry = newEntry.ToProtoEntry()
	resp.MetadataEvent = eventSink.Last()
	resp.LogTsNs = commitLogTsNs
	resp.LogSignature = fs.filer.Signature

	return resp, nil

}

// resolveMountedRemote reads /etc/remote fresh (so conf changes need no restart)
// and maps dir/name to its remote storage conf and remote location.
func (fs *FilerServer) resolveMountedRemote(ctx context.Context, dir, name string) (*remote_pb.RemoteConf, *remote_pb.RemoteStorageLocation, error) {
	mappingEntry, err := fs.filer.FindEntry(ctx, util.JoinPath(filer.DirectoryEtcRemote, filer.REMOTE_STORAGE_MOUNT_FILE))
	if err != nil {
		return nil, nil, err
	}
	mappings, err := filer.UnmarshalRemoteStorageMappings(mappingEntry.Content)
	if err != nil {
		return nil, nil, err
	}

	localMountedDir, remoteStorageMountedLocation, err := filer.FindMountedRemoteMapping(mappings, dir)
	if err != nil {
		return nil, nil, err
	}

	storageConfEntry, err := fs.filer.FindEntry(ctx, util.JoinPath(filer.DirectoryEtcRemote, remoteStorageMountedLocation.Name+filer.REMOTE_STORAGE_CONF_SUFFIX))
	if err != nil {
		return nil, nil, err
	}
	storageConf := &remote_pb.RemoteConf{}
	if unMarshalErr := proto.Unmarshal(storageConfEntry.Content, storageConf); unMarshalErr != nil {
		return nil, nil, fmt.Errorf("unmarshal remote storage conf %s/%s: %v", filer.DirectoryEtcRemote, remoteStorageMountedLocation.Name+filer.REMOTE_STORAGE_CONF_SUFFIX, unMarshalErr)
	}

	remoteLocation := filer.MapFullPathToRemoteStorageLocation(util.FullPath(localMountedDir), remoteStorageMountedLocation, util.FullPath(dir).Child(name))
	return storageConf, remoteLocation, nil
}

// fetchAndWriteError restores the remote's sentinels from the volume server's
// answer, so they are told apart from failures worth retrying.
func fetchAndWriteError(volumeServer, path string, err error) error {
	for code, sentinel := range map[codes.Code]error{
		codes.NotFound:           remote_storage.ErrRemoteObjectNotFound,
		codes.FailedPrecondition: remote_storage.ErrRemoteObjectChanged,
	} {
		if st, ok := status.FromError(err); ok && st.Code() == code && strings.Contains(st.Message(), sentinel.Error()) {
			return fmt.Errorf("volume server %s fetchAndWrite %s: %w", volumeServer, path, sentinel)
		}
	}
	return fmt.Errorf("volume server %s fetchAndWrite %s: %v", volumeServer, path, err)
}

// cacheRemoteObjectError makes the sentinels canonical: they would cross gRPC as
// codes.Unknown, and remote callers classify a vanished entry or remote object by
// codes.NotFound, and a replaced remote object by codes.FailedPrecondition.
func cacheRemoteObjectError(err error) error {
	if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
		return status.Error(codes.NotFound, err.Error())
	}
	if errors.Is(err, remote_storage.ErrRemoteObjectChanged) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return err
}

// IsPermanentCacheError reports a CacheRemoteObjectToLocalCluster that failed for
// good. One that timed out goes on in the filer, and one that met another object
// than the entry described finds the entry following it next time.
func IsPermanentCacheError(err error) bool {
	if err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return false
	}
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Canceled, codes.FailedPrecondition:
		return false
	}
	return true
}

// convergeOnRemote has the entry at p follow a replaced remote object, or go with
// a deleted one, and returns the error of the fill that failed with err.
func (fs *FilerServer) convergeOnRemote(ctx context.Context, p util.FullPath, fetched *filer.Entry, storageConf *remote_pb.RemoteConf, remoteLocation *remote_pb.RemoteStorageLocation, err error) error {
	if errors.Is(err, remote_storage.ErrRemoteObjectChanged) {
		switch followErr := fs.followRemoteObject(ctx, p, fetched, storageConf, remoteLocation); {
		case followErr == nil:
			return errRemoteEntryFollowed
		case errors.Is(followErr, remote_storage.ErrRemoteObjectNotFound), errors.Is(followErr, filer_pb.ErrNotFound):
			err = followErr // deleted by now, or overwritten for good
		default:
			err = fmt.Errorf("%w, and its entry does not follow: %v", err, followErr)
		}
	}
	fs.pruneEntryMissingFromRemote(ctx, p, fetched, err)
	return err
}

// followRemoteObject has the entry at p describe the object that the remote has
// now. It refuses an entry that is more than a view of that object: one that the
// prune below would keep, one with a truncate still to reach the remote, and one
// whose rename is still to reach it. The last reads the object of its source,
// which the sync deletes only while the stamp describes it.
func (fs *FilerServer) followRemoteObject(ctx context.Context, p util.FullPath, fetched *filer.Entry, storageConf *remote_pb.RemoteConf, remoteLocation *remote_pb.RemoteStorageLocation) error {
	if !isPrunableRemoteEntry(fetched) || fetched.FileSize != uint64(fetched.Remote.RemoteSize) || len(fetched.Extended[filer.ExtRemoteRenameSourceKey]) > 0 {
		return errors.New("it is more than a view of the object")
	}
	if versioned, err := fs.filer.HasVersions(ctx, p); err != nil {
		return err
	} else if versioned {
		return fmt.Errorf("a version of %s has taken its remote object: %w", p, filer_pb.ErrNotFound)
	}
	client, err := BuildGuardedRemoteStorageClient(ctx, storageConf, fs.option.AllowUntrustedRemoteEndpoints)
	if err != nil {
		return err
	}
	live, err := client.StatFile(remoteLocation)
	if err != nil {
		return err
	}

	following := fetched.ShallowClone()
	following.Remote = live
	following.FileSize = uint64(live.RemoteSize)
	following.Mtime = time.Unix(live.RemoteMtime, 0)
	following.Extended = maps.Clone(fetched.Extended)
	following.ClearContentDigest()
	following.Extended = filer.MergeRemoteContentEncoding(live, following.Extended)
	dir, _ := p.DirAndName()
	_, err = fs.mutateFetchedEntry(ctx, p, fetched, &filer_pb.ObjectMutation{
		Type:      filer_pb.ObjectMutation_PUT,
		Directory: dir,
		Entry:     following.ToProtoEntry(),
	})
	return err
}

// pruneEntryMissingFromRemote converges the filer on the remote once the remote
// confirms the object is gone.
func (fs *FilerServer) pruneEntryMissingFromRemote(ctx context.Context, p util.FullPath, fetched *filer.Entry, fetchErr error) bool {
	if !errors.Is(fetchErr, remote_storage.ErrRemoteObjectNotFound) || !isPrunableRemoteEntry(fetched) {
		return false
	}
	dir, name := p.DirAndName()
	pruned, err := fs.mutateFetchedEntry(ctx, p, fetched, &filer_pb.ObjectMutation{
		Type:             filer_pb.ObjectMutation_DELETE,
		Directory:        dir,
		Name:             name,
		KeepRemoteObject: true,
	})
	if err != nil {
		glog.WarningfCtx(ctx, "prune %s missing from remote: %v", p, err)
	}
	if pruned {
		glog.V(0).InfofCtx(ctx, "pruned %s: its remote object no longer exists", p)
	}
	return pruned
}

// mutateFetchedEntry applies mutation to the entry at p only while it is still
// the one the failed fetch read: any write since then owns the path. The check
// and the mutation run as an object transaction so they land on the path's write
// owner, under the lock the S3 object writes take.
func (fs *FilerServer) mutateFetchedEntry(ctx context.Context, p util.FullPath, fetched *filer.Entry, mutation *filer_pb.ObjectMutation) (applied bool, err error) {
	resp, err := fs.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
		LockKey:  string(p),
		RouteKey: entryRouteKey(p),
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
			ExpectedEntry: fetched.ToProtoEntry(),
		}}},
		Mutations: []*filer_pb.ObjectMutation{mutation},
	})
	if err != nil || resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED {
		return false, err
	}
	if resp.Error != "" {
		return false, errors.New(resp.Error)
	}
	return true, nil
}

// isPrunableRemoteEntry admits only a file whose content lives solely on the
// remote. Version entries are left alone because their parent's latest-version
// pointer would dangle, and locked objects because pruning would bypass the
// lock.
func isPrunableRemoteEntry(entry *filer.Entry) bool {
	if entry == nil || entry.IsDirectory() || !entry.IsInRemoteOnly() {
		return false
	}
	if len(entry.Content) > 0 || len(entry.HardLinkId) > 0 {
		return false
	}
	if dir, _ := entry.FullPath.DirAndName(); strings.HasSuffix(dir, s3_constants.VersionsFolder) {
		return false
	}
	return !s3_objectlock.EntryHasActiveLock(entry.ToProtoEntry(), time.Now())
}

// endMountsUnder calls this filer like any other writer of the mount table does,
// so the write goes to the filer that decides on it.
func (fs *FilerServer) endMountsUnder(ctx context.Context, bucket util.FullPath) (location *remote_pb.RemoteStorageLocation, err error) {
	err = pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
		location, err = filer.EndMountsUnder(fs.peerContext(ctx), client, string(bucket))
		return err
	})
	return location, err
}
