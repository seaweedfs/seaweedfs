package weed_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Validates the preconditions. Returns true if GET/HEAD operation should not proceed.
// Preconditions supported are:
//
//	If-Modified-Since
//	If-Unmodified-Since
//	If-Match
//	If-None-Match
func checkPreconditions(w http.ResponseWriter, r *http.Request, entry *filer.Entry) bool {

	etag := filer.ETagEntry(entry)
	/// When more than one conditional request header field is present in a
	/// request, the order in which the fields are evaluated becomes
	/// important.  In practice, the fields defined in this document are
	/// consistently implemented in a single, logical order, since "lost
	/// update" preconditions have more strict requirements than cache
	/// validation, a validated cache is more efficient than a partial
	/// response, and entity tags are presumed to be more accurate than date
	/// validators. https://tools.ietf.org/html/rfc7232#section-5
	if entry.Attr.Mtime.IsZero() {
		return false
	}
	w.Header().Set("Last-Modified", entry.Attr.Mtime.UTC().Format(http.TimeFormat))
	lastModified := entry.Attr.Mtime.Truncate(time.Second) // what the client was told

	ifMatchValues := r.Header.Values("If-Match")
	ifUnmodifiedSinceHeader := r.Header.Get("If-Unmodified-Since")
	if len(ifMatchValues) != 0 {
		if !util.ETagListMatches(strings.Join(ifMatchValues, ","), etag, false) {
			w.WriteHeader(http.StatusPreconditionFailed)
			return true
		}
	} else if ifUnmodifiedSinceHeader != "" {
		if t, parseError := time.Parse(http.TimeFormat, ifUnmodifiedSinceHeader); parseError == nil {
			if t.Before(lastModified) {
				w.WriteHeader(http.StatusPreconditionFailed)
				return true
			}
		}
	}

	ifNoneMatchValues := r.Header.Values("If-None-Match")
	ifModifiedSinceHeader := r.Header.Get("If-Modified-Since")
	if len(ifNoneMatchValues) != 0 {
		if util.ETagListMatches(strings.Join(ifNoneMatchValues, ","), etag, true) {
			writeNotModified(w, r, entry, etag)
			return true
		}
	} else if ifModifiedSinceHeader != "" {
		if t, parseError := time.Parse(http.TimeFormat, ifModifiedSinceHeader); parseError == nil {
			if !t.Before(lastModified) {
				writeNotModified(w, r, entry, etag)
				return true
			}
		}
	}

	return false
}

// writeNotModified answers 304 with the caching headers of the 200 it stands for.
func writeNotModified(w http.ResponseWriter, r *http.Request, entry *filer.Entry, etag string) {
	for _, name := range []string{"Cache-Control", "Expires"} {
		if v, found := entry.Extended[name]; found {
			w.Header().Set(name, string(v))
		}
	}
	for param, values := range r.URL.Query() {
		if name := s3_constants.PassThroughHeaders[strings.ToLower(param)]; name == "Cache-Control" || name == "Expires" {
			w.Header().Set(name, values[0])
		}
	}
	SetEtag(w, etag)
	w.WriteHeader(http.StatusNotModified)
}

func (fs *FilerServer) GetOrHeadHandler(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(filer.WithReplicaRead(r.Context()))
	ctx := r.Context()
	path := r.URL.Path
	isForDirectory := strings.HasSuffix(path, "/")
	if isForDirectory && len(path) > 1 {
		path = path[:len(path)-1]
	}

	entry, err := fs.filer.FindEntry(ctx, util.FullPath(path))
	if err != nil {
		if path == "/" {
			fs.listDirectoryHandler(w, r)
			return
		}
		if err == filer_pb.ErrNotFound {
			glog.V(2).InfofCtx(ctx, "Not found %s: %v", path, err)
			stats.FilerHandlerCounter.WithLabelValues(stats.ErrorReadNotFound).Inc()
			w.WriteHeader(http.StatusNotFound)
		} else {
			glog.ErrorfCtx(ctx, "Internal %s: %v", path, err)
			stats.FilerHandlerCounter.WithLabelValues(stats.ErrorReadInternal).Inc()
			w.WriteHeader(http.StatusInternalServerError)
		}
		return
	}

	query := r.URL.Query()

	if entry.IsDirectory() {
		if fs.option.DisableDirListing {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if query.Get("metadata") == "true" {
			writeJsonQuiet(w, r, http.StatusOK, entry)
			return
		}
		// listDirectoryHandler checks ExposeDirectoryData internally
		fs.listDirectoryHandler(w, r)
		return
	}

	if query.Get("metadata") == "true" {
		if query.Get("resolveManifest") == "true" {
			if entry.Chunks, _, err = filer.ResolveChunkManifest(
				ctx,
				fs.filer.MasterClient.GetLookupFileIdFunction(),
				entry.GetChunks(), 0, math.MaxInt64, fs.filer.MasterClient, false); err != nil {
				err = fmt.Errorf("failed to resolve chunk manifest, err: %s", err.Error())
				writeJsonError(w, r, http.StatusInternalServerError, err)
				return
			}
		}
		writeJsonQuiet(w, r, http.StatusOK, entry)
		return
	}

	if checkPreconditions(w, r, entry) {
		return
	}

	// Generate ETag for response
	etag := filer.ETagEntry(entry)
	w.Header().Set("Accept-Ranges", "bytes")

	// mime type
	mimeType := entry.Attr.Mime
	if mimeType == "" {
		if ext := filepath.Ext(entry.Name()); ext != "" {
			mimeType = mime.TypeByExtension(ext)
		}
	}
	if mimeType != "" {
		w.Header().Set("Content-Type", mimeType)
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}

	// print out the header from extended properties
	// Filter out xattr-* (filesystem extended attributes) and internal SeaweedFS headers
	for k, v := range entry.Extended {
		if !strings.HasPrefix(k, "xattr-") && !s3_constants.IsSeaweedFSInternalHeader(k) {
			w.Header().Set(k, string(v))
		}
	}

	//Seaweed custom header are not visible to Vue or javascript
	seaweedHeaders := []string{}
	for header := range w.Header() {
		if strings.HasPrefix(header, "Seaweed-") {
			seaweedHeaders = append(seaweedHeaders, header)
		}
	}
	seaweedHeaders = append(seaweedHeaders, "Content-Disposition")
	w.Header().Set("Access-Control-Expose-Headers", strings.Join(seaweedHeaders, ","))

	SetEtag(w, etag)

	filename := entry.Name()
	AdjustPassthroughHeaders(w, r, filename)

	// For range processing, use the original content size, not the encrypted size
	// entry.Size() returns max(chunk_sizes, file_size) where chunk_sizes include encryption overhead
	// For SSE objects, we need the original unencrypted size for proper range validation
	totalSize := int64(entry.FileSize)

	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.FormatInt(totalSize, 10))
		return
	}

	if entry.Remote != nil && entry.Remote.RemoteSize > 0 {
		// inline content is served locally without chunks
		hit := !entry.IsInRemoteOnly() || len(entry.Content) > 0
		stats.RecordRemoteCacheRead(stats.RemoteCacheSourceFiler, fs.filer.DetectBucket(entry.FullPath), hit)
	}

	// Every part of a multipart Range is prepared on its own, so the origin
	// preflight below is memoized to one stat per request.
	statOriginAt := func(readDir, readName string) func() error {
		return sync.OnceValue(func() error {
			client, remoteLocation, err := fs.mountedRemoteClient(ctx, readDir, readName)
			if err != nil {
				return err
			}
			_, err = client.StatFile(remoteLocation)
			return err
		})
	}
	entryDir, entryName := entry.FullPath.DirAndName()
	statOrigin := statOriginAt(fs.filer.RemoteReadPath(entry, entryDir, entryName))

	ProcessRangeRequest(r, w, totalSize, mimeType, func(offset int64, size int64) (filer.DoStreamContent, error) {
		if offset+size <= int64(len(entry.Content)) || entry.IsInlineFile() {
			return func(writer io.Writer) error {
				err := filer.WriteInlineContent(writer, entry.Content, offset, size)
				if err != nil {
					stats.FilerHandlerCounter.WithLabelValues(stats.ErrorWriteEntry).Inc()
					glog.ErrorfCtx(ctx, "failed to write entry content: %v", err)
				}
				return err
			}, nil
		}
		chunks := entry.GetChunks()
		if entry.IsInRemoteOnly() {
			dir, name := entry.FullPath.DirAndName()
			readDir, readName := fs.filer.RemoteReadPath(entry, dir, name)
			// Every part is shorter than the content, so a whole read is not one.
			multipart := strings.Contains(r.Header.Get("Range"), ",") && size != totalSize
			var mountedLocation *remote_pb.RemoteStorageLocation
			if fs.filer.RemoteStorage != nil {
				_, mountedLocation = fs.filer.RemoteStorage.FindMountDirectory(entry.FullPath)
			}
			cacheWait := remote_storage.CacheWaitTimeout(entry.Remote.RemoteSize, mountedLocation)
			if cacheWait <= 0 {
				streamFn, err := fs.streamFromRemoteOnly(ctx, multipart, readDir, readName, offset, size, statOrigin)
				if errors.Is(err, filer_pb.ErrNotFound) && (readDir != dir || readName != name) {
					// the pending copy finished and its source went away since
					// the entry was read; serve what the entry names now
					if fresh, findErr := fs.filer.FindEntry(ctx, entry.FullPath); findErr == nil {
						freshDir, freshName := fs.filer.RemoteReadPath(fresh, dir, name)
						return fs.streamFromRemoteOnly(ctx, multipart, freshDir, freshName, offset, size, statOriginAt(freshDir, freshName))
					}
				}
				return streamFn, err
			}
			// Bounded wait: a large download outlasts any client timeout, so
			// serve straight from the origin once the wait expires while the
			// detached cache keeps filling for later reads.
			cacheCtx, cancelCache := context.WithTimeout(ctx, cacheWait)
			resp, err := fs.CacheRemoteObjectToLocalCluster(filer.WithPrimaryRead(cacheCtx), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
				Directory: dir,
				Name:      name,
			})
			cancelCache()
			if err != nil {
				stats.FilerHandlerCounter.WithLabelValues(stats.ErrorReadCache).Inc()
				// Client disconnected: surface ctx error so caller stays silent.
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				// Entry vanished mid-cache: forward the sentinel so caller maps to
				// 404, not the 503 retry-loop. The cache RPC returns it as a
				// canonical status, which errors.Is cannot see.
				if errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound {
					return nil, filer_pb.ErrNotFound
				}
				// A multipart Range prepares every part before writing any, which
				// would hold one open origin connection per part and leak them
				// when a later prepare fails; keep those on the 503 retry path.
				if !multipart {
					glog.V(1).InfofCtx(ctx, "stream %s from remote while caching: %v", entry.FullPath, err)
					etag, replaced := entry.Remote.RemoteETag, false
					var remoteErr error
					if IsPermanentCacheError(err) {
						// without a fill nothing has the entry follow a replaced object
						etag, replaced, remoteErr = fs.liveRemoteObject(ctx, r, entry, readDir, readName)
					}
					var streamFn filer.DoStreamContent
					if remoteErr == nil {
						streamFn, remoteErr = fs.streamFromRemote(ctx, readDir, readName, etag, offset, size)
					}
					if remoteErr == nil {
						if replaced {
							w.Header().Del("ETag")
						}
						return streamFn, nil
					}
					glog.WarningfCtx(ctx, "stream %s from remote: %v", entry.FullPath, remoteErr)
				}
				// Origin unreadable: tag with sentinel so caller maps to 503 + Retry-After.
				glog.WarningfCtx(ctx, "CacheRemoteObjectToLocalCluster %s: %v", entry.FullPath, err)
				return nil, fmt.Errorf("cache %s: %w", entry.FullPath, ErrCacheNotReady)
			}
			// The headers already answer with the size and ETag of the entry, and an
			// entry that changed during the fill comes back without chunks.
			if src := entry.ToProtoEntry(); len(resp.Entry.GetChunks()) == 0 || !sameRemoteObject(src, resp.Entry) || filer.FileSize(resp.Entry) != filer.FileSize(src) {
				return nil, fmt.Errorf("%s changed while it was cached: %w", entry.FullPath, ErrCacheNotReady)
			}
			chunks = resp.Entry.GetChunks()
		}

		// Use a detached context for streaming so client disconnects/cancellations don't abort volume server operations,
		// while preserving request-scoped values like tracing IDs.
		// Matches S3 API behavior. Request context (ctx) is used for metadata operations above.
		streamCtx, streamCancel := context.WithCancel(context.WithoutCancel(ctx))

		streamFn, err := filer.PrepareStreamContentWithPrefetch(streamCtx, fs.filer.MasterClient, fs.maybeGetVolumeReadJwtAuthorizationToken, chunks, offset, size, fs.option.DownloadMaxBytesPs, 4)
		if err != nil {
			streamCancel()
			stats.FilerHandlerCounter.WithLabelValues(stats.ErrorReadStream).Inc()
			glog.ErrorfCtx(ctx, "failed to prepare stream content %s: %v", r.URL, err)
			return nil, err
		}
		return func(writer io.Writer) error {
			defer streamCancel()
			err := streamFn(writer)
			if err != nil {
				stats.FilerHandlerCounter.WithLabelValues(stats.ErrorReadStream).Inc()
				logStreamError(ctx, "failed to stream content %s: %v", r.URL, err)
			}
			return err
		}, nil
	})
}

// streamFromRemoteOnly serves a byte range of an entry whose mount opted out of
// caching, leaving the origin as its only source. A multipart Range prepares
// every part before writing any, so those open the origin at write time instead
// of holding one connection per part through the whole preparation.
func (fs *FilerServer) streamFromRemoteOnly(ctx context.Context, multipart bool, dir, name string, offset, size int64, statOrigin func() error) (filer.DoStreamContent, error) {
	fullPath := util.FullPath(dir).Child(name)
	if multipart {
		// Stat first so a missing or unreachable origin still picks the response
		// status, which the multipart body would otherwise have committed.
		if err := statOrigin(); err != nil {
			return nil, fs.remoteReadError(ctx, fullPath, err)
		}
		return func(writer io.Writer) error {
			streamFn, remoteErr := fs.streamFromRemote(ctx, dir, name, "", offset, size)
			if remoteErr != nil {
				stats.FilerHandlerCounter.WithLabelValues(stats.ErrorReadStream).Inc()
				return remoteErr
			}
			return streamFn(writer)
		}, nil
	}
	streamFn, remoteErr := fs.streamFromRemote(ctx, dir, name, "", offset, size)
	if remoteErr != nil {
		return nil, fs.remoteReadError(ctx, fullPath, remoteErr)
	}
	return streamFn, nil
}

// remoteReadError maps a failed origin read of an uncachable entry onto the
// sentinel the caller turns into a response: a vanished object is final, since
// no cache can resurrect it, while anything else may pass.
func (fs *FilerServer) remoteReadError(ctx context.Context, fullPath util.FullPath, err error) error {
	stats.FilerHandlerCounter.WithLabelValues(stats.ErrorReadStream).Inc()
	glog.WarningfCtx(ctx, "read %s from remote: %v", fullPath, err)
	if errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
		return filer_pb.ErrNotFound
	}
	return fmt.Errorf("read %s: %w", fullPath, ErrCacheNotReady)
}

// liveRemoteObject names the object that the origin has at dir/name now, to pin
// a read that no fill vouches for. Only an object of the entry's size fits the
// headers already set, and only the entry's own object a request conditional on
// its version.
func (fs *FilerServer) liveRemoteObject(ctx context.Context, r *http.Request, entry *filer.Entry, dir, name string) (etag string, replaced bool, err error) {
	client, remoteLocation, err := fs.mountedRemoteClient(ctx, dir, name)
	if err != nil {
		return "", false, err
	}
	live, err := client.StatFile(remoteLocation)
	if err != nil {
		return "", false, err
	}
	if live.RemoteSize != entry.Remote.RemoteSize {
		return "", false, fmt.Errorf("the origin has %d bytes, the entry %d", live.RemoteSize, entry.Remote.RemoteSize)
	}
	replaced = !remote_storage.StillCurrent(entry.Remote, live)
	if replaced && (r.Header.Get("If-Match") != "" || r.Header.Get("If-Unmodified-Since") != "" || r.Header.Get("If-Range") != "") {
		return "", false, errors.New("the origin has another object than the request is conditional on")
	}
	return live.RemoteETag, replaced, nil
}

// mountedRemoteClient resolves the origin of dir/name into a client that can
// stream it.
func (fs *FilerServer) mountedRemoteClient(ctx context.Context, dir, name string) (remote_storage.RemoteStorageClient, *remote_pb.RemoteStorageLocation, error) {
	storageConf, remoteLocation, err := fs.resolveMountedRemote(ctx, dir, name)
	if err != nil {
		return nil, nil, err
	}
	client, err := BuildGuardedRemoteStorageClient(ctx, storageConf, fs.option.AllowUntrustedRemoteEndpoints)
	if err != nil {
		return nil, nil, err
	}
	if _, ok := client.(remote_storage.RemoteStorageStreamReader); !ok {
		return nil, nil, fmt.Errorf("remote storage type %s does not support streaming reads", storageConf.Type)
	}
	return client, remoteLocation, nil
}

// streamFromRemote serves a byte range of a remote-only entry straight from the
// mounted origin, so a first read is not blocked by the full local caching. With
// an etag it serves no other object than that one.
func (fs *FilerServer) streamFromRemote(ctx context.Context, dir, name, etag string, offset, size int64) (filer.DoStreamContent, error) {
	client, remoteLocation, err := fs.mountedRemoteClient(ctx, dir, name)
	if err != nil {
		return nil, err
	}
	remoteLocation.IfMatchEtag = etag
	reader, err := client.(remote_storage.RemoteStorageStreamReader).ReadFileAsStream(ctx, remoteLocation, offset, size)
	if err != nil {
		return nil, err
	}
	downloadThrottler := util.NewWriteThrottler(fs.option.DownloadMaxBytesPs)
	return func(writer io.Writer) error {
		defer reader.Close()
		var written int64
		buf := make([]byte, 128*1024)
		for {
			n, readErr := reader.Read(buf)
			if n > 0 {
				if _, writeErr := writer.Write(buf[:n]); writeErr != nil {
					return writeErr
				}
				written += int64(n)
				downloadThrottler.MaybeSlowdown(int64(n))
			}
			if readErr == io.EOF {
				if written != size {
					// the origin returned fewer bytes than the entry's RemoteSize
					return fmt.Errorf("origin stream %s: %w after %d of %d bytes", remoteLocation.Path, io.ErrUnexpectedEOF, written, size)
				}
				return nil
			}
			if readErr != nil {
				return readErr
			}
		}
	}, nil
}

func (fs *FilerServer) maybeGetVolumeReadJwtAuthorizationToken(fileId string) string {
	// Only ever sign with the read key. A volume server enforces read JWTs
	// solely when jwt.signing.read.key is set, so falling back to the write key
	// buys no access on a read -- it only hands out a token that would authorize
	// a write.
	return fs.maybeGetVolumeJwtAuthorizationToken(fileId, false)
}

// maybeGetVolumeJwtAuthorizationToken mints the volume credential for one file
// id at the requested access level, empty when that key is unset -- which is
// also when the volume server asks for nothing.
func (fs *FilerServer) maybeGetVolumeJwtAuthorizationToken(fileId string, isWrite bool) string {
	key, expiresAfterSec := fs.volumeGuard.ReadSigningKey(), fs.volumeGuard.ReadExpiresAfterSec()
	if isWrite {
		key, expiresAfterSec = fs.volumeGuard.SigningKey(), fs.volumeGuard.ExpiresAfterSec()
	}
	if len(key) == 0 {
		return ""
	}
	// Claim the base fid: the volume server strips a _N delta suffix before
	// comparing, so a token claiming the suffixed form never matches.
	return string(security.GenJwtForVolumeServer(key, expiresAfterSec, baseFileId(fileId)))
}
