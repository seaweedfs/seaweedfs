package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	OS_UID = uint32(os.Getuid())
	OS_GID = uint32(os.Getgid())

	// ErrReadOnly is filer_pb.ErrReadOnly so errors.Is matches on either side
	// of the gRPC boundary.
	ErrReadOnly   = filer_pb.ErrReadOnly
	errInvalidTTL = errors.New("invalid ttl")
)

type FilerPostResult struct {
	Name  string `json:"name,omitempty"`
	Size  int64  `json:"size,omitempty"`
	Error string `json:"error,omitempty"`
}

func (fs *FilerServer) assignNewFileInfo(ctx context.Context, so *operation.StorageOption, expectedDataSize uint64) (fileId, urlLocation string, auth security.EncodedJwt, err error) {

	stats.FilerHandlerCounter.WithLabelValues(stats.ChunkAssign).Inc()
	start := time.Now()
	defer func() {
		stats.FilerRequestHistogram.WithLabelValues(stats.ChunkAssign).Observe(time.Since(start).Seconds())
	}()

	ar, altRequest := so.ToAssignRequests(1)
	ar.ExpectedDataSize = expectedDataSize
	if altRequest != nil {
		altRequest.ExpectedDataSize = expectedDataSize
	}

	// Use a context that ignores cancellation from the request context
	assignCtx := context.WithoutCancel(ctx)

	assignResult, ae := fs.filer.Assign(assignCtx, fs.masterGrpcDialOption(), ar, altRequest)
	if ae != nil {
		glog.ErrorfCtx(ctx, "failing to assign a file id: %v", ae)
		err = ae
		return
	}
	fileId = assignResult.Fid
	assignUrl := assignResult.Url
	// Prefer same data center
	if fs.option.DataCenter != "" {
		for _, repl := range assignResult.Replicas {
			if repl.DataCenter == fs.option.DataCenter {
				assignUrl = repl.Url
				break
			}
		}
	}
	urlLocation = "http://" + assignUrl + "/" + assignResult.Fid
	if so.Fsync {
		urlLocation += "?fsync=true"
	}
	auth = assignResult.Auth
	return
}

func (fs *FilerServer) PostHandler(w http.ResponseWriter, r *http.Request, contentLength int64) {
	ctx := r.Context()

	// Match storage rules on the decoded path the entry is written to. The raw
	// request-target is percent-encoded on the wire, so a rule on "/只读/" would
	// never see "/%E5%8F%AA%E8%AF%BB/".
	destination := r.URL.Path
	headerDestination := r.Header.Get(s3_constants.SeaweedStorageDestinationHeader)
	if headerDestination != "" {
		destination = headerDestination
	}

	// The destination header picks storage rules for a logical destination, but
	// the entry is written at r.URL.Path. Enforce the read-only/quota rule on the
	// actual write path too, so the header cannot route a write into a read-only
	// location.
	if headerDestination != "" && fs.filer.FilerConf.MatchStorageRule(r.URL.Path).ReadOnly {
		writeJsonError(w, r, http.StatusInsufficientStorage, ErrReadOnly)
		return
	}

	query := r.URL.Query()
	so, err := fs.detectStorageOption0(ctx, destination,
		query.Get("collection"),
		query.Get("replication"),
		query.Get("ttl"),
		query.Get("disk"),
		query.Get("fsync"),
		query.Get("dataCenter"),
		query.Get("rack"),
		query.Get("dataNode"),
		query.Get("saveInside"),
	)
	if err == nil {
		err = fs.checkDestinationCollection(ctx, r.URL.Path, so)
	}
	if err != nil {
		if errors.Is(err, ErrReadOnly) {
			writeJsonError(w, r, http.StatusInsufficientStorage, err)
		} else if status.Code(err) == codes.PermissionDenied {
			writeJsonError(w, r, http.StatusForbidden, err)
		} else if errors.Is(err, errInvalidTTL) {
			writeJsonError(w, r, http.StatusBadRequest, err)
		} else {
			glog.V(1).InfolnCtx(ctx, "post", r.RequestURI, ":", err.Error())
			w.WriteHeader(http.StatusInternalServerError)
		}
		return
	}

	if so.Fsync {
		ctx = filer.WithSyncWrite(ctx)
	}

	if util.FullPath(r.URL.Path).IsLongerFileName(so.MaxFileNameLength) {
		glog.V(1).InfolnCtx(ctx, "post", r.RequestURI, ": ", "entry name too long")
		w.WriteHeader(http.StatusRequestURITooLong)
		return
	}

	// When DiskType is empty,use filer's -disk
	if so.DiskType == "" {
		so.DiskType = fs.option.DiskType
	}

	if util.IsEqualOrUnder(r.URL.Path, filer.DirectoryEtcRoot) {
		so.SaveInside = true
	}

	if query.Has("mv.from") {
		fs.move(ctx, w, r, so)
	} else if query.Has("cp.from") {
		fs.copy(ctx, w, r, so)
	} else if isExtractZip(r) {
		fs.extractZipArchive(ctx, w, r)
	} else {
		fs.autoChunk(ctx, w, r, contentLength, so)
	}

	util_http.CloseRequest(r)

}

func (fs *FilerServer) move(ctx context.Context, w http.ResponseWriter, r *http.Request, so *operation.StorageOption) {
	src := r.URL.Query().Get("mv.from")
	dst := r.URL.Path

	glog.V(2).InfofCtx(ctx, "FilerServer.move %v to %v", src, dst)

	var err error
	if src, err = clearName(src); err != nil {
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}
	if dst, err = clearName(dst); err != nil {
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}
	src = strings.TrimRight(src, "/")
	if src == "" {
		err = fmt.Errorf("invalid source '/'")
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	srcPath := util.FullPath(src)
	dstPath := util.FullPath(dst)
	if dstPath.IsLongerFileName(so.MaxFileNameLength) {
		err = fmt.Errorf("dst name to long")
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}
	srcEntry, err := fs.filer.FindEntry(ctx, srcPath)
	if err != nil {
		err = fmt.Errorf("failed to get src entry '%s', err: %s", src, err)
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	oldDir, oldName := srcPath.DirAndName()
	newDir, newName := dstPath.DirAndName()
	newName = util.Nvl(newName, oldName)

	dstEntry, err := fs.filer.FindEntry(ctx, util.FullPath(strings.TrimRight(dst, "/")))
	if err != nil && err != filer_pb.ErrNotFound {
		err = fmt.Errorf("failed to get dst entry '%s', err: %s", dst, err)
		writeJsonError(w, r, http.StatusInternalServerError, err)
		return
	}
	if err == nil && !dstEntry.IsDirectory() && srcEntry.IsDirectory() {
		err = fmt.Errorf("move: cannot overwrite non-directory '%s' with directory '%s'", dst, src)
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	newPath := util.FullPath(newDir).Child(newName)
	failedStatus := http.StatusBadRequest
	_, err = fs.atomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: oldDir,
		OldName:      oldName,
		NewDirectory: newDir,
		NewName:      newName,
	}, false, func(ctx context.Context, oldEntry *filer.Entry) error {
		wormEnforced, err := fs.wormEnforcedForEntry(ctx, src)
		if err == nil && !wormEnforced && oldEntry.IsDirectory() {
			wormEnforced, err = fs.wormEnforcedUnder(ctx, srcPath)
		}
		if err == nil && !wormEnforced {
			wormEnforced, err = fs.wormEnforcedForEntry(ctx, string(newPath))
		}
		if err != nil {
			failedStatus = http.StatusInternalServerError
			return err
		} else if wormEnforced {
			failedStatus = http.StatusForbidden
			return errors.New(constants.ErrMsgOperationNotPermitted)
		}
		return nil
	})
	if err != nil {
		if filer_pb.IsLockUnsettled(err) {
			failedStatus = http.StatusServiceUnavailable
		}
		if status.Code(err) == codes.PermissionDenied {
			failedStatus = http.StatusForbidden
		}
		err = fmt.Errorf("failed to move entry from '%s' to '%s', err: %s", src, dst, err)
		writeJsonError(w, r, failedStatus, err)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// curl -X DELETE http://localhost:8888/path/to
// curl -X DELETE http://localhost:8888/path/to?recursive=true
// curl -X DELETE http://localhost:8888/path/to?recursive=true&ignoreRecursiveError=true
// curl -X DELETE http://localhost:8888/path/to?recursive=true&skipChunkDeletion=true
func (fs *FilerServer) DeleteHandler(w http.ResponseWriter, r *http.Request) {
	isRecursive := r.FormValue("recursive") == "true"
	if !isRecursive && fs.option.recursiveDelete {
		if r.FormValue("recursive") != "false" {
			isRecursive = true
		}
	}
	ignoreRecursiveError := r.FormValue("ignoreRecursiveError") == "true"
	skipChunkDeletion := r.FormValue("skipChunkDeletion") == "true"

	objectPath := r.URL.Path
	if len(r.URL.Path) > 1 && strings.HasSuffix(objectPath, "/") {
		objectPath = objectPath[0 : len(objectPath)-1]
	}

	// The delete and the commit record it emits must serialize with peer
	// replay of this path and with a rename of a directory above it, same as
	// the gRPC DeleteEntry handler.
	fullPath := util.FullPath(objectPath)
	unlock, _, err := fs.lockEntryWrite("DeleteHandler", fullPath)
	if err != nil {
		writeJsonError(w, r, http.StatusServiceUnavailable, err)
		return
	}
	defer unlock()

	wormEnforced, err := fs.wormEnforcedForEntry(context.TODO(), objectPath)
	if err == nil && !wormEnforced && isRecursive {
		wormEnforced, err = fs.wormEnforcedUnder(r.Context(), fullPath)
	}
	if err != nil {
		writeJsonError(w, r, http.StatusInternalServerError, err)
		return
	} else if wormEnforced {
		writeJsonError(w, r, http.StatusForbidden, errors.New(constants.ErrMsgOperationNotPermitted))
		return
	}

	deleteCtx := context.Background()
	if !fullPath.IsClean() {
		// Its event would name an entry with the clean path to everyone else.
		deleteCtx = filer.WithSuppressedMetadataEvents(deleteCtx)
	}
	err = fs.filer.DeleteEntryMetaAndData(deleteCtx, fullPath, isRecursive, ignoreRecursiveError, !skipChunkDeletion, false, nil, time.Time{})
	if err != nil && err != filer_pb.ErrNotFound {
		glog.V(1).Infoln("deleting", objectPath, ":", err.Error())
		writeJsonError(w, r, http.StatusInternalServerError, err)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// bucketDefaultCollection returns the collection a write under the buckets
// folder falls back to when neither the request nor a filer.conf rule names
// one. S3 bucket collections are namespaced by filer group; S3 copy passes the
// prefixed collection explicitly, so direct filer writes keep rule priority.
func (fs *FilerServer) bucketDefaultCollection(requestURI string) string {
	if !strings.HasPrefix(requestURI, fs.filer.DirBucketsPath+"/") {
		return ""
	}
	bucket := fs.filer.DetectBucket(util.FullPath(requestURI))
	if bucket == "" || fs.option.FilerGroup == "" {
		return bucket
	}
	return fmt.Sprintf("%s_%s", fs.option.FilerGroup, bucket)
}

func filerTTLSeconds(value string) (int32, error) {
	seconds, err := needle.ReadTTLSeconds(value)
	if err != nil {
		return 0, fmt.Errorf("%w %q: %v", errInvalidTTL, value, err)
	}
	return seconds, nil
}

// pathCollection returns the collection of a write to path that names none.
func (fs *FilerServer) pathCollection(rule *filer_pb.FilerConf_PathConf, path string) string {
	// required by buckets folder; direct writes keep path-rule precedence.
	// S3 copy assigns the grouped bucket collection explicitly.
	return util.Nvl(rule.Collection, fs.bucketDefaultCollection(path), fs.option.Collection)
}

// checkDestinationCollection refuses a write to path whose storage option is that
// of another destination, if the caller is limited to paths and it would go to
// another collection for that.
func (fs *FilerServer) checkDestinationCollection(ctx context.Context, path string, so *operation.StorageOption) error {
	if !isPathScoped(ctx) {
		return nil
	}
	if own := fs.pathCollection(fs.filer.FilerConf.MatchStorageRule(path), path); so.Collection != own {
		return status.Errorf(codes.PermissionDenied, "filer: collection %q is not %q of %s", so.Collection, own, path)
	}
	return nil
}

func (fs *FilerServer) detectStorageOption(ctx context.Context, requestURI, qCollection, qReplication string, ttlSeconds int32, diskType, dataCenter, rack, dataNode string) (*operation.StorageOption, error) {

	rules := fs.filer.FilerConf.Snapshot()
	rule := rules.MatchStorageRule(requestURI)

	quotaRule, _ := ctx.Value(pastQuotaKey{}).(string)
	if rule.ReadOnly && (quotaRule == "" || !rules.ReadOnlyOnlyAt(requestURI, quotaRule)) {
		// Name the read-only prefix so the caller knows which path is locked and why.
		// MatchStorageRule leaves LocationPrefix empty when several rules merge; fall back to the request path.
		prefix := rule.LocationPrefix
		if prefix == "" {
			prefix = requestURI
		}
		return nil, fmt.Errorf("%w: %s (e.g. bucket over quota)", ErrReadOnly, prefix)
	}

	// Use local variable instead of mutating shared rule
	maxFileNameLength := rule.MaxFileNameLength
	if maxFileNameLength == 0 {
		maxFileNameLength = fs.filer.MaxFilenameLength
	}

	if ttlSeconds == 0 {
		var err error
		ttlSeconds, err = filerTTLSeconds(rule.GetTtl())
		if err != nil {
			return nil, fmt.Errorf("ttl setting for %s: %w", rule.LocationPrefix, err)
		}
	}

	pathCollection := fs.pathCollection(rule, requestURI)
	if qCollection != "" && isPathScoped(ctx) {
		// It writes into the collection of its path, never another's.
		if qCollection != pathCollection {
			return nil, status.Errorf(codes.PermissionDenied, "filer: collection %q is not %q of %s", qCollection, pathCollection, requestURI)
		}
		qCollection = ""
	}
	collection := util.Nvl(qCollection, pathCollection)
	if err := fs.filer.NoteNamedCollection(ctx, util.FullPath(requestURI), qCollection); err != nil {
		return nil, err
	}

	// A placement overlay steers a bound collection's new volumes onto a tier.
	// It sits between the explicit request and the filer.conf rule: it overrides
	// the rule but yields to a value the caller asked for outright. Only a
	// steered collection contributes values; an unsteered one clears them so it
	// falls straight through to the rule.
	overlayDisk, overlayReplication, overlayDataCenter, overlaySteered := fs.filer.ResolvePlacement(collection)
	if !overlaySteered {
		overlayDisk, overlayReplication, overlayDataCenter = "", "", ""
	} else {
		glog.V(4).InfofCtx(ctx, "placement overlay steers collection %s: disk=%q replication=%q dataCenter=%q",
			collection, overlayDisk, overlayReplication, overlayDataCenter)
	}

	return &operation.StorageOption{
		Replication:       util.Nvl(qReplication, overlayReplication, rule.Replication, fs.option.DefaultReplication),
		Collection:        collection,
		DataCenter:        util.Nvl(dataCenter, overlayDataCenter, rule.DataCenter, fs.option.DataCenter),
		Rack:              util.Nvl(rack, rule.Rack, fs.option.Rack),
		DataNode:          util.Nvl(dataNode, rule.DataNode, fs.option.DataNode),
		TtlSeconds:        ttlSeconds,
		DiskType:          util.Nvl(diskType, overlayDisk, rule.DiskType),
		Fsync:             rule.GetFsync(),
		VolumeGrowthCount: rule.VolumeGrowthCount,
		MaxFileNameLength: maxFileNameLength,
		// A location that survives from a request parameter, a placement
		// overlay, or the path rule is a contract; only a bare filer default
		// is a preference that may still be widened.
		EnforceLocation: dataCenter != "" || overlayDataCenter != "" || rule.DataCenter != "" ||
			rack != "" || rule.Rack != "" || dataNode != "" || rule.DataNode != "",
	}, nil
}

func (fs *FilerServer) detectStorageOption0(ctx context.Context, requestURI, qCollection, qReplication string, qTtl string, diskType string, fsync string, dataCenter, rack, dataNode, saveInside string) (*operation.StorageOption, error) {

	ttlSeconds, err := filerTTLSeconds(qTtl)
	if err != nil {
		return nil, err
	}

	so, err := fs.detectStorageOption(ctx, requestURI, qCollection, qReplication, ttlSeconds, diskType, dataCenter, rack, dataNode)
	if so != nil {
		if fsync == "false" {
			so.Fsync = false
		} else if fsync == "true" {
			so.Fsync = true
		}
		if saveInside == "true" {
			so.SaveInside = true
		} else {
			so.SaveInside = false
		}
	}

	return so, err
}
