package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// fencedFindEntry reads an entry with the log position the read is complete
// through: every event at or below it is in the entry. A filer stamps a write
// before it commits, so the read can miss one that is stamped already: one of a
// peer on the same store, or one made here to another name of a hard-linked file
// or to a directory above, which the path lock does not keep out. The position
// is what had been committed before the read, or the commit the entry shows: a
// client applies the event of such a write instead of dropping it as read.
// Any read whose result a client versions must go through here.
func (fs *FilerServer) fencedFindEntry(ctx context.Context, path util.FullPath) (entry *filer.Entry, logTsNs int64, err error) {
	logTsNs = fs.committedThroughTsNs()
	pathLock := fs.entryLockTable.AcquireLock("fencedFindEntry", path, util.SharedLock)
	unlock := func() { fs.entryLockTable.ReleaseLock(path, pathLock) }
	entry, err = fs.filer.FindEntry(filer.WithoutLookupWrites(ctx), path)
	if errors.Is(err, filer.ErrLookupNeedsWrite) {
		// This lookup writes: it takes the path to itself, and its ancestors,
		// as any write of an entry does.
		unlock()
		if unlock, _, err = fs.lockEntryWrite("fencedFindEntry", path); err != nil {
			return nil, logTsNs, err
		}
		entry, err = fs.filer.FindEntry(ctx, path)
	}
	unlock()
	if entry != nil {
		logTsNs = max(logTsNs, entry.CommitTsNs)
	}
	return
}

// committedThroughTsNs is a log position the store has every write up to: of
// this filer all but those in flight, whatever the wall clock says, and of the
// others on the store what they have delivered.
func (fs *FilerServer) committedThroughTsNs() int64 {
	tsNs := fs.filer.LocalDeliveredThroughTsNs(fs.filer.LogFenceTsNs())
	if ma := fs.filer.MetaAggregator; ma != nil {
		tsNs = ma.ClaimThrough(min(tsNs, resolveAggReadHoldTsNs(ma.RemoteLowWatermarkTsNs(), fs.filer.Now().UnixNano(), metadataGapSettledHorizon)))
	}
	return tsNs
}

func (fs *FilerServer) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {

	glog.V(4).InfofCtx(ctx, "LookupDirectoryEntry %s", filepath.Join(req.Directory, req.Name))

	findCtx, answeredBy := filer.WithAnsweredBy(filer.WithReplicaRead(ctx))
	if req.SkipRemoteFetch {
		findCtx = filer.WithoutRemoteFetch(findCtx)
	}
	entry, logTsNs, err := fs.fencedFindEntry(findCtx, util.JoinPath(req.Directory, req.Name))
	if fs.filer.ReadsReplicas(findCtx, util.JoinPath(req.Directory, req.Name)) && !answeredBy.OnlyPrimary() {
		// a replica may lag behind the events logged before the read
		logTsNs = 0
	}

	if err == filer_pb.ErrNotFound {
		fs.filer.RemoveExpiredLeftover(ctx, util.JoinPath(req.Directory, req.Name))
		return &filer_pb.LookupDirectoryEntryResponse{LogTsNs: logTsNs, LogSignature: fs.filer.Signature}, err
	}
	if err != nil {
		glog.V(3).InfofCtx(ctx, "LookupDirectoryEntry %s: %+v, ", filepath.Join(req.Directory, req.Name), err)
		return nil, err
	}

	return &filer_pb.LookupDirectoryEntryResponse{
		Entry:        entry.ToProtoEntry(),
		LogTsNs:      logTsNs,
		LogSignature: fs.filer.Signature,
	}, nil
}

// listSnapshotTsNs is the position a listing claims to be complete through.
// The local claim only accounts for this filer's in-flight writes; a peer on
// the same store may have stamped a write below it that is not committed yet.
// Capping at the aggregated subscription's hold keeps such a write above the
// snapshot, so the client applies its event instead of dropping it as listed.
func (fs *FilerServer) listSnapshotTsNs(nowNs int64) int64 {
	snapshotTsNs := fs.filer.LocalDeliveredThroughTsNs(nowNs)
	if ma := fs.filer.MetaAggregator; ma != nil {
		snapshotTsNs = ma.ClaimThrough(min(snapshotTsNs, resolveAggReadHoldTsNs(ma.PeerLowWatermarkTsNs(), nowNs, metadataGapSettledHorizon)))
	}
	return snapshotTsNs
}

func (fs *FilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) (err error) {

	glog.V(4).Infof("ListEntries %v", req)

	limit := int(req.Limit)
	if limit == 0 {
		limit = fs.option.DirListingLimit
	}

	paginationLimit := filer.PaginationSize
	if limit < paginationLimit {
		paginationLimit = limit
	}

	lastFileName := req.StartFromFileName
	includeLastFile := req.InclusiveStartFrom
	snapshotTsNs := req.SnapshotTsNs
	listCtx := filer.WithReplicaRead(stream.Context())
	// An expired entry is read again, chunks included, before it is deleted.
	if req.OmitChunks {
		listCtx = filer_pb.WithChunksOmitted(listCtx)
	} else if req.ChunksAsEtag {
		listCtx = filer_pb.WithChunksAsEtag(listCtx)
	}
	if snapshotTsNs != 0 {
		// a later page of a listing a filer gave a position: it must hold here too
		listCtx = filer.WithPrimaryRead(listCtx)
	} else if !fs.filer.ReadsReplicas(listCtx, util.FullPath(req.Directory)+"/") {
		// a listing off a replica, which may lag, gets no position
		snapshotTsNs = fs.listSnapshotTsNs(fs.filer.Now().UnixNano())
	}
	sentSnapshot := false
	var listErr error
	for limit > 0 {
		// entries this page handed over, the hidden ones included
		var seen int
		lastFileName, listErr = fs.filer.StreamListDirectoryEntries(listCtx, util.FullPath(req.Directory), lastFileName, includeLastFile, int64(paginationLimit), req.Prefix, "", "", func(entry *filer.Entry) (bool, error) {
			seen++
			if scopeHideListEntry(stream.Context(), req.Directory, entry.Name()) {
				return true, nil
			}
			pbEntry := entry.ToProtoEntry()
			if req.OmitChunks {
				// Stamp the size before dropping the only other thing carrying
				// it. Most stores fold the chunk extents into FileSize when they
				// decode, but one that keeps entries as JSON rather than as an
				// encoded Entry never re-derives it, and the caller would be
				// left with a zero.
				if pbEntry.Attributes != nil {
					pbEntry.Attributes.FileSize = filer.FileSize(pbEntry)
				}
				pbEntry.Chunks = nil
			} else if req.ChunksAsEtag {
				filer.ChunksToETag(pbEntry)
			}
			resp := &filer_pb.ListEntriesResponse{
				Entry: pbEntry,
			}
			if !sentSnapshot {
				resp.SnapshotTsNs = snapshotTsNs
				sentSnapshot = true
			}
			if err = stream.Send(resp); err != nil {
				return false, err
			}

			limit--
			if limit == 0 {
				return false, nil
			}
			return true, nil
		})

		if listErr != nil {
			return listErr
		}
		if err != nil {
			return err
		}
		// a store hands over a full page while the directory has names left
		if seen < paginationLimit {
			break
		}

		includeLastFile = false

	}

	// No snapshot-only response for empty directories: many consumers (Java
	// FilerClient, S3 listing) treat any response as an entry. The trailer
	// carries it instead; older clients ignore trailers.
	if snapshotTsNs != 0 {
		stream.SetTrailer(metadata.Pairs(filer_pb.ListSnapshotTsNsTrailerKey, strconv.FormatInt(snapshotTsNs, 10)))
	}

	return nil
}

func (fs *FilerServer) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {

	resp := &filer_pb.LookupVolumeResponse{
		LocationsMap: make(map[string]*filer_pb.Locations),
	}

	// Use master client's lookup with fallback - it handles cache and master query
	vidLocations, err := fs.filer.MasterClient.LookupVolumeIdsWithFallback(ctx, req.VolumeIds)

	// Convert wdclient.Location to filer_pb.Location
	// Return partial results even if there was an error
	for vidString, locations := range vidLocations {
		resp.LocationsMap[vidString] = &filer_pb.Locations{
			Locations: wdclientLocationsToPb(locations),
		}
	}

	return resp, err
}

// wdclientLocationsToPb converts the wdclient's internal Location entries
// (carrying DataInRemote and grpc-port metadata) to the protobuf form served
// by the filer gRPC API, preserving the fields the lookup client uses to
// prefer a local replica over a remote-tiered one.
func wdclientLocationsToPb(locations []wdclient.Location) []*filer_pb.Location {
	locs := make([]*filer_pb.Location, 0, len(locations))
	for _, loc := range locations {
		locs = append(locs, &filer_pb.Location{
			Url:          loc.Url,
			PublicUrl:    loc.PublicUrl,
			GrpcPort:     uint32(loc.GrpcPort),
			DataCenter:   loc.DataCenter,
			DataInRemote: loc.DataInRemote,
		})
	}
	return locs
}

func (fs *FilerServer) lookupFileId(ctx context.Context, fileId string) (targetUrls []string, err error) {
	fid, err := needle.ParseFileIdFromString(fileId)
	if err != nil {
		return nil, err
	}
	locations, found := fs.filer.MasterClient.GetLocations(uint32(fid.VolumeId))
	if !found || len(locations) == 0 {
		return nil, fmt.Errorf("not found volume %d in %s", fid.VolumeId, fileId)
	}
	for _, loc := range locations {
		targetUrls = append(targetUrls, fmt.Sprintf("http://%s/%s", loc.Url, fileId))
	}
	return
}

// cleanFolder returns the folder that a lookup, an update or a delete takes dir for, to create
// an entry there. One with a "." or ".." is left as it is, and the create refuses it.
func cleanFolder(dir string) string {
	if !strings.HasPrefix(dir, "/") || util.FullPath(dir).HasDotSegment() {
		return dir
	}
	return util.Join(dir)
}

func (fs *FilerServer) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (resp *filer_pb.CreateEntryResponse, err error) {
	if req.Entry == nil {
		return nil, status.Error(codes.InvalidArgument, "an entry is required")
	}
	req.Directory = cleanFolder(req.Directory)

	glog.V(4).InfofCtx(ctx, "CreateEntry %v/%v", req.Directory, req.Entry.Name)
	if len(req.Entry.HardLinkId) > 0 {
		glog.V(4).InfofCtx(ctx, "CreateEntry %s/%s with HardLinkId %x counter=%d", req.Directory, req.Entry.Name, req.Entry.HardLinkId, req.Entry.HardLinkCounter)
	}

	if req.LockName != "" || req.LockToken != "" {
		return fs.createEntryUnderLock(ctx, req)
	}

	// An exclusive or conditional create is a read-then-write that the per-path
	// lock below only makes atomic on this filer, while the store's insert is an
	// upsert. Route it to the entry's ring owner so one filer's lock arbitrates
	// every creator cluster-wide; is_moved bounds this to one hop. Plain creates
	// are upserts either way and stay local, unless linkablesAtOwner has them go.
	routed := req.OExcl || conditionIsSet(req.Condition)
	fullpath := util.NewFullPath(req.Directory, req.Entry.Name)
	if !routed && !req.IsMoved {
		resp, err = fs.applyCreateEntry(fs.linkablesAtOwner(ctx, fullpath, filer_pb.SeaweedFiler_CreateEntry_FullMethodName), req, false)
		if !errors.Is(err, filer.ErrReplacesLinkable) {
			return resp, err
		}
	}
	if req.IsMoved {
		if err := fs.awaitForwarderEvents(ctx, entryRouteKey(fullpath), func() bool {
			if fs.lacksEntry(ctx, util.FullPath(req.Directory)) {
				return true
			}
			if !routed {
				return false
			}
			current, err := fs.storedEntry(ctx, fullpath)
			return req.OExcl && err == nil || conditionIsSet(req.Condition) && !writeConditionSatisfied(req.Condition, current)
		}); err != nil {
			return &filer_pb.CreateEntryResponse{}, err
		}
	} else {
		sendCtx, answered := ctx, func(error) {}
		if !routed {
			sendCtx, answered = context.WithoutCancel(ctx), fs.noteSentWrite(fullpath)
		}
		ownerResp, handled, err := fs.forwardCreateEntry(sendCtx, req, fullpath)
		answered(err)
		if handled {
			return ownerResp, err
		}
	}
	return fs.applyCreateEntry(ctx, req, routed)
}

// forwardCreateEntry sends the create to its write owner. handled=false means
// this filer is the owner and applies it.
func (fs *FilerServer) forwardCreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest, fullpath util.FullPath) (*filer_pb.CreateEntryResponse, bool, error) {
	ownerResp := &filer_pb.CreateEntryResponse{}
	key := entryRouteKey(fullpath)
	// A scoped caller's token goes along (withCallerAuthContext), and the
	// owner runs every scope check again before it applies the create.
	handled, err := fs.forwardToWriteOwner(ctx, key, func(owner pb.ServerAddress) error {
		glog.V(2).InfofCtx(ctx, "CreateEntry %s: forwarding to owner %s", fullpath, owner)
		fs.moveCreate(req, owner)
		return fs.callWriteOwner(ctx, false, key, owner, func(client filer_pb.SeaweedFilerClient) error {
			forwarded, e := client.CreateEntry(fs.withCallerAuthContext(ctx), req)
			if e != nil {
				return e
			}
			fs.awaitOwnerEvents(ctx, owner, forwardedWriteTsNs(forwarded.GetMetadataEvent(), forwarded.GetLogTsNs()))
			ownerResp = forwarded
			return nil
		})
	})
	return ownerResp, handled, err
}

func (fs *FilerServer) applyCreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest, routed bool) (resp *filer_pb.CreateEntryResponse, err error) {
	resp = &filer_pb.CreateEntryResponse{}
	ctx = fs.withCallersBucket(ctx)
	newEntry := filer.FromPbEntry(req.Directory, req.Entry)
	so, err := fs.applyStorageDefaultsToEntry(ctx, newEntry)
	if err != nil {
		if errors.Is(err, ErrReadOnly) {
			// A verdict, reported like AssignVolume does. As a status-less error
			// it reached clients as codes.Unknown, which they retry like a filer
			// outage: a mount held every close() of a new file for 7 s.
			return &filer_pb.CreateEntryResponse{Error: err.Error(), ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
		}
		return nil, err
	}
	if req.RequireNoTtl && newEntry.TtlSec != 0 {
		return &filer_pb.CreateEntryResponse{
			Error:     fmt.Sprintf("%v: %s resolves to ttl %ds", filer_pb.ErrTtlNotAllowed, newEntry.FullPath, newEntry.TtlSec),
			ErrorCode: filer_pb.FilerError_TTL_NOT_ALLOWED,
		}, nil
	}

	// Serialize concurrent mutations to the same path on this filer so the
	// read (existence/condition) and the write are atomic. Callers route a
	// key's writes to this owner filer, making this local lock sufficient.
	fullpath := newEntry.FullPath
	unlock, waited, err := fs.lockEntryWrite("CreateEntry", fullpath)
	if err != nil {
		return &filer_pb.CreateEntryResponse{}, err
	}
	defer unlock()
	ctx, unlockLink, err := fs.lockWrittenLink(ctx, "CreateEntry", req.Entry.HardLinkId, fullpath)
	if err != nil {
		return &filer_pb.CreateEntryResponse{}, err
	}
	defer unlockLink()
	// A create that waited for a write of an ancestor may find its directory
	// renamed or deleted. It makes its parents although asked to skip them, or
	// no listing would show the entry.
	if waited || !req.SkipCheckParentDirectory {
		if err := checkScopeAncestors(ctx, "CreateEntry", string(fullpath)); err != nil {
			return &filer_pb.CreateEntryResponse{}, err
		}
		req.SkipCheckParentDirectory = false
	}
	if waited {
		if err := fs.checkBucketStillThere(ctx, fullpath); err != nil && !errors.Is(err, filer_pb.ErrBucketDeleted) {
			return &filer_pb.CreateEntryResponse{}, err
		} else if err != nil {
			return &filer_pb.CreateEntryResponse{Error: err.Error(), ErrorCode: filer_pb.FilerError_BUCKET_DELETED}, nil
		}
	}

	// Fence stamped under the lock: a no-op create returns no event, but the
	// acknowledged state still reflects everything at or below this.
	resp.LogTsNs = fs.filer.LogFenceTsNs()
	resp.LogSignature = fs.filer.Signature

	// The path lock is per filer, so two filers that both own the path while
	// their rings disagree can both pass the check; a store that refuses
	// conflicting commits decides between them in one transaction.
	transactional := routed && fs.filer.RefusesConflictingCommits(ctx, fullpath)

	// Evaluate the optional precondition against the current entry while the
	// path lock is held, so the check and the write are atomic on this filer.
	// What it finds is then handed to CreateEntry below so it does not look
	// the same path up again under the lock. A transactional create looks for
	// itself, and that can be enough.
	var existing *filer.Entry
	nothingThere := false
	if req.Fsync {
		ctx = filer.WithSyncWrite(ctx) // before the transaction begins, which commits as its context says
	}
	// The transaction that looks here goes on to store the entry, unless volumes are read
	// or written in between: that can take longer than a FoundationDB transaction may.
	var begun context.Context
	rollback := func() {
		if begun != nil {
			fs.filer.RollbackTransaction(begun)
			begun = nil
		}
	}
	defer func() { rollback() }()
	if transactional && !fs.transactionSeesToIt(ctx, req, fullpath) || !transactional && (conditionIsSet(req.Condition) || scopeKeepOnly(ctx)) {
		findCtx := ctx
		if transactional && fs.storesAtOnce(ctx, req.Entry, fullpath) {
			if begun, err = fs.filer.BeginTransaction(ctx); err != nil {
				return &filer_pb.CreateEntryResponse{}, err
			}
			findCtx = begun
		}
		current, nothing, findErr := fs.filer.FindEntryForCreate(findCtx, fullpath)
		if begun != nil && (errors.Is(findErr, filer.ErrTransactionConflict) || !replacedAtOnce(current)) {
			rollback()
			if findErr != nil {
				current, nothing, findErr = fs.filer.FindEntryForCreate(ctx, fullpath)
			}
		}
		if findErr != nil && findErr != filer_pb.ErrNotFound {
			return &filer_pb.CreateEntryResponse{}, fmt.Errorf("CreateEntry condition check %s: %w", fullpath, findErr)
		}
		if findErr == filer_pb.ErrNotFound {
			current, nothingThere = nil, nothing
		}
		// Another filer may be writing the hard-linked file: the condition is
		// checked on what it leaves, not on what this create would wait behind.
		var release func()
		if ctx, current, release, err = fs.filer.HoldLinkOfName(ctx, fullpath, current); err != nil {
			return &filer_pb.CreateEntryResponse{}, status.Errorf(codes.Unavailable, "CreateEntry %s: %v", fullpath, err)
		}
		defer release()
		var currentExtended map[string][]byte
		if current != nil {
			currentExtended = current.Extended
		}
		if refusal := scopeEntryEqualRefusal(ctx, req.Condition, currentExtended); refusal != nil {
			return &filer_pb.CreateEntryResponse{
				Error:     status.Convert(refusal).Message(),
				ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED,
			}, nil
		}
		if conditionIsSet(req.Condition) && !writeConditionSatisfied(req.Condition, current) {
			glog.V(3).InfofCtx(ctx, "CreateEntry %s: precondition failed", fullpath)
			return &filer_pb.CreateEntryResponse{
				Error:     "precondition failed",
				ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED,
			}, nil
		}
		existing = current
	}
	// Another filer may rename the file this create replaces before the write
	// lands: read and write in one transaction, so the chunks retired are
	// those of the entry actually replaced.
	if !routed && fs.filer.RefusesConflictingCommits(ctx, fullpath) {
		current := existing
		if !scopeKeepOnly(ctx) && !nothingThere {
			var findErr error
			if current, nothingThere, findErr = fs.filer.FindEntryForCreate(filer.WithoutRemoteFetch(ctx), fullpath); findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
				return &filer_pb.CreateEntryResponse{}, fmt.Errorf("CreateEntry %s: %w", fullpath, findErr)
			}
		}
		if current != nil && !current.IsDirectory() && len(current.GetChunks()) > 0 {
			transactional, existing = true, current
		}
	}
	if err := fs.checkScopeWorm(ctx, string(fullpath)); err != nil {
		return &filer_pb.CreateEntryResponse{}, err
	}
	if err := fs.checkStoreWriteOnce(ctx, newEntry, req.IsFromOtherCluster); errors.Is(err, errStoredWriteOnce) {
		return &filer_pb.CreateEntryResponse{Error: err.Error(), ErrorCode: filerErrorCode(err)}, nil
	} else if err != nil {
		return &filer_pb.CreateEntryResponse{}, err
	}
	if err := checkScopeHardLinkWrite(ctx, existing, req.Entry); err != nil {
		return &filer_pb.CreateEntryResponse{}, err
	}
	if err := checkScopeRetainedData(ctx, string(fullpath), existing, req.Entry, req.GetChunkAuth(), false, fs.newScopeManifestReader()); err != nil {
		return &filer_pb.CreateEntryResponse{}, err
	}
	if existing == nil || !req.OExcl { // else it answers that the entry exists
		if err := fs.keepGatewayAttributes(ctx, existing, newEntry); err != nil {
			return &filer_pb.CreateEntryResponse{}, err
		}
	}
	// Lookups inside the transaction read the store only, so remote parents
	// are fetched first and get promoted rather than hidden by a directory.
	if transactional && !req.SkipCheckParentDirectory {
		fs.filer.FetchMissingRemoteParents(ctx, fullpath)
	}

	// The chunks are prepared under the path lock, which keeps the entry this
	// create replaces from changing first: the new list may keep that entry's
	// manifests, and filer.CreateEntry deletes the chunks the list drops. A
	// transactional create keeps only manifests of the entry its lookup
	// returned, since another filer's entry may be deleted before the commit.
	// Refused before the fold: filer.CreateEntry would refuse the name after
	// it, leaving the manifest the fold wrote unreferenced.
	if newEntry.FullPath.IsLongerFileName(so.MaxFileNameLength) {
		return &filer_pb.CreateEntryResponse{Error: filer_pb.ErrEntryNameTooLong.Error(), ErrorCode: filerErrorCode(filer_pb.ErrEntryNameTooLong)}, nil
	}
	replaced := existing
	if replaced == nil && !transactional && len(req.Entry.GetChunks()) >= filer.SmallChunkManifestBatch {
		if current, findErr := fs.filer.FindEntryWithoutRemoteFetch(ctx, fullpath); findErr == nil {
			replaced = current
		}
	}
	chunks, garbage, err2 := req.Entry.GetChunks(), []*filer_pb.FileChunk(nil), error(nil)
	if req.OExcl && len(req.Entry.HardLinkId) > 0 {
		if ok, linkErr := fs.filer.CanAddLink(ctx, fullpath, req.Entry.HardLinkId, req.Entry.HardLinkCounter == 1); linkErr != nil {
			return &filer_pb.CreateEntryResponse{}, fmt.Errorf("CreateEntry %s: %w", fullpath, linkErr)
		} else if !ok {
			return &filer_pb.CreateEntryResponse{}, status.Errorf(codes.PermissionDenied, "%s: the linked file is not in this bucket", fullpath)
		}
	}
	if req.OExcl && len(req.Entry.HardLinkId) > 0 && !req.RequireNoTtl && req.ExpectedCollection == "" {
		// Another name for a hard-linked file. Its record keeps the chunks it
		// has, so of those sent none is folded and none is garbage. A caller
		// that demands something of the entry it sends has that one stored.
		ctx = filer.WithAddedLink(ctx, req.LinkMustExist)
		if req.LinkMustExist && req.LinkCountSignature == fs.filer.Signature {
			ctx = filer.WithLinkCountRead(ctx, req.Entry.HardLinkCounter) // LinkEntry on this store
		}
	} else {
		chunks, garbage, err2 = fs.cleanupChunks(ctx, string(fullpath), nil, replaced, req.Entry, req.ExpectedCollection)
	}
	if errors.Is(err2, ErrReadOnly) {
		return &filer_pb.CreateEntryResponse{Error: err2.Error(), ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
	}
	if errors.Is(err2, filer_pb.ErrPreconditionFailed) {
		return &filer_pb.CreateEntryResponse{Error: err2.Error(), ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	if err2 != nil {
		return &filer_pb.CreateEntryResponse{}, fmt.Errorf("CreateEntry cleanupChunks %s %s: %v", req.Directory, req.Entry.Name, err2)
	}
	newEntry.Chunks = chunks
	// Another filer may have deleted or renamed the directory without this one's
	// locks, and a mount that asks to skip the parents hears of it later still.
	// Looked up beside the write, the directory does not hold up the create. But a
	// filer on the same store can take it away until the entry is stored, and not
	// see the entry (keepFolderWrittenTo). Then only a look after the write tells.
	var directoryMissing func() bool
	if existing == nil && req.SkipCheckParentDirectory {
		if fs.ringPeerSharesStore() {
			directoryMissing = func() bool { return fs.lookUpDirectoryOf(ctx, fullpath)() }
		} else {
			directoryMissing = fs.lookUpDirectoryOf(ctx, fullpath)
		}
	}
	ctx, eventSink := filer.WithMetadataEventSink(ctx)
	var takenAway []*filer.Entry
	ctx = withConditionKept(filer.WithTakenAwayNoted(ctx, &takenAway), req.Condition)
	var createErr error
	if transactional {
		goOn := begun
		begun = nil // createEntryInTransaction ends it
		_, createErr = fs.createEntryInTransaction(ctx, goOn, req, newEntry, existing, so.MaxFileNameLength)
	} else {
		if nothingThere && len(req.Entry.GetChunks()) < filer.SmallChunkManifestBatch { // else they took a while to fold
			ctx = filer.WithNothingAt(ctx, fullpath)
		}
		createErr = fs.filer.CreateEntry(ctx, newEntry, existing, req.OExcl, req.IsFromOtherCluster, req.Signatures, req.SkipCheckParentDirectory, so.MaxFileNameLength)
	}

	if createErr == nil {
		resp.MetadataEvent = eventSink.Last()
		for _, entry := range takenAway {
			if len(garbage) == 0 {
				break
			}
			// it can have those under its new name
			var err error
			if garbage, err = filer.MinusChunks(ctx, fs.lookupFileId, garbage, entry.GetChunks(), fs.filer.MasterClient); err != nil {
				glog.WarningfCtx(ctx, "%s: keep the chunks that the write covers: %v", fullpath, err)
				garbage = nil
			}
		}
		if len(takenAway) > 0 && req.SkipCheckParentDirectory && resp.MetadataEvent != nil {
			directoryMissing = fs.lookUpDirectoryOf(ctx, fullpath)
		}
		// The scope is checked on what the store has: a lookup on a remote mount
		// would make the directories before the grant is known to cover them.
		if directoryMissing != nil && directoryMissing() && checkScopeAncestors(filer.WithoutRemoteFetch(ctx), "CreateEntry", string(fullpath)) == nil {
			fs.ensureParentsAfterCommit(ctx, newEntry, req.IsFromOtherCluster)
			resp.LogTsNs = fs.filer.LogFenceTsNs() // the answer reflects the directory too
		}
		// garbage holds chunks the request's own list covers; when the
		// create replaced one name of a hard-linked file, the ones the file
		// still has stay for its other names
		if replaced := resp.MetadataEvent.GetEventNotification().GetOldEntry(); replaced != nil {
			garbage = fs.filer.KeepHardLinkedChunks(ctx, filer.FromPbEntry(req.Directory, replaced), newEntry, garbage)
		}
		fs.filer.DeleteReplacedChunks(newEntry.FullPath, garbage)
	} else {
		glog.V(3).InfofCtx(ctx, "CreateEntry %s: %v", filepath.Join(req.Directory, req.Entry.Name), createErr)
		if replacesLinkable := errors.Is(createErr, filer.ErrReplacesLinkable); replacesLinkable || errors.Is(createErr, filer_pb.ErrBucketDeleted) {
			// the owner folds the chunks again, and the caller does not know the folded ones
			kept := req.Entry.GetChunks()
			if replaced != nil {
				kept = slices.Concat(kept, replaced.GetChunks())
			}
			fs.filer.DeleteChunksNotRecursive(filer.DoMinusChunks(chunks, kept))
			if replacesLinkable {
				return nil, createErr
			}
		}
		if errors.Is(createErr, filer.ErrFollowsLog) {
			return nil, createErr // bucketUnary sends it to the new owner
		}
		resp.Error = createErr.Error()
		resp.ErrorCode = filerErrorCode(createErr)
	}

	return
}

// transactionSeesToIt reports whether the create of path needs no lookup before its store
// transaction: any entry there has it refused, always with the same answer. Under a
// write-once rule the answer depends on the entry, and chunks would be folded for nothing.
func (fs *FilerServer) transactionSeesToIt(ctx context.Context, req *filer_pb.CreateEntryRequest, path util.FullPath) bool {
	if isPathScoped(ctx) || fs.filer.IsUnderRemoteMount(path) || fs.filer.FilerConf.MatchStorageRule(string(path)).GetWorm() ||
		len(req.Entry.GetChunks()) >= filer.SmallChunkManifestBatch {
		return false
	}
	return req.OExcl && !conditionIsSet(req.Condition) || !req.OExcl && onlyIfNotExists(req.Condition)
}

// lookUpDirectoryOf starts to look for the directory of path. The returned func
// waits for the answer and tells whether the directory is missing.
func (fs *FilerServer) lookUpDirectoryOf(ctx context.Context, path util.FullPath) (missing func() bool) {
	dir, _ := path.DirAndName()
	answer := make(chan error, 1)
	go func() {
		_, err := fs.filer.FindEntryWithoutRemoteFetch(ctx, util.FullPath(dir))
		answer <- err
	}()
	return func() bool {
		err := <-answer
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			glog.WarningfCtx(ctx, "look up the directory of %s: %v", path, err)
		}
		return errors.Is(err, filer_pb.ErrNotFound)
	}
}

// createEntryInTransaction checks and writes a routed create in one store
// transaction, retried while the store refuses the commit for a concurrent
// write, so another filer's write of the path fails this create's check
// instead of being overwritten. existing is the entry the caller checked; a
// create that keeps its manifests or was scope-checked against it is taken
// only over that same entry. Events and chunk deletion wait for the commit.
// On error, uncertain is true if the commit's outcome is unknown. The first
// attempt goes on with begun, unless that is nil: the transaction that the
// caller has found existing in.
func (fs *FilerServer) createEntryInTransaction(ctx, begun context.Context, req *filer_pb.CreateEntryRequest, newEntry, existing *filer.Entry, maxFilenameLength uint32) (uncertain bool, err error) {
	if err := fs.filer.NoteNewBucket(ctx, newEntry); err != nil {
		if begun != nil {
			fs.filer.RollbackTransaction(begun)
		}
		return false, err
	}
	keepsManifests := mayReuseManifests(existing, req.Entry) && len(req.Entry.GetChunks()) >= filer.SmallChunkManifestBatch
	var observed *filer_pb.WriteCondition_Clause
	if scopeKeepOnly(ctx) || keepsManifests {
		observed = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
		if existing != nil {
			observed = &filer_pb.WriteCondition_Clause{
				Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
				ExpectedEntry: proto.Clone(existing.ToProtoEntry()).(*filer_pb.Entry),
			}
		}
	}
	requested := *newEntry
	requested.Extended = maps.Clone(newEntry.Extended)
	requested.CommitTsNs = 0
	var replaced *filer.Entry
	var parents []*filer.Entry
	var stamp int64
	release := func() {
		fs.filer.ReleaseEntryCommitTsNs(stamp)
		for _, parent := range parents {
			fs.filer.ReleaseEntryCommitTsNs(parent.CommitTsNs)
		}
		stamp, parents = 0, nil
	}
	runs := 0
	attempt := func(ctx context.Context) error {
		if runs++; runs > 1 {
			fs.filer.NoteLinkConflict(requested.HardLinkId)
		}
		release()
		*newEntry = requested
		newEntry.Extended = maps.Clone(requested.Extended)
		current := existing
		if runs > 1 || begun == nil {
			var findErr error
			if current, findErr = fs.filer.FindEntryWithoutRemoteFetch(ctx, newEntry.FullPath); errors.Is(findErr, filer_pb.ErrNotFound) {
				current = nil
			} else if findErr != nil {
				return fmt.Errorf("find entry %s: %w", newEntry.FullPath, findErr)
			}
		}
		if !req.OExcl || current == nil {
			if observed != nil && !clauseSatisfied(observed, current) {
				return fmt.Errorf("%s changed after it was checked: %w", newEntry.FullPath, filer_pb.ErrPreconditionFailed)
			}
			if conditionIsSet(req.Condition) && !writeConditionSatisfied(req.Condition, current) {
				return fmt.Errorf("%s: %w", newEntry.FullPath, filer_pb.ErrPreconditionFailed)
			}
		}
		if current == nil {
			// An expired entry is hidden from the lookup but still stored; it is
			// removed outside the transaction and the create retried.
			if _, err := fs.filer.Store.FindEntry(ctx, newEntry.FullPath); err == nil {
				return &filer.ExpiredEntryError{Path: newEntry.FullPath}
			} else if !errors.Is(err, filer_pb.ErrNotFound) {
				return fmt.Errorf("find entry %s: %w", newEntry.FullPath, err)
			}
		}
		if err := fs.checkStoreWriteOnce(ctx, newEntry, req.IsFromOtherCluster); err != nil {
			return err
		}
		if current == nil && existing != nil {
			if again, err := fs.filer.CreatesAgain(ctx, existing, newEntry, req.OExcl); err != nil || !again {
				return err
			}
		}
		replaced = current
		writeCtx := filer.WithCreatedParents(filer.WithReplacedChunksKept(filer.WithExpiredParentsRefused(ctx)), &parents)
		// An empty path needs no exclusive lookup: the commit refuses a
		// concurrent fill. A remote object the earlier lookup found is checked.
		exclusive := req.OExcl && (current != nil || existing != nil)
		if err := fs.filer.CreateEntry(writeCtx, newEntry, current, exclusive, req.IsFromOtherCluster, req.Signatures, req.SkipCheckParentDirectory, maxFilenameLength); err != nil {
			return err
		}
		stamp = newEntry.CommitTsNs
		return nil
	}
	uncertain, err = fs.continueEntryTransaction(ctx, begun, newEntry.FullPath, attempt)
	var expired *filer.ExpiredEntryError
	for expiries := 1; errors.As(err, &expired) && expiries < entryUpdateAttempts; expiries++ {
		if _, findErr := fs.filer.FindEntry(ctx, expired.Path); findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
			err = fmt.Errorf("find entry %s: %w", expired.Path, findErr)
			break
		}
		uncertain, err = fs.runEntryTransaction(ctx, newEntry.FullPath, attempt)
	}
	if err != nil {
		release()
		// An uncertain commit may already reference the new manifests.
		if !uncertain {
			kept := req.Entry.GetChunks()
			if existing != nil {
				kept = slices.Concat(kept, existing.GetChunks())
			}
			// not newEntry's: a name added to a linked file has the file's chunks
			fs.filer.DeleteChunksNotRecursive(filer.DoMinusChunks(requested.GetChunks(), kept))
		}
		return uncertain, err
	}
	if stamp == 0 { // CreateEntry leaves the root unwritten
		return false, nil
	}
	for _, parent := range parents {
		fs.ensureParentsAfterCommit(ctx, parent, req.IsFromOtherCluster)
		fs.filer.NotifyUpdateEvent(ctx, nil, parent, false, req.IsFromOtherCluster, nil)
	}
	if replaced == nil && !req.SkipCheckParentDirectory {
		fs.ensureParentsAfterCommit(ctx, newEntry, req.IsFromOtherCluster)
	}
	fs.filer.NoteRemovedPrefixObject(replaced, newEntry, req.IsFromOtherCluster)
	fs.filer.NotifyUpdateEvent(ctx, replaced, newEntry, true, req.IsFromOtherCluster, req.Signatures)
	fs.filer.DeleteChunksIfNotNew(ctx, replaced, newEntry)
	err = fs.filer.DeleteRemovedPrefixObject(ctx, replaced, newEntry, req.IsFromOtherCluster)
	return err != nil, err
}

// ensureParentsAfterCommit makes the directories missing above entry, which a
// store transaction has just created. The transaction looked them up too, but
// it reads a directory without writing it: a store with snapshot isolation
// commits although another filer deleted the directory meanwhile, and that
// filer could not see the entry yet. Now that the entry shows, one of the two
// sees what the other did, as for a create outside a transaction. The entry is
// stored by now, so a failed check does not fail its write.
func (fs *FilerServer) ensureParentsAfterCommit(ctx context.Context, entry *filer.Entry, isFromOtherCluster bool) {
	if err := fs.filer.EnsureParentDirectories(context.WithoutCancel(ctx), entry, isFromOtherCluster); err != nil {
		glog.WarningfCtx(ctx, "check the parent directories of %s after its commit: %v", entry.FullPath, err)
	}
}

// filerErrorCode maps a filer error to its proto code so a client can match it
// with errors.Is against the sentinels instead of parsing the message.
func filerErrorCode(err error) filer_pb.FilerError {
	switch {
	case errors.Is(err, filer_pb.ErrEntryNameTooLong):
		return filer_pb.FilerError_ENTRY_NAME_TOO_LONG
	case errors.Is(err, filer_pb.ErrParentIsFile):
		return filer_pb.FilerError_PARENT_IS_FILE
	case errors.Is(err, filer_pb.ErrExistingIsDirectory):
		return filer_pb.FilerError_EXISTING_IS_DIRECTORY
	case errors.Is(err, filer_pb.ErrExistingIsFile):
		return filer_pb.FilerError_EXISTING_IS_FILE
	case errors.Is(err, filer_pb.ErrEntryAlreadyExists):
		return filer_pb.FilerError_ENTRY_ALREADY_EXISTS
	case errors.Is(err, filer_pb.ErrPreconditionFailed):
		return filer_pb.FilerError_PRECONDITION_FAILED
	case errors.Is(err, filer_pb.ErrLockNotHeld):
		return filer_pb.FilerError_LOCK_NOT_HELD
	case errors.Is(err, filer_pb.ErrStoreNotShared):
		return filer_pb.FilerError_STORE_NOT_SHARED
	case errors.Is(err, filer_pb.ErrBucketNameTaken):
		return filer_pb.FilerError_BUCKET_NAME_TAKEN
	case errors.Is(err, filer_pb.ErrReadOnly):
		return filer_pb.FilerError_READ_ONLY
	case errors.Is(err, filer_pb.ErrBucketDeleted):
		return filer_pb.FilerError_BUCKET_DELETED
	}
	return filer_pb.FilerError_OK
}

// ObjectTransaction applies an ordered list of entry mutations atomically with
// respect to other writers of the same object, by holding the per-path lock on
// lock_key for the whole call. The optional condition is checked first, against
// the entry at lock_key. This lets a caller describe a multi-entry object
// operation (e.g. delete the null version + write a delete marker + flip the
// latest pointer) as one request, replacing a distributed lock held across
// several RPCs. Callers must route the object's writes to its owner filer for
// the lock to be authoritative.
func (fs *FilerServer) ObjectTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	if req.LockKey == "" {
		return &filer_pb.ObjectTransactionResponse{Error: "lock_key is required"}, nil
	}

	// Route-by-key: if this filer is not the ring owner of route_key, forward the
	// whole transaction to the owner so its per-path lock is the single
	// serialization point — even when the caller's ring view was stale. is_moved
	// bounds this to one hop: a forwarded transaction is applied only by the
	// owner in this filer's ring, and refused with a status the sender retries.
	if req.RouteKey != "" && req.IsMoved {
		if err := fs.checkForwardedWrite(ctx, req.RouteKey); err != nil {
			return &filer_pb.ObjectTransactionResponse{}, err
		}
	}
	if req.RouteKey != "" && !req.IsMoved {
		// Rebuild rather than copy the request struct (it carries a mutex); the
		// pointer/slice fields are shared since the original is not mutated.
		forwarded := &filer_pb.ObjectTransactionRequest{
			LockKey:            req.LockKey,
			Condition:          req.Condition,
			Mutations:          req.Mutations,
			IsFromOtherCluster: req.IsFromOtherCluster,
			Signatures:         req.Signatures,
			ConditionKey:       req.ConditionKey,
			RouteKey:           req.RouteKey,
			IsMoved:            true,
			RequestId:          req.RequestId,
			ConditionAltKey:    req.ConditionAltKey,
			ConditionPreferAlt: req.ConditionPreferAlt,
		}
		var resp *filer_pb.ObjectTransactionResponse
		handled, err := fs.forwardToWriteOwner(ctx, req.RouteKey, func(owner pb.ServerAddress) error {
			glog.V(2).InfofCtx(ctx, "ObjectTransaction %s: forwarding to owner %s", req.LockKey, owner)
			return fs.callWriteOwner(ctx, false, req.RouteKey, owner, func(client filer_pb.SeaweedFilerClient) error {
				var e error
				resp, e = client.ObjectTransaction(fs.withCallerAuthContext(ctx), forwarded)
				if e == nil {
					fs.awaitOwnerEvents(ctx, owner, resp.GetLogTsNs())
				}
				return e
			})
		})
		if handled {
			if err != nil {
				return &filer_pb.ObjectTransactionResponse{}, err
			}
			return resp, nil
		}
	}

	req.LockKey, req.ConditionKey, req.ConditionAltKey = cleanFolder(req.LockKey), cleanFolder(req.ConditionKey), cleanFolder(req.ConditionAltKey)
	for _, m := range req.Mutations {
		m.Directory, m.ConditionKey = cleanFolder(m.Directory), cleanFolder(m.ConditionKey)
		if m.Recompute != nil {
			m.Recompute.ScanDir = cleanFolder(m.Recompute.ScanDir)
		}
	}

	// Resolving manifests of discarded upload attempts can require volume
	// reads. Run that cleanup after recording the result and unlocking, even
	// if a later mutation failed after removing the upload.
	var afterUnlock []func()
	defer func() {
		for _, cleanup := range afterUnlock {
			cleanup()
		}
	}()
	// Lock the upload, the object and the entry the condition is checked on
	// together in path order. CreateEntry takes the upload lock shared as an
	// ancestor of each part, so a late retry cannot land between listing and
	// deleting the children; a write of the condition's entry cannot land
	// between its check and the mutations.
	var uploadPath util.FullPath
	for _, m := range req.Mutations {
		if len(m.GetMultipartParts()) != 0 && m.Type == filer_pb.ObjectMutation_DELETE && m.IsRecursive && !m.IsDeleteData {
			if uploadPath != "" {
				return &filer_pb.ObjectTransactionResponse{Error: "multiple multipart removals"}, nil
			}
			uploadPath = util.NewFullPath(m.Directory, m.Name)
		}
	}
	// A recompute under a condition writes the pointer entry it was checked on:
	// lock that too, or a plain write of it lands between check and write. So
	// does the removal of an empty parent.
	var pointerPath util.FullPath
	for _, m := range req.Mutations {
		if m.Type == filer_pb.ObjectMutation_RECOMPUTE_LATEST && conditionIsSet(m.Condition) {
			pointerPath = util.JoinPath(m.Directory, m.Name)
		} else if m.RemoveEmptyParent {
			pointerPath = util.FullPath(m.Directory)
		}
	}
	lockPath := util.FullPath(req.LockKey)
	locked := []util.FullPath{uploadPath, lockPath, util.FullPath(req.ConditionKey), pointerPath}
	// The entries the mutations write may have other directories above them than
	// these paths: a version goes into <key>.versions, a sibling of the key. Without
	// their locks a delete or rename of such a directory does not wait for the write.
	mutated, written := slices.Clone(locked), util.FullPath("")
	for _, m := range req.Mutations {
		p := mutationPath(m)
		if m.Type == filer_pb.ObjectMutation_PUT {
			written = p
		}
		mutated = append(mutated, p)
	}
	unlock, waited := filer.LockEntryPaths(fs.entryLockTable, "ObjectTransaction", mutated...)
	defer unlock()
	if err := fs.sentWrites.wait(locked...); err != nil {
		return nil, err
	}

	// Under the same lock the first application committed with, a failover
	// replay of the same request replays its recorded outcome instead of
	// re-applying mutations over whatever superseded it.
	if resp, found := fs.recentObjectTxn(req.RequestId, lockPath); found {
		glog.V(2).InfofCtx(ctx, "ObjectTransaction %s: replaying recorded outcome for request %s", req.LockKey, req.RequestId)
		return resp, nil
	}

	// A linked file put over a name of another takes both files' locks, in the
	// order every such write does: before the conditions take that of the other.
	for _, m := range req.Mutations {
		if m.Type != filer_pb.ObjectMutation_PUT || len(m.GetEntry().GetHardLinkId()) == 0 {
			continue
		}
		var unlockLinks func()
		var err error
		if ctx, unlockLinks, err = fs.lockWrittenLink(ctx, "ObjectTransaction", m.Entry.HardLinkId, util.NewFullPath(m.Directory, m.Entry.Name)); err != nil {
			return nil, err
		}
		defer unlockLinks()
		break
	}

	resp := &filer_pb.ObjectTransactionResponse{}
	// Outcomes are replayed rather than re-run: a mutation error may follow a
	// partial apply, and a retry that re-runs could write the stale mutation
	// over whatever superseded it, while replaying the recorded failure at
	// least matches what the first attempt reported. The exceptions are the
	// lookups below: they fail before any mutation runs, so the retry must
	// re-evaluate rather than replay an empty outcome.
	record := true
	defer func() {
		if record {
			fs.rememberObjectTxn(req.RequestId, lockPath, resp)
		}
	}()
	if waited && written != "" {
		if err := fs.checkBucketStillThere(ctx, written); err != nil && !errors.Is(err, filer_pb.ErrBucketDeleted) {
			record = false // as the condition lookup below
			return nil, err
		} else if err != nil {
			resp.Error, resp.ErrorCode = err.Error(), filer_pb.FilerError_BUCKET_DELETED
			return resp, nil
		}
	}
	ctx = fs.withCallersBucket(ctx)

	if put, recompute := versionMutations(req); put != nil && fs.storesVersionAtOnce(ctx, put) {
		applied, demoteLater, err := fs.storeVersion(ctx, req, put, recompute)
		afterUnlock = append(afterUnlock, demoteLater...)
		if !errors.Is(err, errNotAtOnce) {
			if err != nil {
				record = false // nothing was stored; a retry must re-run, not replay
				return nil, err
			}
			resp = applied
			return resp, nil
		}
	}

	var checked *filer.Entry
	var conditionPath util.FullPath
	if conditionIsSet(req.Condition) {
		current, path, findErr := fs.conditionEntry(ctx, req)
		conditionPath = path
		if findErr != nil {
			record = false // a lookup error decides nothing; a retry must re-run, not replay
			return nil, fmt.Errorf("ObjectTransaction condition %s: %w", conditionPath, findErr)
		}
		var release func()
		if ctx, current, release, findErr = fs.filer.HoldLinkOfName(ctx, conditionPath, current); findErr != nil {
			record = false
			return nil, status.Errorf(codes.Unavailable, "ObjectTransaction condition %s: %v", conditionPath, findErr)
		}
		defer release()
		if !writeConditionSatisfied(req.Condition, current) {
			glog.V(3).InfofCtx(ctx, "ObjectTransaction %s: precondition failed", conditionPath)
			resp.Error = "precondition failed"
			resp.ErrorCode = filer_pb.FilerError_PRECONDITION_FAILED
			return resp, nil
		}
		checked = current
	}

	if i, err := fs.checkMutationsWriteOnce(ctx, req); errors.Is(err, errStoredWriteOnce) {
		resp = failedMutation(i, err)
		return resp, nil
	} else if err != nil {
		record = false // as a failed lookup above
		return nil, err
	}

	// The path lock is per filer, so two filers that both own lock_key while
	// their rings disagree can both pass the check, or read the same entry to
	// patch; a store that refuses conflicting commits decides between them in
	// one transaction.
	if m := fs.transactedMutation(req, checked); m != nil {
		if txnCtx := filer.WithConflictsRefused(ctx); fs.filer.RefusesConflictingCommits(txnCtx, lockPath) {
			var applied *filer_pb.ObjectTransactionResponse
			var err error
			switch m.Type {
			case filer_pb.ObjectMutation_PUT:
				applied, err = fs.putInTransaction(txnCtx, req, m)
			case filer_pb.ObjectMutation_DELETE:
				applied, err = fs.deleteInTransaction(txnCtx, req, m)
			default:
				applied, err = fs.patchInTransaction(txnCtx, req, m)
			}
			if err != nil {
				record = false // nothing was decided; a retry must re-run, not replay
				return nil, err
			}
			resp = applied
			return resp, nil
		}
	}

	for i, m := range req.Mutations {
		var removal *filer_pb.ObjectMutation
		if i+1 < len(req.Mutations) {
			removal = req.Mutations[i+1]
		}
		held, release, code, err := fs.checkMutationCondition(ctx, m, removal, lockPath, req.IsFromOtherCluster, req.Signatures)
		if err != nil {
			glog.V(2).InfofCtx(ctx, "ObjectTransaction %s mutation %d condition lookup: %v", lockPath, i, err)
			resp.Error = fmt.Sprintf("mutation %d: %v", i, err)
			failed := int32(i)
			resp.FailedMutation = &failed
			return resp, nil
		} else if code != filer_pb.FilerError_OK {
			glog.V(3).InfofCtx(ctx, "ObjectTransaction %s mutation %d precondition failed", lockPath, i)
			resp.Error = fmt.Sprintf("mutation %d: precondition failed", i)
			resp.ErrorCode = code
			failed := int32(i)
			resp.FailedMutation = &failed
			return resp, nil
		}
		conditionLost := false // if the put is refused
		if m.Type == filer_pb.ObjectMutation_PUT {
			written := mutationPath(m)
			if conditionPath == written {
				held = withConditionKept(held, req.Condition)
				conditionLost = conditionIsSet(req.Condition) && !writeConditionSatisfied(req.Condition, nil)
			}
			if m.ConditionKey == "" || util.FullPath(m.ConditionKey) == written {
				held = withConditionKept(held, m.Condition)
			}
		}
		cleanup, err := fs.applyObjectMutation(held, m, req.IsFromOtherCluster, req.Signatures)
		release()
		if cleanup != nil {
			afterUnlock = append(afterUnlock, cleanup)
		}
		if i == 0 && errors.Is(err, filer.ErrFollowsLog) {
			record = false // the new owner of the bucket can run all of it
			return nil, err
		}
		if i == 0 && errors.Is(err, errLinkNotLocked) {
			record = false // nothing was written; a retry must re-run, not replay
			return nil, err
		}
		if err != nil {
			glog.V(2).InfofCtx(ctx, "ObjectTransaction %s mutation %d (%v): %v", lockPath, i, m.Type, err)
			resp = failedMutation(i, err)
			if i == 0 && conditionLost && errors.Is(err, filer_pb.ErrPreconditionFailed) {
				resp.FailedMutation = nil // as when the condition is checked
			}
			return resp, nil
		}
	}

	// Still under the lock: after every event this transaction logged, before
	// the next writer of lock_key stamps its own.
	resp.LogTsNs = fs.filer.LogFenceTsNs()
	return resp, nil
}

// conditionEntry looks up the entry that the condition of req is checked on, nil if there is
// none, and returns the path that it was found at.
func (fs *FilerServer) conditionEntry(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (current *filer.Entry, conditionPath util.FullPath, err error) {
	// The condition is evaluated against condition_key when set (e.g. a
	// version entry whose WORM guards gate the delete), while the lock stays
	// on lock_key (the object, serializing the pointer recompute).
	conditionPath = util.FullPath(req.LockKey)
	if req.ConditionKey != "" {
		conditionPath = util.FullPath(req.ConditionKey)
	}
	current, findErr := fs.filer.FindEntry(ctx, conditionPath)
	if findErr == nil && current != nil && current.IsDirectory() && req.ConditionAltKey != "" {
		// A bare directory is not the object: implicit directories can
		// share a path with an S3 key, so treat it as an absent slot. A
		// directory entry holding content or the prefix-object marker is
		// an object and stays. Only the alt-key callers want object-slot
		// semantics; an explicit condition_key may legitimately name a
		// directory.
		_, isPrefixObject := current.Extended[s3_constants.SeaweedFSPrefixObject]
		if current.Mime == "" && len(current.GetChunks()) == 0 && len(current.Content) == 0 && !current.IsInRemoteOnly() && !isPrefixObject {
			current, findErr = nil, filer_pb.ErrNotFound
		}
	}
	// condition_alt_key is the object's .versions directory, checked when
	// the primary is absent, or first with condition_prefer_alt. The latest
	// it resolves to is read from the pointer maintained by the same lock,
	// so a concurrent version delete cannot move which entry the condition
	// sees.
	if req.ConditionAltKey != "" {
		altEntry, altPath, altErr := fs.latestVersionedConditionEntry(ctx, util.FullPath(req.ConditionAltKey))
		if req.ConditionPreferAlt {
			// The versioned path resolves "current" through the latest
			// pointer, so a stale null-version entry or a tombstoned
			// latest decides correctly. When the alt path cannot resolve
			// (no .versions at all), the primary entry stands.
			switch {
			case altErr == nil:
				current, conditionPath, findErr = altEntry, altPath, nil
			case errors.Is(altErr, filer_pb.ErrNotFound):
			case errors.Is(altErr, errNoLatestVersionPointer) && findErr == nil && current != nil:
				// An S3 read takes the null object as the current one here.
			default:
				return nil, conditionPath, altErr
			}
		} else if findErr == filer_pb.ErrNotFound {
			current, conditionPath, findErr = altEntry, altPath, altErr
		}
	}
	if findErr == filer_pb.ErrNotFound {
		return nil, conditionPath, nil
	}
	return current, conditionPath, findErr
}

// failedMutation answers a transaction whose mutation i failed with err.
func failedMutation(i int, err error) *filer_pb.ObjectTransactionResponse {
	failed := int32(i)
	code := filerErrorCode(err)
	if i > 0 && code == filer_pb.FilerError_BUCKET_DELETED {
		code = filer_pb.FilerError_OK // an earlier mutation may be stored
	}
	return &filer_pb.ObjectTransactionResponse{
		Error:          fmt.Sprintf("mutation %d: %v", i, err),
		ErrorCode:      code,
		FailedMutation: &failed,
	}
}

// transactedMutation returns the transaction's mutation when it is the only one
// and writes lock_key, the entry the request's condition is checked on: a PUT
// or DELETE under the request's condition, or a PATCH_EXTENDED with or without
// one. A DELETE or PATCH_EXTENDED may have its own on the same entry. It returns
// nil otherwise. checked is the entry the condition held on.
// A delete of a directory lists or deletes its children, and one of a
// remote-backed file or under a remote mount deletes the remote object unless it
// keeps it, so those keep their path, as does a patch under a remote mount,
// whose lookup imports the remote entry.
func (fs *FilerServer) transactedMutation(req *filer_pb.ObjectTransactionRequest, checked *filer.Entry) *filer_pb.ObjectMutation {
	if req.ConditionAltKey != "" || len(req.Mutations) != 1 || (req.ConditionKey != "" && req.ConditionKey != req.LockKey) {
		return nil
	}
	m := req.Mutations[0]
	lockPath := util.FullPath(req.LockKey)
	if conditionIsSet(m.Condition) && (m.Type == filer_pb.ObjectMutation_PUT || (m.ConditionKey != "" && m.ConditionKey != req.LockKey)) {
		return nil
	}
	switch m.Type {
	case filer_pb.ObjectMutation_PUT:
		if conditionIsSet(req.Condition) && m.Entry != nil && util.NewFullPath(m.Directory, m.Entry.Name) == lockPath {
			return m
		}
	case filer_pb.ObjectMutation_DELETE:
		if conditionIsSet(req.Condition) && util.NewFullPath(m.Directory, m.Name) == lockPath &&
			len(m.MultipartParts) == 0 && !m.RemoveEmptyParent && (checked == nil || !checked.IsDirectory()) &&
			(m.KeepRemoteObject || (checked == nil || checked.Remote == nil) && !fs.filer.IsUnderRemoteMount(lockPath)) {
			return m
		}
	case filer_pb.ObjectMutation_PATCH_EXTENDED:
		if util.NewFullPath(m.Directory, m.Name) == lockPath && !fs.filer.IsUnderRemoteMount(lockPath) {
			return m
		}
	}
	return nil
}

// transactionAnswer answers a transaction whose only mutation ran in a store
// transaction that returned err: a failed condition as the check before the
// transaction does, and a failure that may have committed, or that the filer
// reports with a code, as a failed mutation, so that a replay does not apply
// it again. Any other error committed nothing and is returned.
func (fs *FilerServer) transactionAnswer(ctx context.Context, req *filer_pb.ObjectTransactionRequest, uncertain bool, err error) (*filer_pb.ObjectTransactionResponse, error) {
	switch {
	case err == nil:
		return &filer_pb.ObjectTransactionResponse{LogTsNs: fs.filer.LogFenceTsNs()}, nil
	case errors.Is(err, filer_pb.ErrPreconditionFailed):
		glog.V(3).InfofCtx(ctx, "ObjectTransaction %s: precondition failed in the transaction: %v", req.LockKey, err)
		return &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	case uncertain || filerErrorCode(err) != filer_pb.FilerError_OK:
		glog.V(2).InfofCtx(ctx, "ObjectTransaction %s mutation 0 (%v): %v", req.LockKey, req.Mutations[0].Type, err)
		return failedMutation(0, err), nil
	}
	return nil, fmt.Errorf("ObjectTransaction %s: %w", req.LockKey, err)
}

// putInTransaction applies the PUT of the entry the request's condition held
// on as a routed create does: the condition is checked again in the store
// transaction that writes the entry, so another filer's write committed since
// the check fails the condition instead of being overwritten.
func (fs *FilerServer) putInTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest, put *filer_pb.ObjectMutation) (*filer_pb.ObjectTransactionResponse, error) {
	newEntry := filer.FromPbEntry(put.Directory, put.Entry)
	so, err := fs.applyStorageDefaultsToEntry(ctx, newEntry)
	if err != nil {
		return failedMutation(0, err), nil
	}
	// Lookups inside the transaction read the store only, so remote parents
	// are fetched first and get promoted rather than hidden by a directory.
	fs.filer.FetchMissingRemoteParents(ctx, newEntry.FullPath)
	create := &filer_pb.CreateEntryRequest{
		Directory:          put.Directory,
		Entry:              put.Entry,
		Condition:          req.Condition,
		IsFromOtherCluster: req.IsFromOtherCluster,
		Signatures:         req.Signatures,
	}
	// Held to the condition alone: the caller prepared the chunks, so none of
	// the checked entry's manifests are kept.
	uncertain, err := fs.createEntryInTransaction(ctx, nil, create, newEntry, nil, so.MaxFileNameLength)
	return fs.transactionAnswer(ctx, req, uncertain, err)
}

// deleteInTransaction applies the DELETE of the file the request's condition
// held on in one store transaction with the condition's check, retried while
// the store refuses the commit for a concurrent write, so a file another filer
// wrote or replaced since the check fails the condition, or the delete's own,
// instead of being deleted. Nothing there is nothing to delete, as before. The
// event and the chunk deletion wait for the commit. A remote-backed file is
// deleted here only when the delete keeps its remote object.
func (fs *FilerServer) deleteInTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest, m *filer_pb.ObjectMutation) (*filer_pb.ObjectTransactionResponse, error) {
	fullpath := util.NewFullPath(m.Directory, m.Name)
	if m.KeepRemoteObject {
		ctx = filer.WithKeepRemoteObject(ctx)
	}
	var deleted *filer.Entry
	var deleteRefused bool
	uncertain, err := fs.runEntryTransaction(ctx, fullpath, func(ctx context.Context) error {
		deleted, deleteRefused = nil, false
		entry, err := fs.filer.FindEntryWithoutRemoteFetch(ctx, fullpath)
		if errors.Is(err, filer_pb.ErrNotFound) {
			entry = nil
		} else if err != nil {
			return fmt.Errorf("find entry %s: %w", fullpath, err)
		}
		if entry != nil && writeConditionSatisfied(req.Condition, entry) &&
			(!conditionIsSet(m.Condition) || writeConditionSatisfied(m.Condition, entry)) {
			if entry.IsDirectory() || entry.Remote != nil && !m.KeepRemoteObject {
				// Answered as an error that is not recorded: a retry finds the
				// directory or the remote-backed file and takes its path.
				return fmt.Errorf("%s became a directory or remote-backed after it was checked", fullpath)
			}
			if _, err := fs.checkMutationsWriteOnce(ctx, req); err != nil {
				return err
			}
			// Its own lookup misses a file whose TTL ran out since the read
			// above, which leaves nothing there for the condition, and does not
			// fetch from the remote inside the transaction.
			err := fs.filer.DeleteEntryMetaAndData(filer.WithSuppressedMetadataEvents(filer.WithoutRemoteFetch(ctx)), fullpath, false, false, false, req.IsFromOtherCluster, req.Signatures, time.Time{})
			if !errors.Is(err, filer_pb.ErrNotFound) {
				if err == nil {
					deleted = entry
				}
				return err
			}
			entry = nil
		}
		if !writeConditionSatisfied(req.Condition, entry) {
			return fmt.Errorf("%s: %w", fullpath, filer_pb.ErrPreconditionFailed)
		}
		if conditionIsSet(m.Condition) && !writeConditionSatisfied(m.Condition, entry) {
			deleteRefused = true
			return filer_pb.ErrPreconditionFailed
		}
		return nil
	})
	if deleteRefused {
		return failedMutation(0, err), nil
	}
	if err == nil && deleted != nil {
		fs.filer.AnnounceDeletedEntry(ctx, deleted, m.IsDeleteData, req.IsFromOtherCluster, req.Signatures)
	} else if err == nil {
		// The transaction's lookup keeps an expired S3 entry; this one removes
		// it, as the lookup of a delete outside a transaction does.
		fs.filer.FindEntryWithoutRemoteFetch(ctx, fullpath)
	}
	return fs.transactionAnswer(ctx, req, uncertain, err)
}

// patchInTransaction applies a PATCH_EXTENDED of lock_key in one store
// transaction with the read it merges into, retried while the store refuses
// the commit for a concurrent write, so another filer's write committed since
// the read is merged into instead of being reverted, and fails the request's
// condition, or its own, that no longer holds. Nothing there is nothing to
// patch, as before. The event waits for the commit.
func (fs *FilerServer) patchInTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest, m *filer_pb.ObjectMutation) (*filer_pb.ObjectTransactionResponse, error) {
	var patchRefused bool
	uncertain, err := fs.patchEntryInTransaction(ctx, m, req.IsFromOtherCluster, req.Signatures, func(entry *filer.Entry) error {
		patchRefused = false
		if conditionIsSet(req.Condition) && !writeConditionSatisfied(req.Condition, entry) {
			return filer_pb.ErrPreconditionFailed
		}
		if conditionIsSet(m.Condition) && !writeConditionSatisfied(m.Condition, entry) {
			patchRefused = true
			return filer_pb.ErrPreconditionFailed
		}
		return nil
	})
	if patchRefused {
		return failedMutation(0, err), nil
	}
	return fs.transactionAnswer(ctx, req, uncertain, err)
}

// patchEntryInTransaction is the store transaction of patchInTransaction. check
// is asked about each entry read, nil if there is none, before it is patched.
func (fs *FilerServer) patchEntryInTransaction(ctx context.Context, m *filer_pb.ObjectMutation, fromOtherCluster bool, signatures []int32, check func(entry *filer.Entry) error) (uncertain bool, err error) {
	fullpath := util.NewFullPath(m.Directory, m.Name)
	var oldEntry, newEntry *filer.Entry
	var stamp int64
	uncertain, err = fs.runEntryTransaction(ctx, fullpath, func(ctx context.Context) error {
		fs.filer.ReleaseEntryCommitTsNs(stamp)
		stamp, oldEntry, newEntry = 0, nil, nil
		entry, err := fs.filer.FindEntryWithoutRemoteFetch(ctx, fullpath)
		if errors.Is(err, filer_pb.ErrNotFound) {
			entry = nil
		} else if err != nil {
			return fmt.Errorf("find entry %s: %w", fullpath, err)
		}
		if err := check(entry); err != nil {
			return err
		}
		if entry == nil {
			return nil
		}
		if err := fs.checkPatchWriteOnce(entry, m, fromOtherCluster); err != nil {
			return err
		}
		patched := patchedEntry(entry, m)
		stamp = fs.filer.StampEntryCommitTsNs(patched)
		if err := fs.filer.UpdateEntry(ctx, entry, patched, fromOtherCluster); err != nil {
			return err
		}
		oldEntry, newEntry = entry, patched
		return nil
	})
	if err != nil {
		fs.filer.ReleaseEntryCommitTsNs(stamp)
	} else if newEntry != nil {
		fs.filer.NotifyUpdateEvent(ctx, oldEntry, newEntry, true, fromOtherCluster, signatures)
	} else {
		// The transaction's lookup keeps an expired S3 entry; this one removes
		// it, as the lookup of a patch outside a transaction does.
		fs.filer.FindEntryWithoutRemoteFetch(ctx, fullpath)
	}
	return uncertain, err
}

// mutationPath is the entry a mutation changes.
func mutationPath(m *filer_pb.ObjectMutation) util.FullPath {
	name := m.Name
	if m.Type == filer_pb.ObjectMutation_PUT && m.Entry != nil {
		name = m.Entry.Name
	}
	return util.JoinPath(m.Directory, name)
}

// checkBucketStillThere refuses a write of p that waited for a path lock while
// its bucket was deleted: the data it refers to went with the bucket.
func (fs *FilerServer) checkBucketStillThere(ctx context.Context, p util.FullPath) error {
	return fs.filer.CheckBucketStillThere(ctx, p)
}

// withCallersBucket has the creates under ctx refuse a missing bucket if the
// caller asked for that (RequireBucketKey), or another one than the caller's
// (BucketInodeKey).
func (fs *FilerServer) withCallersBucket(ctx context.Context) context.Context {
	inode := filer_pb.BucketInode(ctx)
	if inode == 0 && !filer_pb.BucketRequired(ctx) {
		return ctx
	}
	return filer.WithExistingBucket(ctx, inode, func(bucketPath util.FullPath) (uint64, error) {
		return fs.bucketInodeOnOwner(ctx, bucketPath)
	})
}

// bucketInodeOnOwner looks up the bucket on the filer that buckets of this name are
// made on, if that one keeps its own store: this filer may have yet to replay it.
func (fs *FilerServer) bucketInodeOnOwner(ctx context.Context, bucketPath util.FullPath) (inode uint64, err error) {
	key := entryRouteKey(bucketPath)
	if !fs.ownerKeepsOwnStore(key) {
		return 0, filer_pb.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, ownerEventsCatchUpCap)
	defer cancel()
	dir, name := bucketPath.DirAndName()
	err = fs.callWriteOwner(ctx, false, key, fs.writeOwner(key), func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(fs.peerContext(ctx), client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name, SkipRemoteFetch: true})
		if err == nil {
			inode = filer.FromPbEntry(dir, resp.Entry).ShownInode()
		}
		return err
	})
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		glog.WarningfCtx(ctx, "look up bucket %s on its owner: %v", bucketPath, err)
	}
	return inode, err
}

// checkMutationCondition evaluates a mutation's optional precondition under the
// transaction's lock, against condition_key when set or the mutation's target
// (the PUT's entry path, else directory/name). Unlike the request-level
// condition there is no alt-key fallback: a mutation guard names the exact entry
// it guards. A hard-linked target is held until release, for what is done with
// held.
func (fs *FilerServer) checkMutationCondition(ctx context.Context, m, removal *filer_pb.ObjectMutation, lockPath util.FullPath, fromOtherCluster bool, signatures []int32) (held context.Context, release func(), code filer_pb.FilerError, err error) {
	release = func() {}
	if !conditionIsSet(m.Condition) {
		return ctx, release, filer_pb.FilerError_OK, nil
	}
	target := util.FullPath(m.ConditionKey)
	if target == "" {
		target = mutationPath(m)
	}
	current, nothing, err := fs.filer.FindEntryForCreate(ctx, target)
	if err != nil && err != filer_pb.ErrNotFound {
		return ctx, release, filer_pb.FilerError_OK, fmt.Errorf("condition check %s: %w", target, err)
	}
	if err == filer_pb.ErrNotFound {
		current = nil
	}
	if nothing {
		ctx = filer.WithNothingAt(ctx, target)
	}
	if held, current, release, err = fs.filer.HoldLinkOfName(ctx, target, current); err != nil {
		return ctx, release, filer_pb.FilerError_OK, fmt.Errorf("condition check %s: %w", target, err)
	}
	if !writeConditionSatisfied(m.Condition, current) {
		release()
		return ctx, func() {}, filer_pb.FilerError_PRECONDITION_FAILED, nil
	}
	if m.Type == filer_pb.ObjectMutation_PUT && m.Entry != nil && len(removal.GetMultipartParts()) > 0 &&
		removal.Type == filer_pb.ObjectMutation_DELETE && util.NewFullPath(removal.Directory, removal.Name) == target {
		code, err = fs.reserveMultipartUpload(held, current, m, removal, lockPath, fromOtherCluster, signatures)
		if err != nil || code != filer_pb.FilerError_OK {
			release()
			release = func() {}
		}
	}
	return held, release, code, err
}

// Completion can fold the same data into fresh manifests on retry. Compare
// the underlying chunk IDs, not the ETag (a retry of UploadPart can have
// the same ETag but different chunks). Also verify any still-present selected
// part attempts match those stored chunks so a retry cannot pass mismatched
// MultipartParts and free the live object's chunks.
func (fs *FilerServer) sameMultipartData(ctx context.Context, stored *filer.Entry, retry *filer_pb.Entry, uploadDir util.FullPath, selectedNames []string) (bool, error) {
	oldData := stored.Chunks
	newData := retry.Chunks
	if filer.HasChunkManifest(oldData) || filer.HasChunkManifest(newData) {
		var err error
		oldData, _, err = filer.ResolveChunkManifest(ctx, fs.lookupFileId, oldData, 0, math.MaxInt64, fs.filer.MasterClient, true)
		if err != nil {
			return false, err
		}
		newData, _, err = filer.ResolveChunkManifest(ctx, fs.lookupFileId, newData, 0, math.MaxInt64, fs.filer.MasterClient, true)
		if err != nil {
			return false, err
		}
	}
	if !chunkFidsEqual(&filer.Entry{Chunks: oldData}, filer_pb.FileIdsString(newData)) {
		return false, nil
	}
	oldFids := make(map[string]struct{}, len(oldData))
	for _, chunk := range oldData {
		oldFids[chunk.GetFileIdString()] = struct{}{}
	}
	for _, name := range selectedNames {
		part, err := fs.filer.Store.FindEntry(ctx, uploadDir.Child(name))
		if err == filer_pb.ErrNotFound {
			continue
		}
		if err != nil {
			return false, err
		}
		partChunks := part.GetChunks()
		if len(partChunks) == 0 {
			continue
		}
		if filer.HasChunkManifest(partChunks) {
			partChunks, _, err = filer.ResolveChunkManifest(ctx, fs.lookupFileId, partChunks, 0, math.MaxInt64, fs.filer.MasterClient, true)
			if err != nil {
				return false, err
			}
		}
		for _, chunk := range partChunks {
			if _, ok := oldFids[chunk.GetFileIdString()]; !ok {
				return false, nil
			}
		}
	}
	return true, nil
}

// A PUT can survive an error, even if upload removal never starts. Reject
// a competing selection while that entry holds the upload's chunks. The
// null slot is known; remember the generated version name before writing it
// so that even a noncurrent version is found without scanning the bucket.
func (fs *FilerServer) reserveMultipartUpload(ctx context.Context, upload *filer.Entry, put, removal *filer_pb.ObjectMutation, lockPath util.FullPath, fromOtherCluster bool, signatures []int32) (filer_pb.FilerError, error) {
	// A late part write can recreate a bare directory, not an upload.
	if upload == nil || len(upload.Extended[s3_constants.ExtMultipartObjectKey]) == 0 {
		return filer_pb.FilerError_PRECONDITION_FAILED, nil
	}
	if _, err := filer.ParseSelectedMultipartParts(removal.MultipartParts); err != nil {
		return filer_pb.FilerError_OK, err
	}
	object := util.NewFullPath(put.Directory, put.Entry.Name)
	versioned := object != lockPath && strings.HasSuffix(put.Directory, s3_constants.VersionsFolder)
	if versioned {
		object = util.FullPath(strings.TrimSuffix(put.Directory, s3_constants.VersionsFolder))
	}
	id := removal.Name
	targets := []util.FullPath{object}
	if prior := string(upload.Extended[s3_constants.ExtMultipartCommitTarget]); strings.HasPrefix(prior, "v_") && !strings.Contains(prior, "/") {
		targets = append(targets, (object + s3_constants.VersionsFolder).Child(prior))
	}
	for _, target := range targets {
		entry, err := fs.filer.Store.FindEntry(ctx, target)
		if err != nil && err != filer_pb.ErrNotFound {
			return filer_pb.FilerError_OK, err
		}
		if entry != nil && string(entry.Extended[s3_constants.SeaweedFSUploadId]) == id {
			// Suspended completion can leave a null version hidden behind
			// the previous latest pointer if removing the upload fails.
			// Let the same selection finish, never a competing selection.
			if !versioned && target == object &&
				string(entry.Extended[s3_constants.ExtVersionIdKey]) == "null" &&
				string(put.Entry.Extended[s3_constants.ExtVersionIdKey]) == "null" &&
				string(put.Entry.Extended[s3_constants.SeaweedFSUploadId]) == id {
				same, err := fs.sameMultipartData(ctx, entry, put.Entry, upload.FullPath, removal.MultipartParts)
				if err != nil {
					return filer_pb.FilerError_OK, err
				}
				if same {
					return filer_pb.FilerError_OK, nil
				}
			}
			return filer_pb.FilerError_PRECONDITION_FAILED, nil
		}
	}
	if versioned {
		updated := upload.ShallowClone()
		updated.Extended = maps.Clone(upload.Extended)
		updated.Extended[s3_constants.ExtMultipartCommitTarget] = []byte(put.Entry.Name)
		fs.filer.StampEntryCommitTsNs(updated)
		if err := fs.filer.UpdateEntry(ctx, upload, updated, fromOtherCluster); err != nil {
			fs.filer.ReleaseEntryCommitTsNs(updated.CommitTsNs)
			return filer_pb.FilerError_OK, err
		}
		fs.filer.NotifyUpdateEvent(ctx, upload, updated, false, fromOtherCluster, signatures)
	}
	return filer_pb.FilerError_OK, nil
}

const (
	recentObjectTxnTTL         = 2 * time.Minute
	recentObjectTxnSweepCap    = 10000
	recentObjectTxnSweepPeriod = 30 * time.Second
)

type recentObjectTxn struct {
	resp      *filer_pb.ObjectTransactionResponse
	expiresAt time.Time
}

// recentObjectTxnKey scopes an idempotency token to the transaction's lock
// path, so a token reused on a different object cannot replay this outcome.
func recentObjectTxnKey(requestID string, lockPath util.FullPath) string {
	return requestID + "\x00" + string(lockPath)
}

// recentObjectTxn returns the recorded outcome of an already-applied request,
// so a failover replay of the same ObjectTransaction does not re-apply it.
func (fs *FilerServer) recentObjectTxn(requestID string, lockPath util.FullPath) (*filer_pb.ObjectTransactionResponse, bool) {
	if requestID == "" {
		return nil, false
	}
	fs.recentObjectTxnsMu.Lock()
	defer fs.recentObjectTxnsMu.Unlock()

	key := recentObjectTxnKey(requestID, lockPath)
	txn, found := fs.recentObjectTxns[key]
	if !found {
		return nil, false
	}
	if time.Now().After(txn.expiresAt) {
		delete(fs.recentObjectTxns, key)
		return nil, false
	}
	return txn.resp, true
}

func (fs *FilerServer) rememberObjectTxn(requestID string, lockPath util.FullPath, resp *filer_pb.ObjectTransactionResponse) {
	if requestID == "" || resp == nil {
		return
	}
	fs.recentObjectTxnsMu.Lock()
	defer fs.recentObjectTxnsMu.Unlock()
	if fs.recentObjectTxns == nil {
		fs.recentObjectTxns = make(map[string]recentObjectTxn)
	}
	// A live record is never evicted early: a replay that misses re-applies the
	// transaction. The sweep is amortized so a hot cache does not scan on every
	// write; between sweeps the map may exceed the cap, still bounded by the
	// insert rate over the TTL.
	now := time.Now()
	if len(fs.recentObjectTxns) >= recentObjectTxnSweepCap {
		if now.After(fs.recentObjectTxnsSweepAt) {
			fs.recentObjectTxnsSweepAt = now.Add(recentObjectTxnSweepPeriod)
			for id, txn := range fs.recentObjectTxns {
				if now.After(txn.expiresAt) {
					delete(fs.recentObjectTxns, id)
				}
			}
		}
		if len(fs.recentObjectTxns) >= recentObjectTxnSweepCap {
			// Full of unexpired records: drop the new one rather than evict
			// an outcome a replay may still need.
			return
		}
	}
	fs.recentObjectTxns[recentObjectTxnKey(requestID, lockPath)] = recentObjectTxn{
		resp:      resp,
		expiresAt: now.Add(recentObjectTxnTTL),
	}
}

var errNoLatestVersionPointer = errors.New("no latest-version pointer")

// latestVersionedConditionEntry resolves the object a conditional write should
// be checked against inside a .versions directory: the entry the latest-version
// pointer names, or nothing when the pointer names a delete marker — a
// tombstone is not a current version. A suspended-versioning write clears the
// pointer and stamps null-version-is-latest instead, which reports not-found so
// the regular path's null object decides. Any other missing pointer
// (errNoLatestVersionPointer), or a pointer to a file that is gone, means the
// metadata cannot answer the question, which reports an error rather than
// guessing at either branch.
func (fs *FilerServer) latestVersionedConditionEntry(ctx context.Context, versionsDir util.FullPath) (*filer.Entry, util.FullPath, error) {
	versionsEntry, err := fs.filer.FindEntry(ctx, versionsDir)
	if err != nil {
		return nil, versionsDir, err
	}
	if versionsEntry == nil {
		return nil, versionsDir, filer_pb.ErrNotFound
	}
	latestName := s3_constants.LatestVersionFileName(versionsEntry.Extended)
	if latestName == "" {
		if string(versionsEntry.Extended[s3_constants.ExtNullVersionIsLatestKey]) == "true" {
			return nil, versionsDir, filer_pb.ErrNotFound
		}
		return nil, versionsDir, fmt.Errorf("%s: %w", versionsDir, errNoLatestVersionPointer)
	}
	latestPath := util.NewFullPath(string(versionsDir), latestName)
	entry, err := fs.filer.FindEntry(ctx, latestPath)
	if err == filer_pb.ErrNotFound {
		return nil, latestPath, fmt.Errorf("latest-version pointer %s names a missing entry", latestPath)
	}
	if err != nil {
		return nil, latestPath, err
	}
	if string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) == "true" {
		return nil, latestPath, nil
	}
	return entry, latestPath, nil
}

// ObjectTransactionBatch applies several object transactions in one round trip,
// each under its own per-path lock and independent of the others. A failed
// transaction (precondition or mutation error) is reported in its own response
// without aborting the rest, matching S3 multi-object semantics where each key
// succeeds or fails on its own.
func (fs *FilerServer) ObjectTransactionBatch(ctx context.Context, req *filer_pb.ObjectTransactionBatchRequest) (*filer_pb.ObjectTransactionBatchResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	resp := &filer_pb.ObjectTransactionBatchResponse{
		Responses: make([]*filer_pb.ObjectTransactionResponse, 0, len(req.Transactions)),
	}
	for _, txn := range req.Transactions {
		// Stop early if the caller went away; the request still holds the
		// unprocessed transactions, so it is retried rather than lost.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if txn == nil {
			resp.Responses = append(resp.Responses, &filer_pb.ObjectTransactionResponse{Error: "nil transaction"})
			continue
		}
		one, err := callAtBucketOwner(fs, ctx, "ObjectTransaction", txn, fs.ObjectTransaction)
		if err != nil {
			// A transport-level error on one transaction is surfaced as that
			// transaction's error; the batch RPC itself still succeeds.
			one = &filer_pb.ObjectTransactionResponse{Error: err.Error()}
		}
		resp.Responses = append(resp.Responses, one)
	}
	return resp, nil
}

// applyStorageDefaultsToEntry enforces the path's storage rule (read-only
// prefixes reject the write) and fills in the rule TTL when the entry carries
// none. The returned option carries the same TTL as the entry, so chunks a
// caller still has to place expire with it.
func (fs *FilerServer) applyStorageDefaultsToEntry(ctx context.Context, entry *filer.Entry) (*operation.StorageOption, error) {
	if entry.Remote != nil {
		entry.TtlSec = 0
	}
	if quotaRule := fs.quotaRuleToPass(ctx, entry); quotaRule != "" {
		ctx = context.WithValue(ctx, pastQuotaKey{}, quotaRule)
	}
	so, err := fs.detectStorageOption(ctx, string(entry.FullPath), "", "", entry.TtlSec, "", "", "", "")
	if err != nil {
		return nil, err
	}
	entry.ApplyStorageTtl(so.TtlSeconds)
	return so, nil
}

// pastQuotaKey carries the rule quota enforcement set, which the write may pass
// where no other rule makes its path read-only.
type pastQuotaKey struct{}

// pastReadOnlyKey marks a write that no read-only rule stops.
type pastReadOnlyKey struct{}

// isDeleteRecord reports whether entry is what a delete in a versioned bucket
// stores: the delete marker in a .versions folder, or that folder, which names
// the latest version that is left. Neither holds data.
func isDeleteRecord(entry *filer.Entry) bool {
	if len(entry.GetChunks()) > 0 || len(entry.Content) > 0 || entry.Remote != nil || len(entry.HardLinkId) > 0 {
		return false
	}
	dir, name := entry.FullPath.DirAndName()
	if entry.IsDirectory() {
		return strings.HasSuffix(name, s3_constants.VersionsFolder)
	}
	return strings.HasSuffix(dir, s3_constants.VersionsFolder) && strings.HasPrefix(name, "v_") &&
		string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) == "true"
}

// quotaRuleToPass is the rule of entry's bucket, when entry is what a delete
// stores, its path is read-only and the bucket has a quota: enforcement sets the
// flag on that rule, and a bucket over quota still takes deletes.
func (fs *FilerServer) quotaRuleToPass(ctx context.Context, entry *filer.Entry) string {
	if !isDeleteRecord(entry) || !fs.filer.FilerConf.MatchStorageRule(string(entry.FullPath)).ReadOnly {
		return ""
	}
	bucket := fs.filer.DetectBucket(entry.FullPath)
	if bucket == "" {
		return ""
	}
	bucketEntry, err := fs.filer.FindEntry(ctx, util.NewFullPath(fs.filer.DirBucketsPath, bucket))
	if err != nil || bucketEntry.Quota <= 0 {
		return ""
	}
	return fs.filer.DirBucketsPath + "/" + bucket + "/"
}

// applyObjectMutation applies a single mutation while the transaction's path
// lock is held. PUT entries are expected to be fully prepared by the caller
// (chunks resolved); mutations here are metadata-scoped. A DELETE of an absent
// entry and a PATCH of an absent entry are no-ops, so transactions are
// idempotent on replay.
func (fs *FilerServer) applyObjectMutation(ctx context.Context, m *filer_pb.ObjectMutation, fromOtherCluster bool, signatures []int32) (func(), error) {
	switch m.Type {
	case filer_pb.ObjectMutation_PUT:
		if m.Entry == nil {
			return nil, fmt.Errorf("PUT requires an entry")
		}
		newEntry := filer.FromPbEntry(m.Directory, m.Entry)
		so, err := fs.applyStorageDefaultsToEntry(ctx, newEntry)
		if err != nil {
			return nil, err
		}
		return nil, fs.filer.CreateEntry(ctx, newEntry, nil, false, fromOtherCluster, signatures, false, so.MaxFileNameLength)

	case filer_pb.ObjectMutation_DELETE:
		fullpath := util.NewFullPath(m.Directory, m.Name)
		if m.KeepRemoteObject {
			ctx = filer.WithKeepRemoteObject(ctx)
		}
		var cleanup func()
		var err error
		if m.IsRecursive && !m.IsDeleteData && len(m.MultipartParts) > 0 {
			cleanup, err = fs.filer.DeleteMultipartUpload(ctx, fullpath, m.MultipartParts, fromOtherCluster, signatures)
		} else {
			err = fs.filer.DeleteEntryMetaAndData(ctx, fullpath, m.IsRecursive, false, m.IsDeleteData, fromOtherCluster, signatures, time.Time{})
		}
		if err != nil && err != filer_pb.ErrNotFound {
			return cleanup, err
		}
		if m.RemoveEmptyParent {
			// A parent that exists only to hold this child (e.g. a .versions/
			// directory losing its last version) is torn down in the same locked
			// transaction. Best-effort: a non-empty or already-removed parent is
			// the expected no-op, and a failed teardown must not fail the
			// already-applied delete. An object stored at the parent's path stays.
			parent, parentErr := fs.filer.FindEntry(ctx, util.FullPath(m.Directory))
			if parentErr == nil && parent.ToProtoEntry().IsVersionsFolder(err == nil) {
				parentErr = fs.filer.DeleteEntryMetaAndData(ctx, util.FullPath(m.Directory), false, false, false, fromOtherCluster, signatures, time.Time{})
			}
			if parentErr != nil && parentErr != filer_pb.ErrNotFound && !errors.Is(parentErr, filer.ErrNonEmptyFolder) {
				glog.V(1).InfofCtx(ctx, "remove empty parent %s: %v", m.Directory, parentErr)
			}
		}
		return cleanup, nil

	case filer_pb.ObjectMutation_PATCH_EXTENDED:
		fullpath := util.NewFullPath(m.Directory, m.Name)
		ctx, oldEntry, unlockLink, err := fs.findEntryLockingLink(ctx, "ObjectTransaction", fullpath)
		if err == filer_pb.ErrNotFound {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		defer unlockLink()
		if fs.linkedOnConflictRefusingStore(ctx, oldEntry) {
			_, err := fs.patchEntryInTransaction(ctx, m, fromOtherCluster, signatures, func(entry *filer.Entry) error {
				if conditionIsSet(m.Condition) && (m.ConditionKey == "" || m.ConditionKey == string(fullpath)) && !writeConditionSatisfied(m.Condition, entry) {
					return filer_pb.ErrPreconditionFailed
				}
				return nil
			})
			return nil, err
		}
		if err := fs.checkPatchWriteOnce(oldEntry, m, fromOtherCluster); err != nil {
			return nil, err
		}
		newEntry := patchedEntry(oldEntry, m)
		fs.filer.StampEntryCommitTsNs(newEntry)
		if err := fs.filer.UpdateEntry(ctx, oldEntry, newEntry, fromOtherCluster); err != nil {
			fs.filer.ReleaseEntryCommitTsNs(newEntry.CommitTsNs)
			return nil, err
		}
		// Emit the metadata event so the update replicates and subscribers see it,
		// matching the UpdateEntry handler.
		fs.filer.NotifyUpdateEvent(ctx, oldEntry, newEntry, true, fromOtherCluster, signatures)
		return nil, nil

	case filer_pb.ObjectMutation_RECOMPUTE_LATEST:
		return fs.applyRecomputeLatest(ctx, m, fromOtherCluster, signatures)

	default:
		return nil, fmt.Errorf("unknown mutation type %v", m.Type)
	}
}

// patchedEntry returns a copy of oldEntry with the PATCH_EXTENDED m applied,
// leaving oldEntry as it was for the metadata notification's diff.
func patchedEntry(oldEntry *filer.Entry, m *filer_pb.ObjectMutation) *filer.Entry {
	newEntry := oldEntry.ShallowClone()
	newEntry.Extended = make(map[string][]byte, len(oldEntry.Extended))
	for k, v := range oldEntry.Extended {
		newEntry.Extended[k] = v
	}
	for k, v := range m.SetExtended {
		newEntry.Extended[k] = v
	}
	for _, k := range m.DeleteExtended {
		delete(newEntry.Extended, k)
	}
	if m.SetContent {
		newEntry.Content = m.Content
		// Keep FileSize consistent with content for files; some stores and
		// tools read the attribute directly. Directories carry no file size.
		if !newEntry.IsDirectory() {
			newEntry.FileSize = uint64(len(m.Content))
		}
	}
	if m.TouchMtime {
		newEntry.Attr.Mtime = time.Now()
	}
	if m.WormEnforcedAtTsNs != 0 {
		newEntry.WORMEnforcedAtTsNs = m.WormEnforcedAtTsNs
	}
	return newEntry
}

// applyRecomputeLatest re-derives the pointer entry (m.Directory/m.Name) from the
// current contents of recompute.scan_dir, under the transaction's lock.
// Normally the caller chooses the last (descending) or first child by name.
// S3 writes may encounter a null marker or mixed timestamp formats.
// A missing pointer entry is a no-op (idempotent on replay).
func (fs *FilerServer) applyRecomputeLatest(ctx context.Context, m *filer_pb.ObjectMutation, fromOtherCluster bool, signatures []int32) (func(), error) {
	rc := m.Recompute
	if rc == nil {
		return nil, fmt.Errorf("RECOMPUTE_LATEST requires recompute parameters")
	}

	pointer, err := fs.filer.FindEntry(ctx, util.NewFullPath(m.Directory, m.Name))
	if err == filer_pb.ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	if rc.OnlyIfCurrentName != "" && string(pointer.Extended[rc.NameToKey]) != rc.OnlyIfCurrentName {
		return nil, nil
	}

	// Capture the pre-update image so the metadata notification carries a correct
	// diff; pointer.Extended is mutated in place below.
	oldPointer := pointer.ShallowClone()
	oldPointer.Extended = make(map[string][]byte, len(pointer.Extended))
	for k, v := range pointer.Extended {
		oldPointer.Extended[k] = v
	}

	if pointer.Extended == nil {
		pointer.Extended = make(map[string][]byte)
	}

	// Remember the prior chosen child so it can be demoted once the pointer moves.
	var priorName string
	if rc.NameToKey != "" {
		priorName = string(pointer.Extended[rc.NameToKey])
	}

	// Only a name-ordered listing can stop at the first eligible child.
	// With an exclusion, the first child may have to be skipped.
	dir := util.FullPath(rc.ScanDir)
	ordered := fs.filer.ListsInNameOrder(dir)
	s3Versions := rc.NameToKey == s3_constants.ExtLatestVersionFileNameKey
	// A legacy write may exclude v_null to work with name-only owners.
	// Unlike a guarded delete it retains and demotes the excluded marker.
	retainMarker := s3Versions && rc.ExcludeName == "v_null" && rc.OnlyIfCurrentName == ""
	limit := int64(math.MaxInt32)
	if ordered && !rc.Descending && rc.ExcludeName == "" {
		limit = 1
	}
	var chosen *filer.Entry
	var chosenID string
	visit := func(entry *filer.Entry) (bool, error) {
		if rc.ExcludeName != "" && entry.Name() == rc.ExcludeName {
			return true, nil
		}
		if s3Versions {
			id := s3lifecycle.VersionIDOfFile(entry.Name(), entry.Extended)
			if id == "" || entry.IsDirectory() {
				return true, nil
			}
			if chosen == nil || s3lifecycle.CompareVersionIds(id, chosenID) < 0 {
				chosen, chosenID = entry, id
			}
			// All raw IDs precede all inverted IDs. The first inverted ID
			// is the newest of its group, even in a mixed history.
			return !ordered || !s3lifecycle.IsInvertedVersionID(id), nil
		}
		if ordered {
			chosen = entry
			return rc.Descending, nil
		}
		// Elasticsearch lists by path hash, so either extreme can be anywhere.
		if chosen == nil || (rc.Descending && entry.Name() > chosen.Name()) ||
			(!rc.Descending && entry.Name() < chosen.Name()) {
			chosen = entry
		}
		return true, nil
	}
	last, err := fs.filer.StreamListDirectoryEntries(ctx, dir, "", false, limit, "", "", "", visit)
	if err != nil {
		return nil, err
	}
	// An inverted write normally needs just one entry. Continue past a
	// legacy prefix or an unrelated child that sorted before the versions.
	if s3Versions && limit == 1 && last != "" && !s3lifecycle.IsInvertedVersionID(chosenID) {
		if _, err := fs.filer.StreamListDirectoryEntries(ctx, dir, last, false, math.MaxInt32, "", "", "", visit); err != nil {
			return nil, err
		}
	}

	// The scan does not find the null version for the one that follows when the
	// latest goes. Its object is stored at the key's own path, and its delete marker
	// has a name that sorts last, whenever it was written. The times are in seconds:
	// at a tie the other version counts, as in the gateway's listings.
	nullIsLatest := false
	if s3Versions && rc.OnlyIfCurrentName != "" {
		object, marker, err := fs.findNullVersion(ctx, dir)
		if err != nil {
			return nil, err
		}
		if marker != nil && marker.Name() != rc.ExcludeName && (chosen == nil || marker.Mtime.Unix() > chosen.Mtime.Unix()) {
			chosen = marker
		}
		if object != nil && (chosen == nil || chosenID == "null" || object.Mtime.Unix() > chosen.Mtime.Unix()) {
			chosen, nullIsLatest = nil, true
		}
	}

	cleared := []string{rc.NameToKey, rc.SizeToKey, rc.MtimeToKey}
	if chosen == nil {
		for pointerKey := range rc.CopyExtended {
			delete(pointer.Extended, pointerKey)
		}
		for _, k := range cleared {
			if k != "" {
				delete(pointer.Extended, k)
			}
		}
		if nullIsLatest {
			pointer.Extended[s3_constants.ExtNullVersionIsLatestKey] = []byte("true")
		}
	} else {
		for pointerKey, sourceKey := range rc.CopyExtended {
			if v, ok := chosen.Extended[sourceKey]; ok {
				pointer.Extended[pointerKey] = v
			} else {
				delete(pointer.Extended, pointerKey)
			}
		}
		if rc.NameToKey != "" {
			pointer.Extended[rc.NameToKey] = []byte(chosen.Name())
		}
		if rc.SizeToKey != "" {
			pointer.Extended[rc.SizeToKey] = []byte(strconv.FormatUint(chosen.FileSize, 10))
		}
		if rc.MtimeToKey != "" {
			pointer.Extended[rc.MtimeToKey] = []byte(strconv.FormatInt(chosen.Mtime.Unix(), 10))
		}
	}

	// Replicate the recomputed pointer to peer filers and subscribers. Without
	// this the latest-version pointer stays in this filer's store only, so other
	// filers never learn the current version and ListObjects undercounts.
	if err := fs.storeAndAnnounce(ctx, oldPointer, pointer, fromOtherCluster, signatures); err != nil {
		return nil, err
	}

	// The chosen child is current, so a demote stamp left from an earlier
	// noncurrent period no longer applies. Best-effort: the pointer already moved.
	pointerPath := util.NewFullPath(m.Directory, m.Name)
	var clearRetry, stampRetry func()
	if chosen != nil && rc.DemoteKey != "" {
		if _, stale := chosen.Extended[rc.DemoteKey]; stale {
			var err error
			if clearRetry, err = fs.setDemoteStamp(ctx, pointerPath, rc, chosen.Name(), nil, chosen.Name(), fromOtherCluster, signatures); err != nil {
				if pendingChangesOf(ctx) != nil {
					return nil, err
				}
				glog.WarningfCtx(ctx, "recompute %s: clear %s on %s: %v", m.Name, rc.DemoteKey, chosen.Name(), err)
			}
		}
	}

	// Stamp the displaced prior child (e.g. NoncurrentSinceNs for lifecycle),
	// unless it is the excluded one this transaction is about to delete.
	newName := ""
	if chosen != nil {
		newName = chosen.Name()
	}
	var stampErr error
	if rc.DemoteKey != "" && s3_constants.IsValidPathSegment(priorName) && priorName != newName && (priorName != rc.ExcludeName || retainMarker) {
		stampRetry, stampErr = fs.setDemoteStamp(ctx, pointerPath, rc, priorName, rc.DemoteValue, newName, fromOtherCluster, signatures)
	}

	if clearRetry == nil && stampRetry == nil {
		return nil, stampErr
	}
	return func() {
		for _, retry := range []func(){clearRetry, stampRetry} {
			if retry != nil {
				retry()
			}
		}
	}, stampErr
}

// findNullVersion returns the null version of the key whose versions are in
// versionsDir: the object stored at the key's own path, or else the delete marker
// that a delete in a suspended bucket leaves among the versions. Both are nil for a
// key without one.
func (fs *FilerServer) findNullVersion(ctx context.Context, versionsDir util.FullPath) (object, marker *filer.Entry, err error) {
	key, found := strings.CutSuffix(string(versionsDir), s3_constants.VersionsFolder)
	if !found {
		return nil, nil, nil
	}
	object, err = fs.filer.FindEntryWithoutRemoteFetch(ctx, util.FullPath(strings.TrimSuffix(key, "/")))
	if err == nil {
		// A directory stores the object of the key "dir", that of the key "dir/", or none.
		if entry := object.ToProtoEntry(); !entry.IsDirectory || entry.IsDirectoryKeyObject() && entry.IsPrefixObject() != strings.HasSuffix(key, "/") {
			return object, nil, nil
		}
	} else if !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil, err
	}
	marker, err = fs.filer.FindEntryWithoutRemoteFetch(ctx, versionsDir.Child("v_null"))
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			err = nil
		}
		return nil, nil, err
	}
	if s3lifecycle.VersionIDOfFile(marker.Name(), marker.Extended) == "" {
		return nil, nil, nil
	}
	return nil, marker, nil
}

// tryLockEntry takes the entry lock that writers of path hold, only if it is
// free: a caller already holding other entry locks could deadlock waiting.
func (fs *FilerServer) tryLockEntry(intention string, path util.FullPath) (unlock func(), acquired bool) {
	lt := fs.entryLockTable
	if lt == nil {
		return func() {}, true
	}
	lock, acquired := lt.TryAcquireLock(intention, path, util.ExclusiveLock)
	if !acquired {
		return nil, false
	}
	return func() { lt.ReleaseLock(path, lock) }, true
}

// setDemoteStamp sets rc.DemoteKey on a version to value, or removes it when
// value is nil, under the version's entry lock so a concurrent writer of that
// version is not overwritten. The transaction's locks are held here, so the lock
// is only tried; when a writer holds it, the returned func waits for it after
// the transaction unlocks and applies the change while the pointer still names
// latest, the version this transaction made current, keeping a newer stamp from
// a later demotion. Once the pointer has moved on, it only drops a stamp older
// than this transaction, which predates the version's latest move; lifecycle
// then ages the version from its successor.
func (fs *FilerServer) setDemoteStamp(ctx context.Context, pointerPath util.FullPath, rc *filer_pb.Recompute, name string, value []byte, latest string, fromOtherCluster bool, signatures []int32) (retry func(), err error) {
	path := util.NewFullPath(rc.ScanDir, name)
	pending := pendingChangesOf(ctx)
	if unlock, acquired := fs.tryLockEntry("RecomputeLatest", path); acquired {
		if pending != nil {
			pending.unlocks = append(pending.unlocks, unlock)
		} else {
			defer unlock()
		}
		return nil, fs.patchDemoteStamp(ctx, path, rc.DemoteKey, value, fromOtherCluster, signatures)
	}
	if pending != nil {
		ctx = pending.ctx
	}
	glog.V(1).InfofCtx(ctx, "recompute %s: %s is being written, update %s after unlock", pointerPath, path, rc.DemoteKey)
	return func() {
		lock := fs.entryLockTable.AcquireLock("RecomputeLatest", path, util.ExclusiveLock)
		defer fs.entryLockTable.ReleaseLock(path, lock)
		pointer, err := fs.filer.FindEntry(ctx, pointerPath)
		if err != nil {
			return
		}
		entry, err := fs.filer.FindEntry(ctx, path)
		if err != nil {
			return
		}
		if string(pointer.Extended[rc.NameToKey]) != latest {
			if !demoteStampBefore(entry.Extended[rc.DemoteKey], rc.DemoteValue) {
				return
			}
			value = nil
		} else if value != nil && demoteStampBefore(value, entry.Extended[rc.DemoteKey]) {
			return
		}
		if err := fs.patchDemoteStamp(ctx, path, rc.DemoteKey, value, fromOtherCluster, signatures); err != nil {
			glog.WarningfCtx(ctx, "recompute %s: update %s on %s: %v", pointerPath, rc.DemoteKey, path, err)
		}
	}, nil
}

// demoteStampBefore reports whether stamp is an earlier decimal timestamp than ref.
func demoteStampBefore(stamp, ref []byte) bool {
	s, err := strconv.ParseInt(string(stamp), 10, 64)
	if err != nil {
		return false
	}
	r, err := strconv.ParseInt(string(ref), 10, 64)
	return err == nil && s < r
}

func (fs *FilerServer) patchDemoteStamp(ctx context.Context, path util.FullPath, key string, value []byte, fromOtherCluster bool, signatures []int32) error {
	entry, err := fs.filer.FindEntry(ctx, path)
	if err == filer_pb.ErrNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	patch := &filer_pb.ObjectMutation{SetExtended: map[string][]byte{key: value}}
	if value == nil {
		if _, ok := entry.Extended[key]; !ok {
			return nil
		}
		patch = &filer_pb.ObjectMutation{DeleteExtended: []string{key}}
	}
	return fs.storeAndAnnounce(ctx, entry, patchedEntry(entry, patch), fromOtherCluster, signatures)
}

// storeAndAnnounce stores updated in the place of entry and logs the event, which waits
// for the commit if ctx has pendingChanges.
func (fs *FilerServer) storeAndAnnounce(ctx context.Context, entry, updated *filer.Entry, fromOtherCluster bool, signatures []int32) error {
	pending := pendingChangesOf(ctx)
	if pending != nil && len(entry.HardLinkId) > 0 {
		return errNotAtOnce // the record of its names has a lock of its own
	}
	fs.filer.StampEntryCommitTsNs(updated)
	if err := fs.filer.UpdateEntry(ctx, entry, updated, fromOtherCluster); err != nil {
		fs.filer.ReleaseEntryCommitTsNs(updated.CommitTsNs)
		return err
	}
	if pending != nil {
		pending.updates = append(pending.updates, [2]*filer.Entry{entry, updated})
		return nil
	}
	fs.filer.NotifyUpdateEvent(ctx, entry, updated, false, fromOtherCluster, signatures)
	return nil
}

func (fs *FilerServer) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if req.Entry == nil {
		return nil, status.Error(codes.InvalidArgument, "an entry is required")
	}

	glog.V(4).InfofCtx(ctx, "UpdateEntry %s/%s", req.Directory, req.Entry.Name)
	if len(req.Entry.HardLinkId) > 0 {
		glog.V(4).InfofCtx(ctx, "UpdateEntry %s/%s with HardLinkId %x counter=%d", req.Directory, req.Entry.Name, req.Entry.HardLinkId, req.Entry.HardLinkCounter)
	}

	fullpath := util.Join(req.Directory, req.Entry.Name)
	if req.LockName != "" || req.LockToken != "" {
		return fs.updateEntryUnderLock(ctx, req, fullpath)
	}

	// A conditional or preconditioned update is a read-then-write that the
	// per-path lock below only makes atomic on this filer. Route it to the
	// entry's ring owner so one filer's lock arbitrates every writer
	// cluster-wide; is_moved bounds this to one hop.
	// Others stay local, unless linkablesAtOwner has them go.
	routed := conditionIsSet(req.Condition) || len(req.ExpectedExtended) > 0
	apply := func(ctx context.Context) (*filer_pb.UpdateEntryResponse, error) {
		return fs.updateEntry(ctx, req, fullpath, func(ctx context.Context, fullpath string, existing *filer.Entry, entry *filer_pb.Entry) (chunks, garbage []*filer_pb.FileChunk, err error) {
			return fs.cleanupChunks(ctx, fullpath, existing, existing, entry, "")
		})
	}
	if !routed && !req.IsMoved {
		resp, err := apply(fs.linkablesAtOwner(ctx, util.FullPath(fullpath), filer_pb.SeaweedFiler_UpdateEntry_FullMethodName))
		if !errors.Is(err, filer.ErrReplacesLinkable) {
			return resp, lockRefusalStatus(err)
		}
	}
	if !req.IsMoved {
		var ownerResp *filer_pb.UpdateEntryResponse
		key := entryRouteKey(util.FullPath(fullpath))
		sendCtx, answered := ctx, func(error) {}
		if !routed {
			sendCtx, answered = context.WithoutCancel(ctx), fs.noteSentWrite(util.FullPath(fullpath))
		}
		handled, forwardErr := fs.forwardToWriteOwner(sendCtx, key, func(owner pb.ServerAddress) error {
			glog.V(2).InfofCtx(ctx, "UpdateEntry %s: forwarding to owner %s", fullpath, owner)
			req.IsMoved = true
			return fs.callWriteOwner(sendCtx, false, key, owner, func(client filer_pb.SeaweedFilerClient) error {
				forwarded, e := client.UpdateEntry(fs.withCallerAuthContext(sendCtx), req)
				if e != nil {
					return e
				}
				fs.awaitOwnerEvents(ctx, owner, forwardedWriteTsNs(forwarded.GetMetadataEvent(), forwarded.GetLogTsNs()))
				ownerResp = forwarded
				return nil
			})
		})
		answered(forwardErr)
		if handled {
			if forwardErr != nil {
				return &filer_pb.UpdateEntryResponse{}, forwardErr
			}
			return ownerResp, nil
		}
	} else if err := fs.checkForwardedWrite(ctx, entryRouteKey(util.FullPath(fullpath))); err != nil {
		return &filer_pb.UpdateEntryResponse{}, err
	}

	resp, err := apply(ctx)
	return resp, lockRefusalStatus(err)
}

func (fs *FilerServer) updateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest, fullpath string,
	prepareChunks func(context.Context, string, *filer.Entry, *filer_pb.Entry) (chunks, garbage []*filer_pb.FileChunk, err error),
) (*filer_pb.UpdateEntryResponse, error) {
	// Serialize concurrent mutations to the same path on this filer. A rename
	// of a directory above it moves each child as it listed it: the update
	// waits for the rename and then finds the path gone, or lands before it.
	lockPath := util.FullPath(fullpath)
	unlock, _, err := fs.lockEntryWrite("UpdateEntry", lockPath)
	if err != nil {
		return &filer_pb.UpdateEntryResponse{}, err
	}
	defer unlock()
	ctx, unlockLink, err := fs.lockWrittenLink(ctx, "UpdateEntry", req.Entry.HardLinkId, lockPath)
	if err != nil {
		return &filer_pb.UpdateEntryResponse{}, err
	}
	defer unlockLink()

	// Fence stamped under the lock: the no-change path below returns no event,
	// but the acknowledged state still reflects everything at or below this.
	logTsNs := fs.filer.LogFenceTsNs()

	transactional := fs.filer.RefusesConflictingCommits(ctx, lockPath)
	var entry *filer.Entry
	var observed *filer_pb.WriteCondition_Clause
	var refusal error
	held, releaseReplaced := ctx, func() {}
	defer func() { releaseReplaced() }()
	imported := false
	findEntry := func(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
		found, err := fs.filer.FindEntryWithoutRemoteFetch(ctx, p)
		if errors.Is(err, filer_pb.ErrNotFound) {
			found, err = fs.filer.FindEntry(ctx, p)
			imported = err == nil
		}
		return found, err
	}
	read := func(ctx context.Context) error {
		var err error
		refusal = nil
		entry, err = findEntry(ctx, lockPath)
		if err == nil && !transactional {
			// Another filer may be writing the hard-linked file: the update is
			// checked against what it leaves, and made from that.
			if held, entry, releaseReplaced, err = fs.filer.HoldLinkOfName(ctx, lockPath, entry); err != nil {
				return status.Errorf(codes.Unavailable, "UpdateEntry %s: %v", fullpath, err)
			}
			if entry == nil {
				err = filer_pb.ErrNotFound
			}
		}
		// Only the initial lookup may import remote metadata. A rename can
		// retain the old remote object after removing its filer entry.
		findEntry = fs.filer.FindEntryWithoutRemoteFetch
		if err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) {
				// A TTL lookup can remove the entry. Commit that removal.
				refusal = status.Errorf(codes.NotFound, "not found %s: %v", fullpath, err)
				return nil
			}
			return fmt.Errorf("not found %s: %w", fullpath, err)
		}
		if refusal = validateUpdateEntryPreconditions(entry, req.ExpectedExtended); refusal != nil {
			return nil
		}
		if refusal = scopeEntryEqualRefusal(ctx, req.Condition, entry.Extended); refusal != nil {
			return nil
		}
		if conditionIsSet(req.Condition) && !writeConditionSatisfied(req.Condition, entry) {
			glog.V(3).InfofCtx(ctx, "UpdateEntry %s: precondition failed", fullpath)
			refusal = status.Errorf(codes.FailedPrecondition, "precondition failed: %s", fullpath)
			return nil
		}
		if observed != nil && !clauseSatisfied(observed, entry) {
			refusal = status.Errorf(codes.FailedPrecondition, "entry changed during update: %s", fullpath)
		}
		if refusal == nil && !req.IsFromOtherCluster {
			if refusal, err = fs.refuseSecondHardLink(ctx, fullpath, entry, req.Entry); err != nil {
				return err
			}
		}
		if transactional && observed == nil {
			observed = &filer_pb.WriteCondition_Clause{
				Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
				ExpectedEntry: proto.Clone(entry.ToProtoEntry()).(*filer_pb.Entry),
			}
		}
		return nil
	}

	// Finish the lookup (including any expiry removal) before doing volume
	// I/O. Fetching or uploading manifests can outlast a FoundationDB transaction.
	// Without any, the transaction that has read the entry goes on to store it.
	var begun context.Context
	rollback := func() {
		if begun != nil {
			fs.filer.RollbackTransaction(begun)
			begun = nil
		}
	}
	defer func() { rollback() }()
	if transactional && fs.storesAtOnce(ctx, req.Entry, lockPath) {
		if begun, err = fs.filer.BeginTransaction(ctx); err == nil {
			err = read(begun)
		}
		if err != nil && !errors.Is(err, filer.ErrTransactionConflict) {
			return &filer_pb.UpdateEntryResponse{}, err
		}
		if err != nil || refusal == nil && !replacedAtOnce(entry) {
			rollback()
			observed = nil
		}
	}
	if begun == nil || refusal != nil {
		lookedUp := begun
		begun = nil // continueEntryTransaction ends it
		_, err := fs.continueEntryTransaction(ctx, lookedUp, lockPath, func(ctx context.Context) error {
			if lookedUp != nil { // what it was refused for holds if this commits
				lookedUp = nil
				return nil
			}
			return read(ctx)
		})
		if err != nil {
			return &filer_pb.UpdateEntryResponse{}, err
		}
	}
	ctx = held
	if refusal != nil {
		return &filer_pb.UpdateEntryResponse{}, refusal
	}
	if err := fs.checkScopeWorm(ctx, string(lockPath)); err != nil {
		return &filer_pb.UpdateEntryResponse{}, err
	}
	if err := fs.checkUpdateWriteOnce(entry, req); err != nil {
		return &filer_pb.UpdateEntryResponse{}, err
	}

	if err := checkScopeHardLinkWrite(ctx, entry, req.Entry); err != nil {
		return &filer_pb.UpdateEntryResponse{}, err
	}
	// filer.sync makes a file another name of a linked one, a mount only gives a file its first link
	if link := req.Entry.HardLinkId; len(link) > 0 && req.IsFromOtherCluster && req.Entry.HardLinkCounter > 1 && !bytes.Equal(link, entry.HardLinkId) {
		if ok, linkErr := fs.filer.CanAddLink(ctx, lockPath, link, false); linkErr != nil {
			return &filer_pb.UpdateEntryResponse{}, fmt.Errorf("UpdateEntry %s: %w", fullpath, linkErr)
		} else if !ok {
			return &filer_pb.UpdateEntryResponse{}, status.Errorf(codes.PermissionDenied, "%s: the linked file is not in this bucket", fullpath)
		}
	}
	manifests := fs.newScopeManifestReader()
	if err := checkScopeRetainedData(ctx, string(lockPath), entry, req.Entry, req.GetChunkAuth(), false, manifests); err != nil {
		return &filer_pb.UpdateEntryResponse{}, err
	}
	if isPathScoped(ctx) {
		kept := filer.FromPbEntry(req.Directory, req.Entry)
		if err := fs.keepGatewayAttributes(ctx, entry, kept); err != nil {
			return &filer_pb.UpdateEntryResponse{}, err
		}
		req.Entry.Extended, req.Entry.Quota, req.Entry.Content = kept.Extended, kept.Quota, kept.Content
	}

	prepared := entry
	chunks, garbage, err := prepareChunks(ctx, fullpath, prepared, req.Entry)
	if err != nil {
		return &filer_pb.UpdateEntryResponse{}, fmt.Errorf("UpdateEntry cleanupChunks %s: %w", fullpath, err)
	}
	if err := filer.CheckLinkableRefused(ctx, entry, chunks); err != nil {
		fs.filer.DeleteChunksNotRecursive(filer.DoMinusChunks(chunks, slices.Concat(req.Entry.GetChunks(), entry.GetChunks())))
		return &filer_pb.UpdateEntryResponse{}, err
	}

	var newEntry *filer.Entry
	var stamp int64
	var unchanged bool
	runs := 0
	uncertain, err := fs.continueEntryTransaction(ctx, begun, lockPath, func(ctx context.Context) error {
		if runs++; runs > 1 {
			fs.filer.NoteLinkConflict(req.Entry.HardLinkId)
		}
		fs.filer.ReleaseEntryCommitTsNs(stamp)
		stamp = 0
		justRead := begun != nil
		begun = nil // continueEntryTransaction ends it
		if transactional && !justRead {
			// A writer may have retired chunks while we prepared or retried.
			// The prepared update and garbage list are valid only for this snapshot.
			if err := read(ctx); err != nil || refusal != nil {
				return err
			}
		}
		if err := fs.checkScopeWorm(ctx, string(lockPath)); err != nil {
			return err
		}
		if err := checkScopeRetainedData(ctx, string(lockPath), entry, req.Entry, req.GetChunkAuth(), false, manifests); err != nil {
			return err
		}
		newEntry = filer.FromPbEntry(req.Directory, req.Entry)
		newEntry.Chunks = chunks
		// Remote storage manages expiry for remote entries.
		if newEntry.Remote != nil {
			newEntry.TtlSec = 0
		}
		if unchanged = filer.EqualEntry(entry, newEntry); unchanged {
			return nil
		}
		stamp = fs.filer.StampEntryCommitTsNs(newEntry)
		// A link's record is stored before its name. The root, and a remote object whose
		// import failed, may not be stored yet.
		if len(entry.HardLinkId) == 0 && len(newEntry.HardLinkId) == 0 && lockPath != "/" && !imported {
			ctx = filer.WithUpdateOnly(ctx)
		}
		return fs.filer.UpdateEntry(ctx, entry, newEntry, req.IsFromOtherCluster)
	})
	if err == nil {
		err = refusal
	}
	if errors.Is(err, filer_pb.ErrNotFound) {
		err = status.Errorf(codes.NotFound, "not found %s: %v", fullpath, err)
	}
	if err != nil {
		// A commit with unknown outcome may already reference these manifests.
		// Those kept from the stored entry are still its own.
		if !uncertain || stamp == 0 {
			fs.filer.DeleteChunksNotRecursive(filer.DoMinusChunks(chunks, slices.Concat(req.Entry.GetChunks(), prepared.GetChunks())))
		}
		fs.filer.ReleaseEntryCommitTsNs(stamp)
		glog.V(3).InfofCtx(ctx, "UpdateEntry %s: %v", fullpath, err)
		return &filer_pb.UpdateEntryResponse{}, err
	}

	resp := &filer_pb.UpdateEntryResponse{LogTsNs: logTsNs, LogSignature: fs.filer.Signature}
	if unchanged {
		return resp, nil
	}

	// an update that is not the same hard link as entry dropped entry's
	// link; the file's other names still read entry's chunks
	garbage = fs.filer.KeepHardLinkedChunks(ctx, entry, newEntry, garbage)
	fs.filer.DeleteReplacedChunks(newEntry.FullPath, garbage)

	ctx, eventSink := filer.WithMetadataEventSink(ctx)
	if transactional {
		fs.filer.NoteRemovedPrefixObject(entry, newEntry, req.IsFromOtherCluster)
	}
	fs.filer.NotifyUpdateEvent(ctx, entry, newEntry, true, req.IsFromOtherCluster, req.Signatures)
	resp.MetadataEvent = eventSink.Last()
	if transactional {
		if err := fs.filer.DeleteRemovedPrefixObject(ctx, entry, newEntry, req.IsFromOtherCluster); err != nil {
			return &filer_pb.UpdateEntryResponse{}, err
		}
	}

	return resp, nil
}

// storesAtOnce reports whether entry, which is to be stored at path, needs no volume to be
// read or written first, as far as it tells itself, and no lookup but that of path. Under a
// write-once rule the owner of the bucket is asked, which can take a while.
func (fs *FilerServer) storesAtOnce(ctx context.Context, entry *filer_pb.Entry, path util.FullPath) bool {
	chunks := entry.GetChunks()
	_, writeOnce := fs.filer.FilerConf.Snapshot().WormFrom(string(path))
	return !writeOnce && len(chunks) < filer.SmallChunkManifestBatch && !filer.HasChunkManifest(chunks) &&
		!entry.IsDirectory && len(entry.HardLinkId) == 0 && !isPathScoped(ctx) && !fs.filer.IsUnderRemoteMount(path)
}

// replacedAtOnce is storesAtOnce for the stored entry that is replaced, if any.
func replacedAtOnce(stored *filer.Entry) bool {
	return stored == nil || !filer.HasChunkManifest(stored.GetChunks()) && len(stored.HardLinkId) == 0
}

// entryUpdateAttempts bounds how often an entry update, a routed create or a
// conditional delete runs its transaction while the store refuses the commit
// for a concurrent write to the entry.
const entryUpdateAttempts = filer.ConflictAttempts

// runEntryTransaction retries known conflicts on capable stores and calls
// attempt directly elsewhere. On error, uncertain is true if writes from
// attempt may be visible, so the caller must retain chunks they could reference.
func (fs *FilerServer) runEntryTransaction(ctx context.Context, path util.FullPath, attempt func(context.Context) error) (uncertain bool, err error) {
	return fs.continueEntryTransaction(ctx, nil, path, attempt)
}

// continueEntryTransaction is runEntryTransaction, but the first attempt goes on with
// begun, a transaction begun under ctx, unless that is nil.
func (fs *FilerServer) continueEntryTransaction(ctx, begun context.Context, path util.FullPath, attempt func(context.Context) error) (uncertain bool, err error) {
	if !fs.filer.RefusesConflictingCommits(ctx, path) {
		err := attempt(ctx)
		return err != nil, err
	}
	for n := 1; ; n++ {
		txCtx := begun
		if begun = nil; txCtx == nil {
			if txCtx, err = fs.filer.BeginTransaction(ctx); err != nil {
				return false, err
			}
		}
		committedMaybe := false
		if err = attempt(txCtx); err == nil {
			if err = fs.filer.CommitTransaction(txCtx); err == nil {
				return false, nil
			}
			committedMaybe = !errors.Is(err, filer.ErrTransactionConflict)
			err = fmt.Errorf("%s commit error: %w", path, err)
		}
		fs.filer.RollbackTransaction(txCtx)
		// A store may refuse a conflicting write as it is made, not at the commit.
		if !errors.Is(err, filer.ErrTransactionConflict) || n == entryUpdateAttempts {
			return committedMaybe, err
		}
		glog.V(0).InfofCtx(ctx, "update %s: running it again (%d of %d) after a concurrent write: %v", path, n+1, entryUpdateAttempts, err)
		filer.WaitAfterConflict(n)
	}
}

// refuseSecondHardLink refuses an update that gives a name which already
// holds a hard link another link id, one no file has yet.
//
// A client that links a file gives the file's name a link id first, a new one
// when the entry it read had none. Two clients that both read the entry
// before either wrote each bring an id of their own. Taken, the second would
// move the name to its id: the name the first client makes next would be
// alone on the first id, the second client's alone with the old name on the
// other, and the same chunks would belong to two files, each deleting them
// under the other when its last name goes. Refused, the client reads the
// entry again and links under the id the file has.
//
// An id that has a record belongs to a file already: writing it over a name
// of another file replaces that name, as before. A replicated update is not
// refused: the other cluster's link ids never get records here.
func (fs *FilerServer) refuseSecondHardLink(ctx context.Context, fullpath string, stored *filer.Entry, requested *filer_pb.Entry) (refusal, err error) {
	if len(stored.HardLinkId) == 0 || len(requested.GetHardLinkId()) == 0 || bytes.Equal(stored.HardLinkId, requested.GetHardLinkId()) {
		return nil, nil
	}
	if _, err := fs.filer.Store.KvGet(ctx, requested.GetHardLinkId()); !errors.Is(err, filer.ErrKvNotFound) {
		if err != nil {
			return nil, fmt.Errorf("read hard link %x of %s: %w", requested.GetHardLinkId(), fullpath, err)
		}
		return nil, nil
	}
	glog.V(1).InfofCtx(ctx, "UpdateEntry %s: is hard link %x already, not given %x", fullpath, stored.HardLinkId, requested.GetHardLinkId())
	return status.Errorf(codes.FailedPrecondition, "already a hard link: %s", fullpath), nil
}

// linkedOnConflictRefusingStore reports whether a write made from entry has to
// read it again in the transaction that stores it: the file has other names,
// which other filers write, and the filers share no lock (HoldLink).
func (fs *FilerServer) linkedOnConflictRefusingStore(ctx context.Context, entry *filer.Entry) bool {
	return len(entry.HardLinkId) > 0 && fs.filer.RefusesConflictingCommits(ctx, entry.FullPath)
}

func validateUpdateEntryPreconditions(entry *filer.Entry, expectedExtended map[string][]byte) error {
	if len(expectedExtended) == 0 {
		return nil
	}

	for key, expectedValue := range expectedExtended {
		var actualValue []byte
		var ok bool
		if entry != nil {
			actualValue, ok = entry.Extended[key]
		}
		if ok {
			if !bytes.Equal(actualValue, expectedValue) {
				return status.Errorf(codes.FailedPrecondition, "extended attribute %q changed", key)
			}
			continue
		}
		if len(expectedValue) > 0 {
			return status.Errorf(codes.FailedPrecondition, "extended attribute %q changed", key)
		}
	}

	return nil
}

// cleanupChunks compacts newEntry's chunks and folds them into
// manifests. garbage holds the chunks it drops and those of existingEntry the
// new list no longer holds. replaced is the entry the commit replaces, read
// under the path lock: the new list keeps its manifests whose chunks it lists
// flat (filer.ReuseStoredManifests). A create passes it with no existingEntry,
// since filer.CreateEntry deletes the replaced entry's chunks itself. For a
// keep-only scope it runs after the retained-data check, so the manifests a
// scoped commit stores are ones the filer wrote.
func (fs *FilerServer) cleanupChunks(ctx context.Context, fullpath string, existingEntry, replaced *filer.Entry, newEntry *filer_pb.Entry, expectedCollection string) (chunks, garbage []*filer_pb.FileChunk, err error) {

	// files with manifest chunks are usually large and append only, skip calculating covered chunks
	manifestChunks, nonManifestChunks := filer.SeparateManifestChunks(newEntry.GetChunks())

	chunks, coveredChunks, err := filer.CompactFileChunks(ctx, fs.lookupFileId, nonManifestChunks)
	if err != nil {
		return newEntry.GetChunks(), nil, fmt.Errorf("CompactFileChunks: %w", err)
	}

	var reused []*filer_pb.FileChunk
	if mayReuseManifests(replaced, newEntry) {
		reused, chunks = filer.ReuseStoredManifests(ctx, fs.lookupFileId, replaced.GetChunks(), manifestChunks, chunks)
		manifestChunks = append(manifestChunks, reused...)
	}

	// remove old chunks if not included in the new ones
	if existingEntry != nil {
		garbage, err = filer.MinusChunks(ctx, fs.lookupFileId, existingEntry.GetChunks(), slices.Concat(reused, newEntry.GetChunks()), fs.filer.MasterClient)
		if err != nil {
			return newEntry.GetChunks(), nil, fmt.Errorf("MinusChunks: %w", err)
		}
	}
	garbage = append(garbage, coveredChunks...)

	if newEntry.Attributes != nil || expectedCollection != "" {
		so, detectErr := fs.detectStorageOption(ctx, fullpath,
			"",
			"",
			newEntry.GetAttributes().GetTtlSec(),
			"",
			"",
			"",
			"",
		)
		// The rule can change after data assignment or while waiting on the path lock.
		if expectedCollection != "" {
			if detectErr != nil {
				return nil, nil, detectErr
			}
			if so.Collection != expectedCollection {
				return nil, nil, fmt.Errorf("%w: storage collection changed", filer_pb.ErrPreconditionFailed)
			}
		}
		// A read-only path has no storage option to fold into. A flat list,
		// like a failed fold, is still a correct entry, and the store rejects
		// it by name if it cannot hold one this size.
		if newEntry.Attributes != nil && detectErr == nil {
			if filer.SyncWrite(ctx) {
				so.Fsync = true
			}
			folded, manifestErr := filer.MaybeManifestize(fs.saveAsChunk(ctx, so, filer.HasCipherKey(chunks)), fs.filer.DeleteChunksNotRecursive, chunks)
			if manifestErr != nil {
				glog.V(0).InfofCtx(ctx, "MaybeManifestize %s: %v", fullpath, manifestErr)
			}
			chunks = folded
		}
	}

	chunks = append(manifestChunks, chunks...)

	return
}

// mayReuseManifests reports whether a commit may keep replaced's manifests. A
// hard link's chunks belong to all of its names.
func mayReuseManifests(replaced *filer.Entry, newEntry *filer_pb.Entry) bool {
	return replaced != nil &&
		len(replaced.HardLinkId) == 0 && len(newEntry.GetHardLinkId()) == 0 &&
		filer.HasChunkManifest(replaced.GetChunks())
}

// appendConditionRefused is an append that must_exist or expected_inode
// refused before anything was stored.
type appendConditionRefused struct{ st *status.Status }

func (e *appendConditionRefused) Error() string { return e.st.Message() }

// AppendToEntry appends chunks at the entry's end. With must_exist,
// expected_inode or expected_offset set, NotFound, FailedPrecondition and
// OutOfRange mean a refused condition and nothing else, so the caller can tell
// "not placed" from an error whose outcome it does not know: any other error
// that carries one of them is reported as Aborted.
func (fs *FilerServer) AppendToEntry(ctx context.Context, req *filer_pb.AppendToEntryRequest) (*filer_pb.AppendToEntryResponse, error) {
	req.Directory = cleanFolder(req.Directory)
	fullpath := util.NewFullPath(req.Directory, req.EntryName)
	key := entryRouteKey(fullpath)
	conditions := req.GetMustExist() || req.GetExpectedInode() != 0 || req.ExpectedOffset != nil
	if len(req.GetChunks()) > 0 && len(req.GetResendChunks()) > 0 {
		return nil, status.Error(codes.InvalidArgument, "an append is sent with chunks or resend_chunks, not both")
	}
	moved := req.IsMoved
	if moved {
		if err := fs.checkForwardedWrite(ctx, key); err != nil {
			return nil, err
		}
	} else if resp, handled, err := fs.forwardAppendToEntry(ctx, req, fullpath); handled {
		return resp, err
	}
	resp, err := fs.appendToEntry(ctx, req, key)
	if filer_pb.IsNotWriteOwner(err) && !moved {
		if ownerResp, handled, forwardErr := fs.forwardAppendToEntry(ctx, req, fullpath); handled {
			return ownerResp, forwardErr
		}
		resp, err = fs.appendToEntry(ctx, req, key)
	}
	if err == nil {
		resp.ConditionsChecked, resp.LogSignature = conditions, fs.filer.Signature
		return resp, nil
	}
	var refused *appendConditionRefused
	if errors.As(err, &refused) {
		return nil, refused.st.Err()
	}
	if conditions {
		return nil, appendOutcomeUnknown(req, err)
	}
	return resp, err
}

// checkAppendConditionsHere checks an append's conditions and WORM retention on
// this filer's copy before it goes to an owner on another store: a delete,
// replacement or retained file acknowledged here may not have reached the
// owner yet.
func (fs *FilerServer) checkAppendConditionsHere(ctx context.Context, req *filer_pb.AppendToEntryRequest, fullpath util.FullPath) error {
	if err := fs.checkScopeWorm(ctx, string(fullpath)); err != nil {
		return err
	}
	if !req.GetMustExist() && req.GetExpectedInode() == 0 {
		return nil
	}
	entry, findErr := fs.filer.FindEntry(ctx, fullpath)
	if refused := appendConditionRefusal(req, fullpath, entry, findErr); refused != nil {
		return refused.st.Err()
	}
	if findErr != nil && findErr != filer_pb.ErrNotFound {
		return appendOutcomeUnknown(req, findErr)
	}
	return nil
}

// appendOutcomeUnknown reports an error of a conditional append that carries a
// refused condition's code as Aborted.
func appendOutcomeUnknown(req *filer_pb.AppendToEntryRequest, err error) error {
	if c := status.Code(err); c == codes.NotFound || c == codes.FailedPrecondition || c == codes.OutOfRange {
		return status.Errorf(codes.Aborted, "append to %s/%s: %v", req.GetDirectory(), req.GetEntryName(), err)
	}
	return err
}

func (fs *FilerServer) appendToEntry(ctx context.Context, req *filer_pb.AppendToEntryRequest, key string) (*filer_pb.AppendToEntryResponse, error) {

	glog.V(4).InfofCtx(ctx, "AppendToEntry %s/%s", req.GetDirectory(), req.GetEntryName())
	fullpath := util.NewFullPath(req.Directory, req.EntryName)

	lockClient := fs.newLockClient()
	lock := lockClient.NewBlockingLongLivedLock(string(fullpath), string(fs.option.Host), 0)
	if lock == nil {
		// As when the host of the filer that grants it is gone, and the masters
		// have not noticed yet. Nothing is stored: the caller may send it again.
		return nil, filer_pb.LockUnsettledError("failed to acquire lock for %s; retry the request", fullpath)
	}
	defer lock.Stop()
	generation := lock.Generation()

	// The cluster lock serializes appenders across filers; the path lock makes
	// this read-modify-write atomic against conditional updates and deletes on
	// the owner filer, and its ancestors' against a rename of a directory above.
	unlock, _, err := fs.lockEntryCreate(ctx, "AppendToEntry", fullpath)
	if err != nil {
		return nil, err
	}
	defer unlock()
	// The ring may have moved the entry while this filer waited for the locks:
	// its new owner may have extended it since on a store of its own, and takes
	// the conditional updates of it from now on.
	if fs.appendsAtOwner(fullpath) {
		return nil, notWriteOwnerError(key, fs.writeOwner(key))
	}

	size := appendSize(req.GetChunks()) + appendSize(req.GetResendChunks())
	for n := 1; ; n++ {
		resp, err := fs.appendToLockedEntry(ctx, req, size, fullpath, lock, generation)
		if !errors.Is(err, errAppendedEntryChanged) || n == entryUpdateAttempts {
			return resp, err
		}
	}
}

// errAppendedEntryChanged is an append that stored nothing: another filer has
// written the hard-linked file since the append read it.
var errAppendedEntryChanged = status.Error(codes.Aborted, "the file changed while it was appended to")

// appendToLockedEntry is appendToEntry once it has the locks of the entry. It
// takes the chunks out of req that the entry has already; size is that of all.
func (fs *FilerServer) appendToLockedEntry(ctx context.Context, req *filer_pb.AppendToEntryRequest, size uint64, fullpath util.FullPath, lock *cluster.LiveLock, generation int64) (*filer_pb.AppendToEntryResponse, error) {
	var offset int64 = 0
	ctx, entry, unlockLink, err := fs.findEntryLockingLink(ctx, "AppendToEntry", fullpath)
	defer unlockLink()
	if refused := appendConditionRefusal(req, fullpath, entry, err); refused != nil {
		return nil, refused
	}
	if err == filer_pb.ErrNotFound {
		entry = &filer.Entry{
			FullPath: fullpath,
			Attr: filer.Attr{
				Crtime: time.Now(),
				Mtime:  time.Now(),
				Mode:   os.FileMode(0644),
				Uid:    OS_UID,
				Gid:    OS_GID,
			},
		}
	} else if err != nil {
		return nil, err
	}
	resend := len(req.GetResendChunks()) > 0
	if resend {
		missing, err := fs.appendResendMissing(ctx, fullpath, entry.GetChunks(), req)
		if err != nil {
			return nil, err
		}
		if len(missing) == 0 {
			return &filer_pb.AppendToEntryResponse{LogTsNs: fs.filer.LogFenceTsNs(), ResendChecked: true}, nil
		}
		req.Chunks = missing
	}
	if err := fs.checkScopeWorm(ctx, string(fullpath)); err != nil {
		return &filer_pb.AppendToEntryResponse{}, err
	}
	if err := fs.checkNotKept(ctx, fullpath, false, keptReadOnly); errors.Is(err, ErrWormEnforced) {
		return &filer_pb.AppendToEntryResponse{}, errWriteOnce
	} else if err != nil {
		return &filer_pb.AppendToEntryResponse{}, err
	}
	if err := checkScopeHardLinkWrite(ctx, entry, &filer_pb.Entry{Chunks: req.Chunks, HardLinkId: entry.HardLinkId, HardLinkCounter: entry.HardLinkCounter}); err != nil {
		return &filer_pb.AppendToEntryResponse{}, err
	}
	if err := checkScopeRetainedData(ctx, string(fullpath), entry, &filer_pb.Entry{Chunks: req.Chunks, HardLinkId: entry.HardLinkId, HardLinkCounter: entry.HardLinkCounter}, req.GetChunkAuth(), true, fs.newScopeManifestReader()); err != nil {
		return &filer_pb.AppendToEntryResponse{}, err
	}
	if scopeKeepOnly(ctx) {
		if err := scopeCheckAppendState(entry.ToProtoEntry(), req.GetChunks()); err != nil {
			return &filer_pb.AppendToEntryResponse{}, status.Errorf(codes.PermissionDenied, "filer: scoped append refused: %v", err)
		}
	} else if err := checkAppendStoredRepresentation(entry, req.GetChunks()); err != nil {
		return &filer_pb.AppendToEntryResponse{}, err
	}
	if !resend {
		listed, landed, err := fs.appendResendListed(ctx, entry.GetChunks(), req.Chunks)
		if err != nil {
			// Nothing is stored: the caller may send it again.
			return &filer_pb.AppendToEntryResponse{}, status.Errorf(codes.Unavailable, "read the manifests of %s for a resend: %v", fullpath, err)
		}
		if landed {
			// A first send that arrives after its resend. Its chunks that are
			// in the entry already are not added a second time: only the
			// caller's own append lists them, as nobody else has their file ids.
			var interleaved bool
			req.Chunks, interleaved = filer_pb.AppendRunUnlisted(req.Chunks, listed)
			if interleaved {
				glog.WarningfCtx(ctx, "AppendToEntry %s: some chunks of this append are in the entry, but not as its leading part; appending all", fullpath)
			}
			if len(req.Chunks) == 0 {
				return &filer_pb.AppendToEntryResponse{LogTsNs: fs.filer.LogFenceTsNs()}, nil
			}
		}
	}
	if req.ExpectedOffset != nil {
		if at := req.GetExpectedOffset() + size - appendSize(req.Chunks); at != entry.Size() {
			return nil, &appendConditionRefused{status.Newf(codes.OutOfRange, "append to %s at %d: it ends at %d", fullpath, at, entry.Size())}
		}
	}
	var linked *filer_pb.Entry
	if fs.linkedOnConflictRefusingStore(ctx, entry) {
		linked = proto.Clone(entry.ToProtoEntry()).(*filer_pb.Entry)
	}
	offset = int64(entry.Size())

	for _, chunk := range req.Chunks {
		chunk.Offset = offset
		offset += int64(chunk.Size)
	}

	entry.Chunks = append(entry.GetChunks(), req.Chunks...)
	// A lookup makes up for a size that lacks the chunks. The reply and the event
	// have the entry as it is here.
	entry.FileSize = uint64(offset)
	if len(req.Chunks) > 0 {
		entry.ClearContentDigest()
		// New content moves the mtime and ctime, as a write does; one ahead of
		// this filer's clock is not moved back.
		now := time.Now()
		if now.After(entry.Attr.Mtime) {
			entry.Attr.Mtime = now
		}
		if entry.Attr.Ctime = entry.Attr.CtimeOrMtime(); now.After(entry.Attr.Ctime) {
			entry.Attr.Ctime = now
		}
	}
	so, err := fs.applyStorageDefaultsToEntry(ctx, entry)
	if err != nil {
		glog.WarningfCtx(ctx, "applyStorageDefaultsToEntry: %v", err)
		return &filer_pb.AppendToEntryResponse{}, err
	}
	appended := entry.GetChunks()
	entry.Chunks, err = filer.MaybeManifestize(fs.saveAsChunk(ctx, so, filer.HasCipherKey(appended)), fs.filer.DeleteChunksNotRecursive, appended)
	if err != nil {
		// the append is still correct with the flat list
		glog.V(0).InfofCtx(ctx, "MaybeManifestize %s: %v", fullpath, err)
	}

	// Best effort: a lock lost, or lost and taken again, since the entry was
	// read means another filer may have appended in between. The store write
	// is not conditional, so a lapse after this check still goes unnoticed.
	if !lock.IsLocked() || lock.Generation() != generation {
		fs.filer.DeleteChunksNotRecursive(filer.DoMinusChunks(entry.GetChunks(), appended))
		return &filer_pb.AppendToEntryResponse{}, filer_pb.LockUnsettledError("lost distributed lock for %s; retry the request", fullpath)
	}

	writeCtx, eventSink := filer.WithMetadataEventSink(filer.WithHeldLinksOf(context.Background(), ctx))
	if linked == nil {
		err = fs.filer.CreateEntry(writeCtx, entry, nil, false, false, req.GetSignatures(), false, fs.filer.MaxFilenameLength)
	} else {
		create := &filer_pb.CreateEntryRequest{
			Directory:  req.Directory,
			Entry:      &filer_pb.Entry{Chunks: appended}, // kept if the write fails
			Signatures: req.GetSignatures(),
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
				{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: linked},
			}},
		}
		_, err = fs.createEntryInTransaction(writeCtx, nil, create, entry, filer.FromPbEntry(req.Directory, linked), fs.filer.MaxFilenameLength)
		if errors.Is(err, filer_pb.ErrPreconditionFailed) {
			return &filer_pb.AppendToEntryResponse{}, errAppendedEntryChanged
		}
	}

	event := eventSink.Last()
	return &filer_pb.AppendToEntryResponse{LogTsNs: event.GetTsNs(), ResendChecked: resend, Entry: event.GetEventNotification().GetNewEntry()}, err
}

func appendSize(chunks []*filer_pb.FileChunk) (size uint64) {
	for _, c := range chunks {
		size += c.GetSize()
	}
	return size
}

// appendResendMissing returns the chunks of req's resend that entryChunks does
// not list yet, at top level or in a manifest, or refuses the resend, storing
// nothing, when the record may be in the entry under other ids. The caller
// holds the entry's locks, so a rewrite cannot come between the check and the
// append.
func (fs *FilerServer) appendResendMissing(ctx context.Context, fullpath util.FullPath, entryChunks []*filer_pb.FileChunk, req *filer_pb.AppendToEntryRequest) ([]*filer_pb.FileChunk, error) {
	listed := filer_pb.ListedFileIds(entryChunks)
	if filer.HasChunkManifest(entryChunks) {
		data, manifests, err := filer.ResolveChunkManifest(ctx, fs.lookupFileId, entryChunks, 0, math.MaxInt64, fs.filer.MasterClient, false)
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "read the manifests of %s for a resend: %v", fullpath, err)
		}
		maps.Copy(listed, filer_pb.ListedFileIds(data))
		maps.Copy(listed, filer_pb.ListedFileIds(manifests))
	}
	missing, rewritten := filer_pb.AppendResendMissing(req.GetResendChunks(), req.GetResendBaseFileIds(), listed)
	if rewritten {
		return nil, &appendConditionRefused{st: status.Newf(codes.FailedPrecondition, "%s changed since the append was first sent: not sending it again", fullpath)}
	}
	return missing, nil
}

// appendResendListed returns the file ids of entryChunks that a resend of
// chunks may find there: the top-level ones, and those of the manifests folded
// since chunks[0] was written. A fold gives its manifest the latest time of the
// chunks it takes, so an older manifest cannot hold chunks[0], and a first
// send, with nothing folded since its chunks were written, reads none. resend
// is true when chunks[0] is among them.
func (fs *FilerServer) appendResendListed(ctx context.Context, entryChunks, chunks []*filer_pb.FileChunk) (listed map[string]struct{}, resend bool, err error) {
	listed = filer_pb.ListedFileIds(entryChunks)
	if len(chunks) == 0 {
		return listed, false, nil
	}
	first := filer_pb.FileIdOf(chunks[0])
	if _, found := listed[first]; found || chunks[0].GetModifiedTsNs() <= 0 {
		return listed, found, nil
	}
	var folded []*filer_pb.FileChunk
	for _, c := range entryChunks {
		if c.GetIsChunkManifest() && c.GetModifiedTsNs() >= chunks[0].GetModifiedTsNs() {
			folded = append(folded, c)
		}
	}
	if len(folded) == 0 {
		return listed, false, nil
	}
	data, _, err := filer.ResolveChunkManifest(ctx, fs.lookupFileId, folded, 0, math.MaxInt64, fs.filer.MasterClient, false)
	if err != nil {
		return nil, false, err
	}
	maps.Copy(listed, filer_pb.ListedFileIds(data))
	_, resend = listed[first]
	return listed, resend, nil
}

// appendConditionRefusal refuses an append whose must_exist or expected_inode
// fails against entry, the lookup of fullpath that returned findErr.
func appendConditionRefusal(req *filer_pb.AppendToEntryRequest, fullpath util.FullPath, entry *filer.Entry, findErr error) *appendConditionRefused {
	var inode uint64
	switch {
	case findErr == filer_pb.ErrNotFound && req.GetMustExist():
		return &appendConditionRefused{status.Newf(codes.NotFound, "append to %s: no entry", fullpath)}
	case findErr == nil:
		inode = entry.Attr.Inode
	case findErr != filer_pb.ErrNotFound:
		return nil
	}
	if want := req.GetExpectedInode(); want != 0 && inode != want {
		return &appendConditionRefused{status.Newf(codes.FailedPrecondition, "stale inode for %s: expected %d, found %d", fullpath, want, inode)}
	}
	return nil
}

func scopeAppendChunkTotalFits(offset int64, chunks []*filer_pb.FileChunk) error {
	if offset < 0 {
		return errors.New("stored offset is negative")
	}
	end := uint64(offset)
	for _, chunk := range chunks {
		if chunk == nil {
			return errors.New("request contains a nil chunk")
		}
		if chunk.Size > uint64(math.MaxInt64)-end {
			return fmt.Errorf("chunk %s exceeds int64 file range", chunk.GetFileIdString())
		}
		end += chunk.Size
	}
	return nil
}

// AppendToEntry only accepts chunk references. It cannot safely combine them
// with inline bytes or a remote-only object: the reader would prefer the
// inline bytes or place the new chunk at offset zero and hide the remote
// object. Callers can promote or cache those representations first. Nor can
// the filer encrypt them for an object that the S3 gateway encrypted.
func checkAppendStoredRepresentation(entry *filer.Entry, chunks []*filer_pb.FileChunk) error {
	if len(chunks) == 0 {
		return nil
	}
	if len(entry.Content) > 0 {
		return status.Error(codes.FailedPrecondition, "filer: cannot append chunks to an inline entry")
	}
	if entry.IsInRemoteOnly() {
		return status.Error(codes.FailedPrecondition, "filer: cannot append chunks to a remote-only entry")
	}
	if entry.ToProtoEntry().SSEType() != filer_pb.SSEType_NONE {
		return status.Error(codes.FailedPrecondition, "filer: cannot append chunks to an S3 encrypted object")
	}
	return nil
}

// deleteCutoff merges the conditional-delete guards into one cutoff:
// if_not_modified_after_ns wins when set, and the whole-second
// if_not_modified_after maps to the last nanosecond of its second so that
// entry.Mtime.Unix() > sec keeps its exact meaning as a time comparison,
// even for dates int64 nanoseconds cannot hold.
func deleteCutoff(ifNotModifiedAfter, ifNotModifiedAfterNs int64) time.Time {
	if ifNotModifiedAfterNs > 0 {
		return time.Unix(0, ifNotModifiedAfterNs)
	}
	if ifNotModifiedAfter <= 0 {
		return time.Time{}
	}
	return time.Unix(ifNotModifiedAfter, 999_999_999)
}

func (fs *FilerServer) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (resp *filer_pb.DeleteEntryResponse, err error) {

	glog.V(4).InfofCtx(ctx, "DeleteEntry %v", req)

	fullpath := util.JoinPath(req.Directory, req.Name)
	if req.LockName != "" || req.LockToken != "" {
		return fs.deleteEntryUnderLock(ctx, req, fullpath)
	}

	// A delete carrying extended-attribute preconditions is a read-then-delete
	// that the per-path lock below only makes atomic on this filer. Route it
	// to the entry's ring owner so one filer's lock arbitrates every writer
	// cluster-wide; is_moved bounds this to one hop.
	if req.IsMoved {
		if err := fs.checkForwardedWrite(ctx, entryRouteKey(fullpath)); err != nil {
			return &filer_pb.DeleteEntryResponse{}, err
		}
	} else if len(req.ExpectedExtended) > 0 || req.IsDeleteData && !req.IsRecursive && fs.deletesAtOwner(ctx, fullpath) {
		if ownerResp, handled, forwardErr := fs.forwardDeleteEntry(ctx, req, fullpath); handled {
			return ownerResp, forwardErr
		}
	}
	return fs.applyDeleteEntry(ctx, req, fullpath)
}

func (fs *FilerServer) applyDeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest, fullpath util.FullPath) (resp *filer_pb.DeleteEntryResponse, err error) {
	// A delete queues the entry's chunks for deletion, so it must not
	// interleave with a conditional update's check-then-write on the same
	// path: the update would pass its precondition and then resurrect fids
	// that are already on the deletion queue.
	unlock, _, err := fs.lockEntryWrite("DeleteEntry", fullpath)
	if err != nil {
		return &filer_pb.DeleteEntryResponse{}, err
	}
	// The ancestors' locks go with it: a rename of a directory above moves the
	// entry it listed, fids and all, and fails on the path the delete emptied.
	unlockPath := sync.OnceFunc(unlock)
	defer unlockPath()
	if err := fs.checkScopeWorm(ctx, string(fullpath)); err != nil {
		return &filer_pb.DeleteEntryResponse{}, err
	}
	if scopeKeepOnly(ctx) && req.IsRecursive {
		entry, findErr := fs.filer.FindEntry(ctx, fullpath)
		if findErr != nil && findErr != filer_pb.ErrNotFound {
			return &filer_pb.DeleteEntryResponse{}, findErr
		}
		if findErr == nil && entry.IsDirectory() {
			if err := fs.checkScopeWormDirectory(ctx, string(fullpath)); err != nil {
				return &filer_pb.DeleteEntryResponse{}, err
			}
		}
	}

	// Extended-attribute preconditions run here, under the lock the delete
	// runs under: an attribute write that keeps Mtime can no longer slip
	// between the check and the delete. The lookup also removes an expired
	// entry, which only a lookup outside a transaction does.
	var checked *filer.Entry
	if len(req.ExpectedExtended) > 0 {
		entry, err := fs.filer.FindEntry(ctx, fullpath)
		if err == nil {
			var release func()
			if ctx, entry, release, err = fs.filer.HoldLinkOfName(ctx, fullpath, entry); err != nil {
				return &filer_pb.DeleteEntryResponse{}, status.Errorf(codes.Unavailable, "DeleteEntry %s: %v", fullpath, err)
			}
			defer release()
			if entry == nil {
				err = filer_pb.ErrNotFound
			}
		}
		if err != nil {
			return &filer_pb.DeleteEntryResponse{}, status.Errorf(codes.FailedPrecondition, "extended attribute precondition %s: %v", fullpath, err)
		}
		if err := validateUpdateEntryPreconditions(entry, req.ExpectedExtended); err != nil {
			return &filer_pb.DeleteEntryResponse{}, err
		}
		checked = entry
	}
	if req.RefuseObjectLocked {
		if err := fs.checkObjectUnlocked(ctx, fullpath, req.IsRecursive); err != nil {
			return &filer_pb.DeleteEntryResponse{}, err
		}
		// A replica follows its source, whose own rules let the delete pass.
		if !req.IsFromOtherCluster {
			if err := fs.checkNotWriteOnce(ctx, fullpath, req.IsRecursive); errors.Is(err, ErrWormEnforced) {
				return &filer_pb.DeleteEntryResponse{}, errWriteOnce
			} else if err != nil {
				return &filer_pb.DeleteEntryResponse{}, err
			}
		}
	} else if err := fs.checkDeleteWriteOnce(ctx, fullpath, req.IsRecursive, req.IsFromOtherCluster); err != nil {
		return &filer_pb.DeleteEntryResponse{}, err
	}

	if req.KeepRemoteObject {
		ctx = filer.WithKeepRemoteObject(ctx)
	}
	ctx, eventSink := filer.WithMetadataEventSink(ctx)
	cutoff := deleteCutoff(req.IfNotModifiedAfter, req.IfNotModifiedAfterNs)
	// The path lock is per filer, so two filers that both own the path while
	// their rings disagree can both pass the check; a store that refuses
	// conflicting commits decides between them in one transaction. A
	// directory's delete lists or deletes its children, and one of a
	// remote-backed file or under a remote mount deletes the remote object, so
	// those keep their path.
	if checked != nil && !checked.IsDirectory() && checked.Remote == nil && fs.filer.RefusesConflictingCommits(ctx, fullpath) && !fs.filer.IsUnderRemoteMount(fullpath) {
		var refusal error
		if refusal, err = fs.deleteEntryInTransaction(ctx, req, fullpath, cutoff); refusal != nil {
			return &filer_pb.DeleteEntryResponse{}, refusal
		}
	} else {
		err = fs.filer.DeleteEntryMetaAndData(ctx, fullpath, req.IsRecursive, req.IgnoreRecursiveError, req.IsDeleteData, req.IsFromOtherCluster, req.Signatures, cutoff)
	}
	// Exclusive and conditional creates land on the write owner, and a store of
	// its own reaches this one only through replication: a miss here is not
	// authoritative until the owner misses too. A scoped delete goes there with
	// the caller's token, and the owner runs the scope's checks again. The hop
	// is a DeleteEntry call, so a token that may delete only through
	// StreamMutateEntry keeps the local answer, as before forwarding.
	if err == filer_pb.ErrNotFound && !req.IsMoved && filer.HeldLock(ctx) == "" && scopeAllowsMethod(ctx, filer_pb.SeaweedFiler_DeleteEntry_FullMethodName) && fs.ownerKeepsOwnStore(entryRouteKey(fullpath)) {
		unlockPath()
		if ownerResp, handled, forwardErr := fs.forwardDeleteEntry(ctx, req, fullpath); handled {
			return ownerResp, forwardErr
		}
	}
	resp = &filer_pb.DeleteEntryResponse{}
	if refusal := lockRefusalStatus(err); refusal != err {
		return resp, refusal
	}
	if errors.Is(err, filer.ErrFollowsLog) {
		return nil, err
	}
	if err != nil && err != filer_pb.ErrNotFound {
		resp.Error = err.Error()
	} else {
		resp.MetadataEvent = eventSink.Last()
	}
	return resp, nil
}

// deleteEntryInTransaction checks and deletes a conditional delete of a file in
// one store transaction, retried while the store refuses the commit for a
// concurrent write, so a file another filer changed or replaced after the check
// is not deleted. The event and the chunk deletion wait for the commit.
func (fs *FilerServer) deleteEntryInTransaction(ctx context.Context, req *filer_pb.DeleteEntryRequest, fullpath util.FullPath, cutoff time.Time) (refusal, err error) {
	var deleted *filer.Entry
	gone := func(err error) error {
		refusal = status.Errorf(codes.FailedPrecondition, "extended attribute precondition %s: %v", fullpath, err)
		return refusal
	}
	_, err = fs.runEntryTransaction(ctx, fullpath, func(ctx context.Context) error {
		refusal, deleted = nil, nil
		entry, err := fs.filer.FindEntryWithoutRemoteFetch(ctx, fullpath)
		if errors.Is(err, filer_pb.ErrNotFound) {
			return gone(err)
		}
		if err != nil {
			return err
		}
		// what the scope's WORM check read may have been replaced since
		if refusal = fs.checkScopeWorm(ctx, string(fullpath)); refusal != nil {
			return refusal
		}
		if refusal = fs.checkDeleteWriteOnce(ctx, fullpath, false, req.IsFromOtherCluster); refusal != nil {
			return refusal
		}
		if refusal = validateUpdateEntryPreconditions(entry, req.ExpectedExtended); refusal != nil {
			return refusal
		}
		if entry.IsDirectory() || entry.Remote != nil {
			refusal = status.Errorf(codes.FailedPrecondition, "%s became a directory or remote-backed after it was checked", fullpath)
			return refusal
		}
		if !cutoff.IsZero() && entry.Attr.Mtime.After(cutoff) {
			return nil
		}
		// Its own lookup misses a file that expired since the read above or, for
		// an S3 expiry, returns and deletes it; refused either way.
		if err := fs.filer.DeleteEntryMetaAndData(filer.WithSuppressedMetadataEvents(ctx), fullpath, false, req.IgnoreRecursiveError, false, req.IsFromOtherCluster, req.Signatures, time.Time{}); err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) {
				return gone(err)
			}
			return err
		}
		if expiresAt, expires := entry.ExpiresAt(); expires && expiresAt.Before(time.Now()) {
			return gone(filer_pb.ErrNotFound)
		}
		deleted = entry
		return nil
	})
	if refusal != nil || err != nil {
		return refusal, err
	}
	if deleted != nil {
		fs.filer.AnnounceDeletedEntry(ctx, deleted, req.IsDeleteData, req.IsFromOtherCluster, req.Signatures)
	}
	return nil, nil
}

func (fs *FilerServer) AssignVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (resp *filer_pb.AssignVolumeResponse, err error) {
	if err := fs.checkScopeWorm(ctx, req.GetPath()); err != nil {
		return nil, err
	}

	so, err := fs.resolveAssignStorageOption(ctx, req)
	if status.Code(err) == codes.PermissionDenied {
		return nil, err
	}
	if err != nil {
		glog.V(3).InfofCtx(ctx, "AssignVolume: %v", err)
		resp = &filer_pb.AssignVolumeResponse{Error: fmt.Sprintf("assign volume: %v", err)}
		if errors.Is(err, ErrReadOnly) {
			// Still a successful RPC: clients treat gRPC errors as transport
			// failures and retry or fail over, but read-only is a verdict.
			resp.ErrorCode = filer_pb.FilerError_READ_ONLY
		} else if errors.Is(err, filer_pb.ErrTtlNotAllowed) {
			resp.ErrorCode = filer_pb.FilerError_TTL_NOT_ALLOWED
		}
		return resp, nil
	}

	if v := metadata.ValueFromIncomingContext(ctx, filer_pb.PlacementOnlyKey); len(v) == 1 && v[0] == "true" {
		return &filer_pb.AssignVolumeResponse{Collection: so.Collection, Replication: so.Replication, Fsync: so.Fsync}, nil
	}
	assignRequest, altRequest := fs.assignRequests(ctx, so, req)
	assignResult, err := fs.filer.Assign(ctx, fs.masterGrpcDialOption(), assignRequest, altRequest)
	if err != nil {
		glog.V(3).InfofCtx(ctx, "AssignVolume: %v", err)
		return &filer_pb.AssignVolumeResponse{Error: fmt.Sprintf("assign volume: %v", err)}, nil
	}
	if assignResult.Error != "" {
		glog.V(3).InfofCtx(ctx, "AssignVolume error: %v", assignResult.Error)
		return &filer_pb.AssignVolumeResponse{Error: fmt.Sprintf("assign volume result: %v", assignResult.Error)}, nil
	}

	resp = &filer_pb.AssignVolumeResponse{
		FileId: assignResult.Fid,
		Count:  int32(assignResult.Count),
		Location: &filer_pb.Location{
			Url:       assignResult.Url,
			PublicUrl: assignResult.PublicUrl,
			GrpcPort:  uint32(assignResult.GrpcPort),
		},
		Auth:        string(assignResult.Auth),
		Collection:  so.Collection,
		Replication: so.Replication,
		Fsync:       so.Fsync,
	}
	// Forward the replica holders so a client can write all copies directly.
	for _, replica := range assignResult.Replicas {
		resp.Replicas = append(resp.Replicas, &filer_pb.Location{
			Url:        replica.Url,
			PublicUrl:  replica.PublicUrl,
			DataCenter: replica.DataCenter,
		})
	}
	return resp, nil
}

// scopedAssignMaxBytes is what one assign of a scoped token may ask volumes for.
const scopedAssignMaxBytes = 256 << 20

// assignRequests asks for what the caller wants to write. The master counts that
// against a volume before it is written, so a scoped token, whose collection can
// be shared, gets no estimate past a chunk, and fewer file ids if they are too many.
func (fs *FilerServer) assignRequests(ctx context.Context, so *operation.StorageOption, req *filer_pb.AssignVolumeRequest) (primary, alternative *operation.VolumeAssignRequest) {
	count, size := int(req.Count), req.ExpectedDataSize
	if scopeKeepOnly(ctx) {
		each := uint64(filerDefaultChunkSizeMB << 20)
		if chunk := fs.requestChunkSize(nil); chunk > 0 {
			each = uint64(chunk)
		}
		size = min(size, each)
		if size > 0 {
			each = size
		}
		count = min(count, int(max(1, int64(scopedAssignMaxBytes/each))))
	}
	primary, alternative = so.ToAssignRequests(count)
	primary.ExpectedDataSize = size
	if alternative != nil {
		alternative.ExpectedDataSize = size
	}
	return primary, alternative
}

func (fs *FilerServer) resolveAssignStorageOption(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*operation.StorageOption, error) {
	so, err := fs.detectStorageOption(ctx, req.Path, req.Collection, req.Replication, req.TtlSec, req.DiskType, req.DataCenter, req.Rack, req.DataNode)
	if err != nil {
		return nil, err
	}
	if req.RequireNoTtl && so.TtlSeconds != 0 {
		return nil, fmt.Errorf("%w: %s resolves to ttl %ds", filer_pb.ErrTtlNotAllowed, req.Path, so.TtlSeconds)
	}

	return so, nil
}

func (fs *FilerServer) CollectionList(ctx context.Context, req *filer_pb.CollectionListRequest) (resp *filer_pb.CollectionListResponse, err error) {

	glog.V(4).InfofCtx(ctx, "CollectionList %v", req)
	resp = &filer_pb.CollectionListResponse{}

	err = fs.filer.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		masterResp, err := client.CollectionList(ctx, &master_pb.CollectionListRequest{
			IncludeNormalVolumes: req.IncludeNormalVolumes,
			IncludeEcVolumes:     req.IncludeEcVolumes,
		})
		if err != nil {
			return err
		}
		for _, c := range masterResp.Collections {
			resp.Collections = append(resp.Collections, &filer_pb.Collection{Name: c.Name})
		}
		return nil
	})

	return
}

func (fs *FilerServer) DeleteCollection(ctx context.Context, req *filer_pb.DeleteCollectionRequest) (resp *filer_pb.DeleteCollectionResponse, err error) {

	glog.V(4).InfofCtx(ctx, "DeleteCollection %v", req)

	err = fs.filer.DoDeleteCollection(ctx, req.GetCollection())

	return &filer_pb.DeleteCollectionResponse{}, err
}
