package s3api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// objectWriteOwner resolves the filer that owns all of an object's writes,
// regardless of versioning state, or "" when no ring view is available. Normal,
// suspended, and versioned writes to the same object hash to one owner and
// serialize on its per-path lock.
func (s3a *S3ApiServer) objectWriteOwner(bucket, object string) pb.ServerAddress {
	if s3a.objectWriteLockClient == nil {
		return ""
	}
	return s3a.objectWriteLockClient.PrimaryForKey(s3a.objectRouteKey(bucket, object))
}

// latestPointerRecompute builds the RECOMPUTE_LATEST mutation that re-derives an
// object's .versions pointer. excludeName, when set, omits a version about to be
// deleted (so the pointer is repointed before the blob is removed); demote, when
// set, stamps the displaced prior latest with NoncurrentSinceNs and clears a stale
// one from the version made current.
func (s3a *S3ApiServer) latestPointerRecompute(bucket, object string, useInvertedFormat bool, excludeName string, demote bool) *filer_pb.ObjectMutation {
	versionsPath := s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	vdir, vname := util.FullPath(versionsPath).DirAndName()
	// An older owner picks the last name for a legacy write. Keep v_null
	// out of that scan too. A guarded delete supplies its own exclusion.
	if !useInvertedFormat && excludeName == "" {
		excludeName = s3a.getVersionFileName("null")
	}
	rc := &filer_pb.Recompute{
		ScanDir: versionsPath,
		// Inverted ids sort newest-first, so the newest is the first ascending
		// entry; legacy ids sort oldest-first (scan to the last).
		Descending: !useInvertedFormat,
		NameToKey:  s3_constants.ExtLatestVersionFileNameKey,
		SizeToKey:  s3_constants.ExtLatestVersionSizeKey,
		MtimeToKey: s3_constants.ExtLatestVersionMtimeKey,
		CopyExtended: map[string]string{
			s3_constants.ExtLatestVersionIdKey:           s3_constants.ExtVersionIdKey,
			s3_constants.ExtLatestVersionETagKey:         s3_constants.ExtETagKey,
			s3_constants.ExtLatestVersionOwnerKey:        s3_constants.ExtAmzOwnerKey,
			s3_constants.ExtLatestVersionIsDeleteMarker:  s3_constants.ExtDeleteMarkerKey,
			s3_constants.ExtLatestVersionStorageClassKey: s3_constants.AmzStorageClass,
			// Version files never carry the null-current signal, so this mapping
			// deletes a stale one from the pointer whenever it recomputes.
			s3_constants.ExtNullVersionIsLatestKey: s3_constants.ExtNullVersionIsLatestKey,
		},
		ExcludeName: excludeName,
	}
	if demote {
		rc.DemoteKey = s3_constants.ExtNoncurrentSinceNsKey
		rc.DemoteValue = []byte(strconv.FormatInt(time.Now().UnixNano(), 10))
	}
	return &filer_pb.ObjectMutation{
		Type:      filer_pb.ObjectMutation_RECOMPUTE_LATEST,
		Directory: vdir,
		Name:      vname,
		Recompute: rc,
	}
}

// routedVersionedFinalize flips the .versions pointer to the newest version and
// demotes the prior latest, atomically under the object's per-path lock on the
// owner filer, via a single RECOMPUTE_LATEST. versionEntry, when set, is PUT
// into .versions in the same transaction, so the recompute's scan sees it even
// when the gateway's own filer is not the owner; otherwise the version file is
// already written on the owner. latestGuard, when set, must hold on the
// .versions directory entry under the same lock; ifMatch, when set instead,
// must hold on the object's current version, which the filer resolves through
// that pointer. It returns the commit's filer stamp.
func (s3a *S3ApiServer) routedVersionedFinalize(owner pb.ServerAddress, bucket, object string, useInvertedFormat bool, versionEntry *filer_pb.Entry, latestGuard, ifMatch *filer_pb.WriteCondition) (int64, s3err.ErrorCode) {
	mutations := []*filer_pb.ObjectMutation{s3a.latestPointerRecompute(bucket, object, useInvertedFormat, "", true)}
	if versionEntry != nil {
		mutations = append([]*filer_pb.ObjectMutation{{
			Type:      filer_pb.ObjectMutation_PUT,
			Directory: s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder),
			Entry:     versionEntry,
		}}, mutations...)
	}
	req := &filer_pb.ObjectTransactionRequest{
		LockKey:   s3a.toFilerPath(bucket, object),
		RouteKey:  s3a.objectRouteKey(bucket, object),
		Mutations: mutations,
	}
	versionsPath := s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	switch {
	case ifMatch != nil:
		req.Condition, req.ConditionAltKey, req.ConditionPreferAlt = ifMatch, versionsPath, true
	case latestGuard != nil:
		req.Condition, req.ConditionKey = latestGuard, versionsPath
	}
	resp, err := s3a.objectTxnOnFiler(context.Background(), owner, req)
	switch {
	case err != nil:
		glog.Errorf("routedVersionedFinalize: %s/%s on %s: %v", bucket, object, owner, err)
		return 0, s3err.ErrInternalError
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
		return 0, s3err.ErrPreconditionFailed
	case resp.ErrorCode == filer_pb.FilerError_BUCKET_DELETED:
		return 0, s3err.ErrNoSuchBucket
	case resp.Error != "":
		glog.Errorf("routedVersionedFinalize: %s/%s: %s", bucket, object, resp.Error)
		return 0, failedChangeCode(transactionError(resp))
	default:
		return resp.LogTsNs, s3err.ErrNone
	}
}

// The selected parts now belong to the object. Another completion can still
// win with an attempt this one discarded, so only the transaction removing
// the upload may free unused attempts, never the gateway before the PUT.
func (s3a *S3ApiServer) removeUploadDirMutation(bucket, uploadID string, parts map[int][]*filer_pb.Entry) *filer_pb.ObjectMutation {
	m := &filer_pb.ObjectMutation{
		Type:        filer_pb.ObjectMutation_DELETE,
		Directory:   s3a.genUploadsFolder(bucket),
		Name:        uploadID,
		IsRecursive: true,
	}
	// One name per requested part, independent of the number of attempts
	// and repeated ETags. Include retries arriving after the gateway listing.
	for _, attempts := range parts {
		if len(attempts) > 0 {
			m.MultipartParts = append(m.MultipartParts, attempts[0].Name)
		}
	}
	slices.Sort(m.MultipartParts)
	return m
}

// recoverUploadRemoval retries a partial commit's removal only while the
// committed entry still holds the expected chunks.
func (s3a *S3ApiServer) recoverUploadRemoval(owner pb.ServerAddress, routeKey, lockKey, bucket, id string, state *multipartCompletionState) bool {
	removal := s3a.removeUploadDirMutation(bucket, id, state.partEntries)
	if state.objectName != "" {
		removal.ConditionKey = state.objectDir + "/" + state.objectName
		removal.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_EXISTS},
			{Kind: filer_pb.WriteCondition_IF_CHUNKS_EQUAL, Fids: filer_pb.FileIdsString(state.finalParts)},
		}}
	}
	resp, err := s3a.objectTxnOnFiler(context.Background(), owner, &filer_pb.ObjectTransactionRequest{LockKey: lockKey, RouteKey: routeKey, Mutations: []*filer_pb.ObjectMutation{removal}})
	if err != nil || resp.Error != "" {
		glog.Warningf("completeMultipartUpload %s: recovering upload removal: %v %v", id, resp, err)
		return false
	}
	return true
}

// uploadExistsCondition requires the upload directory to still exist when the
// commit transaction runs, so a delete that does not take the object lock
// (abort, lifecycle, s3.clean.uploads) fails the commit instead of letting it
// publish the object over freed chunks.
func uploadExistsCondition(uploadDirectory string) (string, *filer_pb.WriteCondition) {
	return uploadDirectory, &filer_pb.WriteCondition{
		Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}},
	}
}

// routedMultipartFinalize commits a completed multipart upload in one
// ObjectTransaction on the owner filer: PUT the version file, remove the upload
// directory, recompute the latest pointer. The transaction applies mutations in
// order with no rollback, so the order picks which partial states are
// reachable: PUT first keeps the chunks referenced at all times, and removing
// the upload directory before the recompute means a published object never
// coexists with a leftover .uploads directory that s3.clean.uploads would purge
// with data. cond is the request's write condition, checked against the object
// (its latest version when the slot at the object path is empty) under the same
// lock; the upload directory rides the PUT as a mutation precondition. It
// returns the commit's filer stamp.
func (s3a *S3ApiServer) routedMultipartFinalize(ctx context.Context, owner pb.ServerAddress, bucket, object string, useInvertedFormat bool, versionDir, versionFileName string, chunks []*filer_pb.FileChunk, decorate func(*filer_pb.Entry), uploadID string, cond *filer_pb.WriteCondition, parts map[int][]*filer_pb.Entry) (int64, s3err.ErrorCode) {
	now := time.Now().Unix()
	versionEntry := &filer_pb.Entry{
		Name: versionFileName,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    now,
			Crtime:   now,
			FileMode: uint32(0770),
			Uid:      filer_pb.OS_UID,
			Gid:      filer_pb.OS_GID,
		},
		Chunks: chunks,
	}
	if decorate != nil {
		decorate(versionEntry)
	}

	routeKey := ""
	if owner != "" {
		routeKey = s3a.objectRouteKey(bucket, object)
	}
	// A filer older than the mutation-condition support silently ignores
	// putCondition, so on upgrade the guard degrades to this gateway-side
	// check — the same window the pre-transaction code had.
	if exists, err := s3a.uploadFiler(bucket, object).exists(s3a.genUploadsFolder(bucket), uploadID, true); err == nil && !exists {
		return 0, s3err.ErrNoSuchUpload
	}
	putConditionKey, putCondition := uploadExistsCondition(s3a.genUploadsFolder(bucket) + "/" + uploadID)
	resp, err := s3a.routedPut(ctx, owner, routeKey, s3a.toFilerPath(bucket, object), versionDir+"/"+versionFileName, versionEntry, cond, "", versionDir, true, putCondition, putConditionKey, []*filer_pb.ObjectMutation{
		s3a.removeUploadDirMutation(bucket, uploadID, parts),
		s3a.latestPointerRecompute(bucket, object, useInvertedFormat, "", true),
	})
	switch {
	case err != nil:
		glog.Errorf("routedMultipartFinalize: %s/%s upload %s on %s: %v", bucket, object, uploadID, owner, err)
		return 0, s3err.ErrInternalError
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
		if resp.FailedMutation == nil {
			return 0, s3err.ErrPreconditionFailed
		}
		return 0, s3err.ErrNoSuchUpload
	case resp.ErrorCode == filer_pb.FilerError_READ_ONLY:
		return 0, s3err.ErrAccessDenied
	case resp.ErrorCode == filer_pb.FilerError_BUCKET_DELETED:
		return 0, s3err.ErrNoSuchBucket
	case resp.Error != "":
		glog.Errorf("routedMultipartFinalize: %s/%s upload %s: %s", bucket, object, uploadID, resp.Error)
		return 0, s3err.ErrInternalError
	default:
		return resp.LogTsNs, s3err.ErrNone
	}
}

// wormDeleteCondition returns the object-lock guards for a delete, or nil when
// the bucket has no object lock. Governance bypass gates the retention check to
// COMPLIANCE mode so the filer still protects compliance versions under lock.
func wormDeleteCondition(worm, bypass bool) *filer_pb.WriteCondition {
	if !worm {
		return nil
	}
	retention := &filer_pb.WriteCondition_Clause{
		Kind:   filer_pb.WriteCondition_IF_EXTENDED_TIME_ELAPSED,
		ExtKey: s3_constants.ExtRetentionUntilDateKey,
	}
	if bypass {
		retention.GateKey = s3_constants.ExtObjectLockModeKey
		retention.GateValue = s3_constants.RetentionModeCompliance
	}
	return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: s3_constants.ExtLegalHoldKey, ExtValue: s3_constants.LegalHoldOn},
		retention,
	}}
}

// routedDeleteSpecificVersion removes one version under the owner filer's
// object lock. The repoint and the delete ride one transaction so the version's
// WORM guards gate both; the recompute is itself guarded to fire only while the
// pointer still names the deleted version — a noncurrent delete must leave it
// alone, since it can point at an older version than a re-derive would pick, or
// at nothing, as when a suspended bucket's null write cleared it while the null
// object stays current. ifMatch, when set, guards the version under the same
// lock and fails before anything applies. It returns the commit's filer stamp.
func (s3a *S3ApiServer) routedDeleteSpecificVersion(owner pb.ServerAddress, bucket, object, versionId string, worm, bypass, metadataOnly bool, ifMatch *filer_pb.WriteCondition) (int64, s3err.ErrorCode) {
	if !isValidVersionID(versionId) {
		return 0, s3err.ErrInvalidRequest
	}
	return s3a.routedDeleteVersionFile(owner, bucket, object, versionId, isNewFormatVersionId(versionId), worm, bypass, metadataOnly, ifMatch)
}

// routedDeleteNullMarker deletes a suspended delete's null marker, a .versions
// file, on the owner. Its id carries no format, so the repoint takes the name
// order that reaches the newest version in the owner's own listing. When the
// owner cannot list them, or the versions mix id formats and neither end of the
// name order is the newest, the delete is left unsettled for the lock path,
// which ranks them by time.
func (s3a *S3ApiServer) routedDeleteNullMarker(owner pb.ServerAddress, bucket, object string, bypass bool, ifMatch *filer_pb.WriteCondition) (int64, s3err.ErrorCode, bool) {
	if s3a.ownerRecentlyUnreachable(owner) {
		return 0, s3err.ErrNone, false
	}
	versionsPath := s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	markerName := s3a.getVersionFileName("null")
	var first, last, newest *filer_pb.Entry
	var newestId string
	ctx, answered, cancel := s3a.routedLookupContext(owner)()
	defer cancel()
	err := pb.WithGrpcFilerClient(false, 0, owner, s3a.option.GrpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		for startFrom := ""; ; {
			var listed uint32
			if err := filer_pb.SeaweedList(ctx, answeringClient{client, answered}, versionsPath, "", func(entry *filer_pb.Entry, _ bool) error {
				listed++
				startFrom = entry.Name
				if entry.Name == markerName {
					return nil
				}
				id := versionIdFromEntry(entry)
				if id == "" {
					return nil
				}
				if first == nil {
					first = entry
				}
				last = entry
				if newest == nil || compareVersionIds(id, newestId) < 0 {
					newest, newestId = entry, id
				}
				return nil
			}, startFrom, false, filer.PaginationSize); err != nil {
				return err
			}
			if listed < filer.PaginationSize {
				return nil
			}
		}
	})
	if err != nil {
		glog.V(1).Infof("routedDeleteNullMarker: list %s on owner %s: %v", versionsPath, owner, err)
		return 0, s3err.ErrNone, false
	}
	useInvertedFormat := true
	if newest != first {
		if newest != last {
			return 0, s3err.ErrNone, false
		}
		useInvertedFormat = false
	}
	logTsNs, code := s3a.routedDeleteVersionFile(owner, bucket, object, "null", useInvertedFormat, false, bypass, false, ifMatch)
	return logTsNs, code, true
}

func (s3a *S3ApiServer) routedDeleteVersionFile(owner pb.ServerAddress, bucket, object, versionId string, useInvertedFormat, worm, bypass, metadataOnly bool, ifMatch *filer_pb.WriteCondition) (int64, s3err.ErrorCode) {
	versionFileName := s3a.getVersionFileName(versionId)
	recompute := s3a.latestPointerRecompute(bucket, object, useInvertedFormat, versionFileName, true)
	recompute.GetRecompute().OnlyIfCurrentName = versionFileName
	versionsPath := s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	if ifMatch != nil {
		recompute.Condition, recompute.ConditionKey = ifMatch, versionsPath+"/"+versionFileName
	}
	cond := wormDeleteCondition(worm, bypass)
	req := &filer_pb.ObjectTransactionRequest{
		LockKey:      s3a.toFilerPath(bucket, object),
		RouteKey:     s3a.objectRouteKey(bucket, object),
		ConditionKey: versionsPath + "/" + versionFileName,
		Condition:    cond,
		Mutations: []*filer_pb.ObjectMutation{
			recompute,
			{Type: filer_pb.ObjectMutation_DELETE, Directory: versionsPath, Name: versionFileName, IsDeleteData: !metadataOnly, RemoveEmptyParent: true},
		},
	}
	resp, err := s3a.objectTxnOnFiler(context.Background(), owner, req)
	switch {
	case err != nil:
		glog.Errorf("routedDeleteSpecificVersion: %s/%s %s on %s: %v", bucket, object, versionId, owner, err)
		return 0, s3err.ErrInternalError
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
		if resp.FailedMutation != nil {
			return 0, s3err.ErrPreconditionFailed
		}
		// Legal hold or retention in force on the version.
		return 0, s3err.ErrAccessDenied
	case resp.Error != "":
		glog.Errorf("routedDeleteSpecificVersion: %s/%s %s: %s", bucket, object, versionId, resp.Error)
		return 0, failedChangeCode(transactionError(resp))
	default:
		return resp.LogTsNs, s3err.ErrNone
	}
}

// routedDeleteNullVersion deletes the null version (the regular object entry, not
// a .versions file) off the distributed lock. There is no pointer to recompute;
// the WORM guards, when present, gate the delete on the object entry itself
// (condition defaults to lock_key). The second return reports whether the delete
// was settled here: the raw delete cannot remove an entry other keys are nested
// under, which the lock path handles by stripping the object off it instead.
// ifMatch, when set, guards the delete itself and keeps the whole decision on
// the owner: the lock path does not exclude routed deletes, so a nested entry
// is stripped there under the same guard, and any other failure settles as
// one, since the transaction may have committed. The first return is the
// commit's filer stamp.
func (s3a *S3ApiServer) routedDeleteNullVersion(owner pb.ServerAddress, bucket, object string, worm, bypass, metadataOnly bool, ifMatch *filer_pb.WriteCondition) (int64, s3err.ErrorCode, bool) {
	fullpath := util.NewFullPath(s3a.bucketDir(bucket), object)
	dir, name := fullpath.DirAndName()
	guard, star := nullVersionCondition(ifMatch)
	resp, err := s3a.objectTxnOnFiler(context.Background(), owner, &filer_pb.ObjectTransactionRequest{
		LockKey:   string(fullpath),
		RouteKey:  s3a.objectRouteKey(bucket, object),
		Condition: wormDeleteCondition(worm, bypass),
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: !metadataOnly, Condition: guard},
		},
	})
	switch {
	case err != nil && ifMatch != nil:
		glog.Errorf("routedDeleteNullVersion: %s/%s on %s: %v", bucket, object, owner, err)
		return 0, s3err.ErrInternalError, true
	case err != nil:
		glog.Warningf("routedDeleteNullVersion: %s/%s on %s, falling back to lock: %v", bucket, object, owner, err)
		return 0, s3err.ErrNone, false
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && resp.FailedMutation == nil,
		resp.ErrorCode == filer_pb.FilerError_READ_ONLY:
		return 0, s3err.ErrAccessDenied, true
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && star:
		// A filer that predates IF_OBJECT_EXISTS fails it closed.
		logTsNs, code := s3a.routedDemoteNullVersion(owner, bucket, object, worm, bypass, metadataOnly, ifMatch)
		return logTsNs, code, true
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
		return 0, s3err.ErrPreconditionFailed, true
	case resp.Error != "" && ifMatch != nil && ownerRefusedNonEmpty(resp):
		logTsNs, code := s3a.routedDemoteNullVersion(owner, bucket, object, worm, bypass, metadataOnly, ifMatch)
		return logTsNs, code, true
	case resp.Error != "" && ifMatch != nil:
		glog.Errorf("routedDeleteNullVersion: %s/%s on %s returned %q", bucket, object, owner, resp.Error)
		return 0, s3err.ErrInternalError, true
	case resp.Error != "":
		glog.Warningf("routedDeleteNullVersion: %s/%s returned %q, falling back to lock", bucket, object, resp.Error)
		return 0, s3err.ErrNone, false
	default:
		return resp.LogTsNs, s3err.ErrNone, true
	}
}

// deleteNullVersionOnOwner deletes the null version, read as entry, only while
// the owner holds it as read: "k" and "k/" share a path, so what is there by
// then may be the other key's. After a change the owner's entry decides again.
// bypass tells for each entry read whether its GOVERNANCE retention is bypassed.
// The returns are those of routedDeleteNullVersion.
func (s3a *S3ApiServer) deleteNullVersionOnOwner(ctx context.Context, owner pb.ServerAddress, bucket, object string, entry *filer_pb.Entry, worm bool, bypass func(entry *filer_pb.Entry) bool, ifMatch *filer_pb.WriteCondition) (int64, s3err.ErrorCode, bool) {
	giveUpAt := time.Now().Add(busyKeyDeleteTimeout)
	for attempt := 1; ; attempt++ {
		guard := &filer_pb.WriteCondition{Clauses: append(slices.Clone(ifMatch.GetClauses()), entryUnchanged(entry).Clauses...)}
		logTsNs, code, settled := s3a.routedDeleteNullVersion(owner, bucket, object, worm, worm && bypass(entry), false, guard)
		if code == s3err.ErrInternalError && ifMatch == nil {
			return 0, s3err.ErrNone, false
		}
		if code != s3err.ErrPreconditionFailed {
			return logTsNs, code, settled
		}
		current, err := s3a.nullVersionOnOwner(owner, bucket, object)
		switch {
		case errors.Is(err, filer_pb.ErrNotFound) && ifMatch == nil:
			return 0, s3err.ErrNone, true
		case errors.Is(err, filer_pb.ErrNotFound):
			return 0, s3err.ErrPreconditionFailed, true
		case err != nil:
			glog.Errorf("deleteNullVersionOnOwner: look up %s/%s on %s: %v", bucket, object, owner, err)
			return 0, s3err.ErrInternalError, true
		case ifMatch != nil && (proto.Equal(entry, current) || !s3a.deleteConditionNames(ifMatch, current)):
			return 0, s3err.ErrPreconditionFailed, true
		}
		if attempt >= directoryMarkerRemoveAttempts {
			if err := pauseForBusyKey(ctx, attempt, giveUpAt); err != nil {
				glog.Errorf("deleteNullVersionOnOwner: %s/%s on %s: %v", bucket, object, owner, err)
				return 0, s3err.ErrInternalError, true
			}
		}
		entry = current
	}
}

// routedSuspendedDelete applies a suspended-versioning delete in one transaction
// on the owner filer: ifMatch is checked against the current version (the null
// object, or the latest the .versions pointer names), then the null delete
// marker is written and made latest and the null version deleted, so a routed PUT
// cannot commit between the check and any of those writes. "k" and "k/" share a
// path, so it commits only on the entry as read there, and leaves the marker of
// "k/"; after a change the owner's entry decides again. The WORM guards of the
// null version gate all of it. The last return reports whether the delete was
// settled here; without ifMatch a failure that changed nothing or gave no
// answer is left to the caller. A later failure settles as one: another
// delete could take what a PUT has written since. The first return is the
// commit's filer stamp.
func (s3a *S3ApiServer) routedSuspendedDelete(ctx context.Context, owner pb.ServerAddress, bucket, object string, worm, bypass bool, ifMatch *filer_pb.WriteCondition) (int64, s3err.ErrorCode, bool) {
	fullpath := util.NewFullPath(s3a.bucketDir(bucket), object)
	dir, name := fullpath.DirAndName()
	versionsPath := s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	giveUpAt := time.Now().Add(busyKeyDeleteTimeout)
	entry, err := s3a.getObjectEntryRoutedByKey(bucket, object)
	for attempt := 1; ; attempt++ {
		switch {
		case errors.Is(err, filer_pb.ErrNotFound):
			entry = nil
		case err != nil && ifMatch == nil:
			glog.Warningf("routedSuspendedDelete: look up %s/%s on %s, falling back to lock: %v", bucket, object, owner, err)
			return 0, s3err.ErrNone, false
		case err != nil:
			glog.Errorf("routedSuspendedDelete: look up %s/%s on %s: %v", bucket, object, owner, err)
			return 0, s3err.ErrInternalError, true
		}

		req := &filer_pb.ObjectTransactionRequest{
			LockKey:            string(fullpath),
			RouteKey:           s3a.objectRouteKey(bucket, object),
			Condition:          ifMatch,
			ConditionAltKey:    versionsPath,
			ConditionPreferAlt: true,
			Mutations:          s3a.suspendedDeleteMutations(bucket, object, entry, worm, bypass),
		}
		if ifMatch != nil && isDirectoryMarkerOnly(entry) {
			req.ConditionKey = versionsPath // the marker is not what ifMatch is about
		}
		resp, txnErr := s3a.objectTxnOnFiler(context.Background(), owner, req)
		switch {
		case txnErr != nil && (ifMatch == nil || status.Code(txnErr) == codes.Unimplemented):
			glog.Warningf("routedSuspendedDelete: %s/%s on %s, falling back to lock: %v", bucket, object, owner, txnErr)
			return 0, s3err.ErrNone, false
		case txnErr != nil:
			glog.Errorf("routedSuspendedDelete: %s/%s on %s: %v", bucket, object, owner, txnErr)
			return 0, s3err.ErrInternalError, true
		case resp.ErrorCode == filer_pb.FilerError_READ_ONLY:
			return 0, s3err.ErrAccessDenied, true
		case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && resp.FailedMutation == nil:
			return 0, s3err.ErrPreconditionFailed, true
		case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && resp.GetFailedMutation() == 0:
			// The entry changed or is locked; the owner's entry tells below.
		case resp.ErrorCode == filer_pb.FilerError_BUCKET_DELETED:
			return 0, s3err.ErrNoSuchBucket, true
		case resp.Error != "" && ifMatch == nil && resp.GetFailedMutation() == 0:
			glog.Warningf("routedSuspendedDelete: %s/%s returned %q, falling back to lock", bucket, object, resp.Error)
			return 0, s3err.ErrNone, false
		case resp.Error != "":
			glog.Errorf("routedSuspendedDelete: %s/%s on %s returned %q", bucket, object, owner, resp.Error)
			return 0, s3err.ErrInternalError, true
		default:
			if last := req.Mutations[len(req.Mutations)-1]; last.GetEntry().GetIsDirectory() {
				// Without other keys below it, the directory goes too.
				if _, err := patchAnswer(s3a.objectTxnOnFiler(context.Background(), owner, &filer_pb.ObjectTransactionRequest{
					LockKey:   string(fullpath),
					RouteKey:  req.RouteKey,
					Condition: entryUnchanged(last.Entry),
					Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name}},
				})); err != nil {
					glog.V(2).Infof("routedSuspendedDelete: directory %s stays: %v", fullpath, err)
				}
			}
			return resp.LogTsNs, s3err.ErrNone, true
		}
		if attempt >= directoryMarkerRemoveAttempts {
			if err := pauseForBusyKey(ctx, attempt, giveUpAt); err != nil {
				glog.Errorf("routedSuspendedDelete: %s/%s on %s: %v", bucket, object, owner, err)
				return 0, s3err.ErrInternalError, true
			}
		}
		previous := entry
		probeCtx, cancel := s3a.routedProbeContext(owner)
		if owner == "" {
			entry, err = s3a.getEntry(dir, name)
		} else {
			entry, err = s3a.lookupEntryOnFiler(probeCtx, owner, dir, name)
		}
		cancel()
		if err == nil && worm && proto.Equal(previous, entry) {
			// Legal hold or retention in force on the null version.
			return 0, s3err.ErrAccessDenied, true
		}
	}
}

// suspendedDeleteMutations makes a null delete marker the latest version and
// deletes the null version, read as entry. The first mutation commits only while
// the entry is as read, and nothing is deleted when it is the marker of
// "<object>/". The null version goes last: with neither it nor a pointer, a read
// takes the version before it for the current one. A directory is stripped of it.
func (s3a *S3ApiServer) suspendedDeleteMutations(bucket, object string, entry *filer_pb.Entry, worm, bypass bool) []*filer_pb.ObjectMutation {
	fullpath := util.NewFullPath(s3a.bucketDir(bucket), object)
	dir, name := fullpath.DirAndName()
	versionsPath := s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	vdir, vname := util.FullPath(versionsPath).DirAndName()
	markerName := s3a.getVersionFileName("null")
	now := time.Now()
	marker := &filer_pb.Entry{
		Name: markerName,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    now.Unix(),
			Crtime:   now.Unix(),
			FileMode: uint32(0770),
			Uid:      filer_pb.OS_UID,
			Gid:      filer_pb.OS_GID,
		},
		Extended: map[string][]byte{
			s3_constants.ExtVersionIdKey:    []byte("null"),
			s3_constants.ExtDeleteMarkerKey: []byte("true"),
		},
	}
	pointer := &filer_pb.Entry{Extended: map[string][]byte{}}
	setCachedListMetadata(pointer, marker)
	pointer.Extended[s3_constants.ExtLatestVersionIdKey] = []byte("null")
	pointer.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(markerName)
	var cleared []string
	for _, key := range []string{s3_constants.ExtLatestVersionSizeKey, s3_constants.ExtLatestVersionMtimeKey, s3_constants.ExtLatestVersionETagKey,
		s3_constants.ExtLatestVersionOwnerKey, s3_constants.ExtLatestVersionIsDeleteMarker, s3_constants.ExtLatestVersionStorageClassKey, s3_constants.ExtNullVersionIsLatestKey} {
		if _, set := pointer.Extended[key]; !set {
			cleared = append(cleared, key)
		}
	}
	unchanged := entryUnchanged(entry)
	deletesNull := isNullVersionObject(entry, object) && !isDirectoryMarkerOnly(entry)
	if deletesNull {
		unchanged.Clauses = append(unchanged.Clauses, wormDeleteCondition(worm, bypass).GetClauses()...)
	}
	mutations := []*filer_pb.ObjectMutation{{
		Type: filer_pb.ObjectMutation_PUT, Directory: versionsPath, Entry: marker,
		Condition: unchanged, ConditionKey: string(fullpath),
	}}
	// Stamp the displaced latest before the pointer names the marker.
	if demote := s3a.latestDemotion(bucket, object, markerName, now.UnixNano()); demote != nil {
		mutations = append(mutations, demote)
	}
	mutations = append(mutations, &filer_pb.ObjectMutation{
		Type:           filer_pb.ObjectMutation_PATCH_EXTENDED,
		Directory:      vdir,
		Name:           vname,
		SetExtended:    pointer.Extended,
		DeleteExtended: cleared,
	})
	switch {
	case deletesNull && entry.IsDirectory:
		// Other keys may be nested under it.
		stripped := proto.Clone(entry).(*filer_pb.Entry)
		stripped.ClearDirectoryKeyObject()
		stripped.CommitTsNs = 0
		mutations = append(mutations, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: dir, Entry: stripped})
	case deletesNull:
		mutations = append(mutations, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: true})
	}
	return mutations
}

// routedDemoteNullVersion removes the null version from the entry as read on
// the owner: a directory, which other keys may be nested under, is stripped as
// the lock path's demote does, and a file is deleted. The write is guarded by
// ifMatch and by the entry it was derived from, so once the last nested key is
// gone a concurrent routed delete cannot pass the same check. It returns the
// commit's filer stamp.
func (s3a *S3ApiServer) routedDemoteNullVersion(owner pb.ServerAddress, bucket, object string, worm, bypass, metadataOnly bool, ifMatch *filer_pb.WriteCondition) (int64, s3err.ErrorCode) {
	fullpath := util.NewFullPath(s3a.bucketDir(bucket), object)
	dir, name := fullpath.DirAndName()
	entry, err := s3a.lookupEntryOnFiler(context.Background(), owner, dir, name)
	switch {
	case errors.Is(err, filer_pb.ErrNotFound):
		return 0, s3err.ErrPreconditionFailed
	case err != nil:
		glog.Errorf("routedDemoteNullVersion: %s/%s on %s: %v", bucket, object, owner, err)
		return 0, s3err.ErrInternalError
	case entry.IsDirectory && !entry.IsDirectoryKeyObject():
		return 0, s3err.ErrPreconditionFailed
	}
	guard := &filer_pb.WriteCondition{Clauses: append(slices.Clone(ifMatch.GetClauses()),
		&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: proto.Clone(entry).(*filer_pb.Entry)})}
	mutation := &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: !metadataOnly, Condition: guard}
	if entry.IsDirectory {
		entry.ClearDirectoryKeyObject()
		mutation = &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: dir, Entry: entry, Condition: guard}
	}
	resp, err := s3a.objectTxnOnFiler(context.Background(), owner, &filer_pb.ObjectTransactionRequest{
		LockKey:   string(fullpath),
		RouteKey:  s3a.objectRouteKey(bucket, object),
		Condition: wormDeleteCondition(worm, bypass),
		Mutations: []*filer_pb.ObjectMutation{mutation},
	})
	switch {
	case err != nil:
		glog.Errorf("routedDemoteNullVersion: %s/%s on %s: %v", bucket, object, owner, err)
		return 0, s3err.ErrInternalError
	case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
		if resp.FailedMutation != nil {
			return 0, s3err.ErrPreconditionFailed
		}
		return 0, s3err.ErrAccessDenied
	case resp.Error != "":
		glog.Errorf("routedDemoteNullVersion: %s/%s on %s returned %q", bucket, object, owner, resp.Error)
		return 0, failedChangeCode(transactionError(resp))
	default:
		return resp.LogTsNs, s3err.ErrNone
	}
}

// nullVersionCondition narrows If-Match: * to an entry that carries an
// object, reporting whether it did: a nested entry stripped of its null
// version stays behind as a plain directory, which IF_EXISTS still matches.
func nullVersionCondition(ifMatch *filer_pb.WriteCondition) (*filer_pb.WriteCondition, bool) {
	if ifMatch == nil {
		return nil, false
	}
	cond, narrowed := proto.Clone(ifMatch).(*filer_pb.WriteCondition), false
	for _, c := range cond.Clauses {
		if c.Kind == filer_pb.WriteCondition_IF_EXISTS {
			c.Kind, narrowed = filer_pb.WriteCondition_IF_OBJECT_EXISTS, true
		}
	}
	return cond, narrowed
}

// ownerRefusedNonEmpty reports a transaction whose delete mutation the owner
// refused because other keys are nested under the entry, before applying it.
func ownerRefusedNonEmpty(resp *filer_pb.ObjectTransactionResponse) bool {
	if resp.FailedMutation == nil {
		return false
	}
	msg := strings.TrimPrefix(resp.Error, fmt.Sprintf("mutation %d: ", *resp.FailedMutation))
	return errors.Is(filer.DeleteEntryError(msg), filer.ErrNonEmptyFolder)
}

// versionedFinalize flips the .versions latest pointer for a versioned PutObject:
// on the routed path RECOMPUTE_LATEST rides in the version file's PUT transaction,
// committing atomically under the object's per-path lock; off the ring
// updateLatestVersionInDirectory does it under the object write lock.
// versionsEntry is the .versions entry as read before the upload, nil for none.
func (s3a *S3ApiServer) versionedFinalize(ctx context.Context, bucket, object string, versionId *string, useInvertedFormat bool, versionsEntry *filer_pb.Entry) *putFinalize {
	versionsPath := s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	readAgain := false
	return &putFinalize{
		lockKey: s3a.toFilerPath(bucket, object),
		mutations: func() []*filer_pb.ObjectMutation {
			return []*filer_pb.ObjectMutation{s3a.latestPointerRecompute(bucket, object, useInvertedFormat, "", true)}
		},
		latestGuard: func() (string, *filer_pb.WriteCondition) {
			// The entry read before the upload mostly still holds. If not, the
			// commit is refused and asks again.
			if readAgain {
				var err error
				versionsEntry, err = s3a.getObjectScopedEntryRoutedByKey(bucket, object, s3a.bucketDir(bucket), object+s3_constants.VersionsFolder)
				if err != nil && !isObjectEntryMiss(err) {
					return "", nil
				}
				if err != nil {
					versionsEntry = nil
				}
			}
			readAgain = true
			return versionsPath, &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
				ExpectedEntry: versionsEntry,
			}}}
		},
		newVersion: func(entry *filer_pb.Entry) string {
			*versionId = generateVersionId(useInvertedFormat)
			entry.Name = s3a.getVersionFileName(*versionId)
			entry.Extended[s3_constants.ExtVersionIdKey] = []byte(*versionId)
			return s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder+"/"+entry.Name)
		},
		afterCreate: func(versionEntry *filer_pb.Entry) s3err.ErrorCode {
			if err := s3a.updateLatestVersionInDirectory(ctx, bucket, object, *versionId, s3a.getVersionFileName(*versionId), versionEntry); err != nil {
				glog.Errorf("putVersionedObject: failed to update latest version in directory: %v", err)
				if errors.Is(err, filer_pb.ErrBucketDeleted) {
					return s3err.ErrNoSuchBucket
				}
				return s3err.ErrInternalError
			}
			return s3err.ErrNone
		},
	}
}

// latestDemotion stamps noncurrent the version the .versions pointer names as
// read now, nil when the null version is current or the pointer names skip or
// nothing. A patch of an entry that is gone by commit time is a no-op.
func (s3a *S3ApiServer) latestDemotion(bucket, object, skip string, nowNs int64) *filer_pb.ObjectMutation {
	key := s3_constants.NormalizeObjectKey(object)
	prior, err := s3a.getObjectScopedEntryRoutedByKey(bucket, key, s3a.bucketDir(bucket), key+s3_constants.VersionsFolder)
	if err != nil || nullVersionIsLatest(prior) {
		return nil
	}
	prev := s3_constants.LatestVersionFileName(prior.Extended)
	if prev == "" || prev == skip {
		return nil
	}
	return &filer_pb.ObjectMutation{
		Type:        filer_pb.ObjectMutation_PATCH_EXTENDED,
		Directory:   s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder),
		Name:        prev,
		SetExtended: map[string][]byte{s3_constants.ExtNoncurrentSinceNsKey: []byte(strconv.FormatInt(nowNs, 10))},
	}
}

// latestVersionPointerKeys are what a .versions directory records of the latest version.
var latestVersionPointerKeys = []string{s3_constants.ExtLatestVersionIdKey, s3_constants.ExtLatestVersionFileNameKey,
	s3_constants.ExtLatestVersionSizeKey, s3_constants.ExtLatestVersionMtimeKey, s3_constants.ExtLatestVersionETagKey,
	s3_constants.ExtLatestVersionOwnerKey, s3_constants.ExtLatestVersionIsDeleteMarker, s3_constants.ExtLatestVersionStorageClassKey}

// suspendedNullFinalize makes the null version a routed PUT writes at the
// regular path current in the same transaction, so a conditional delete under
// that lock sees either the prior latest or the new null version, never the new
// data behind a stale pointer: the displaced latest is stamped noncurrent, the
// pointer cleared with the null version marked latest, and the null delete
// marker removed. Each is a no-op when its entry is absent.
func (s3a *S3ApiServer) suspendedNullFinalize(bucket, object string) []*filer_pb.ObjectMutation {
	versionsPath := s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	vdir, vname := util.FullPath(versionsPath).DirAndName()
	markerName := s3a.getVersionFileName("null")
	var mutations []*filer_pb.ObjectMutation
	if demote := s3a.latestDemotion(bucket, object, markerName, time.Now().UnixNano()); demote != nil {
		mutations = append(mutations, demote)
	}
	mutations = append(mutations,
		&filer_pb.ObjectMutation{
			Type:           filer_pb.ObjectMutation_PATCH_EXTENDED,
			Directory:      vdir,
			Name:           vname,
			SetExtended:    map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")},
			DeleteExtended: latestVersionPointerKeys,
		})
	// The key "<object>.versions/v_null" has its object there. Without an answer
	// the marker stays, which the null version at the regular path outranks.
	marker, err := s3a.getObjectScopedEntryRoutedByKey(bucket, object, versionsPath, markerName)
	if err == nil && versionIdFromEntry(marker) == "" || err != nil && !isObjectEntryMiss(err) {
		return mutations
	}
	return append(mutations, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: versionsPath, Name: markerName, IsDeleteData: true})
}

// finalizeSuspendedNullWrite retires the null delete marker a suspended DELETE left
// in .versions, so reads resolve the null version the caller just wrote at the
// regular path. Pointer first: clearing the marker while the pointer still names it
// makes reads rescan .versions and promote an older version. Call only once the
// write has committed — retiring the marker for a write that then fails republishes
// the deleted key.
//
// identityKey/identityValue name the extended attribute that marks the entry as the
// caller's write (an upload id, an etag). The cleanup commits only while the regular
// path still holds that write: a DELETE that landed in between owns the null slot, and
// retiring its marker would resurrect an older version under a key that was deleted.
// owner, when set, is the filer the write went to, so the check reads its own write
// back rather than a peer that may be behind.
func (s3a *S3ApiServer) finalizeSuspendedNullWrite(ctx context.Context, owner pb.ServerAddress, bucket, object, identityKey, identityValue string) error {
	fullpath := util.FullPath(s3a.toFilerPath(bucket, object))
	dir, name := fullpath.DirAndName()
	for attempt := 1; ; attempt++ {
		current, err := s3a.lookupEntryPreferringOwner(owner, dir, name)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return fmt.Errorf("re-read %s/%s: %w", bucket, object, err)
		}
		if current == nil || string(current.Extended[identityKey]) != identityValue {
			glog.V(2).Infof("finalizeSuspendedNullWrite: %s/%s superseded by a concurrent write", bucket, object)
			return nil
		}
		resp, err := s3a.objectTxnOnFiler(ctx, owner, &filer_pb.ObjectTransactionRequest{
			LockKey:   string(fullpath),
			RouteKey:  s3a.objectRouteKey(bucket, object),
			Condition: entryUnchanged(current),
			Mutations: s3a.suspendedNullFinalize(bucket, object),
		})
		if status.Code(err) == codes.Unimplemented {
			break
		}
		if _, err = patchAnswer(resp, err); status.Code(err) != codes.FailedPrecondition || attempt == 3 {
			return err
		}
	}

	// A filer without transactions takes the steps one by one.
	if err := s3a.updateIsLatestFlagsForSuspendedVersioning(ctx, bucket, object); err != nil {
		return err
	}
	// Best-effort: with the pointer gone the regular-path object already owns the
	// null slot, so a surviving marker is neither read nor listed.
	s3a.removeNullVersionFile(bucket, object)
	return nil
}
