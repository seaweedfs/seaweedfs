package s3api

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/security"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// LifecycleDelete executes one (rule, action) verdict: re-fetch, identity
// CAS, object-lock check, dispatch by kind. Errors surface as outcomes;
// reader cursors and pending state are the worker's concern.
func (s3a *S3ApiServer) LifecycleDelete(ctx context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest) (*s3_lifecycle_pb.LifecycleDeleteResponse, error) {
	if err := s3a.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.Bucket == "" || req.ObjectPath == "" {
		return blocked("FATAL_EVENT_ERROR: empty bucket or object_path"), nil
	}

	// MPU init lives at .uploads/<id>/; not handled by getObjectEntry.
	if req.ActionKind == s3_lifecycle_pb.ActionKind_ABORT_MPU {
		return s3a.lifecycleAbortMPU(ctx, req)
	}
	if !s3_constants.IsValidObjectKey(req.ObjectPath) {
		return noopResolved("INVALID_KEY"), nil
	}

	// the object "dir/" is the directory entry itself, whatever its history says
	folderObject := strings.HasSuffix(req.ObjectPath, "/") && req.VersionId == ""
	var entry *filer_pb.Entry
	var err error
	if folderObject {
		entry, err = s3a.fetchObjectEntryRequired(req.Bucket, req.ObjectPath)
	} else {
		entry, err = s3a.getObjectEntry(req.Bucket, req.ObjectPath, req.VersionId)
	}
	if req.ActionKind == s3_lifecycle_pb.ActionKind_EXPIRED_DELETE_MARKER && req.VersionId == "null" && isObjectEntryMiss(err) {
		// A suspended delete files its null marker apart from the null version.
		if entry, err = s3a.nullDeleteMarkerEntry(req.Bucket, req.ObjectPath); err == nil && entry == nil {
			err = ErrObjectNotFound
		}
	}
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, ErrObjectNotFound) || errors.Is(err, ErrVersionNotFound) || errors.Is(err, ErrLatestVersionNotFound) {
			return noopResolved("NOT_FOUND"), nil
		}
		glog.V(1).Infof("lifecycle: live fetch %s/%s@%s: %v", req.Bucket, req.ObjectPath, req.VersionId, err)
		return retryLater("TRANSPORT_ERROR: " + err.Error()), nil
	}

	if !identityMatches(computeEntryIdentity(entry), req.ExpectedIdentity) {
		return noopResolved("STALE_IDENTITY"), nil
	}

	return s3a.lifecycleDispatch(ctx, req, entry)
}

// LifecycleReady authorizes the caller as LifecycleDelete does and touches
// no bucket or object metadata.
func (s3a *S3ApiServer) LifecycleReady(ctx context.Context, _ *s3_lifecycle_pb.LifecycleReadyRequest) (*s3_lifecycle_pb.LifecycleReadyResponse, error) {
	if err := s3a.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	return &s3_lifecycle_pb.LifecycleReadyResponse{}, nil
}

func (s3a *S3ApiServer) lifecycleDispatch(ctx context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest, entry *filer_pb.Entry) (*s3_lifecycle_pb.LifecycleDeleteResponse, error) {
	metadataOnly := entryUsesMetadataOnlyDelete(entry)
	switch req.ActionKind {
	case s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS, s3_lifecycle_pb.ActionKind_EXPIRATION_DATE:
		if strings.HasSuffix(req.ObjectPath, "/") && req.VersionId == "" {
			return s3a.lifecycleDeleteFolderObject(ctx, req, entry), nil
		}
		// Current-version expiration: Enabled -> delete marker; Suspended
		// -> delete null + new marker; Off -> remove. Filer errors classify
		// as RETRY_LATER; the worker's budget promotes to BLOCKED.
		state, vErr := s3a.getVersioningState(req.Bucket)
		if vErr != nil {
			if errors.Is(vErr, filer_pb.ErrNotFound) {
				return noopResolved("BUCKET_NOT_FOUND"), nil
			}
			return retryLater("TRANSPORT_ERROR: versioning lookup: " + vErr.Error()), nil
		}
		// An enabled bucket only gains a delete marker, which a lock does not stop.
		if state != s3_constants.VersioningEnabled {
			if resp := s3a.lifecycleObjectLocked(req); resp != nil {
				return resp, nil
			}
		}
		// An unaddressed read already resolves the latest when enabled.
		if state == s3_constants.VersioningSuspended || (state == s3_constants.VersioningEnabled && req.VersionId != "") {
			if resp := s3a.lifecycleRequireLatest(req, entry); resp != nil {
				return resp, nil
			}
		}
		// Past the attempt deadline the worker may already be resending
		// this request, so a late marker write would stack a second one.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch state {
		case s3_constants.VersioningEnabled:
			marker, resp := s3a.lifecycleDeleteMarker(req.Bucket, req.ObjectPath, lifecycleAddressedVersion(req, entry))
			if resp != nil {
				return resp, nil
			}
			if marker == nil {
				return noopResolved("LATEST_IS_DELETE_MARKER"), nil
			}
			s3a.publishEvents(ctx, lifecycleOrigin(), *marker)
			return done(), nil
		case s3_constants.VersioningSuspended:
			// Marker first: the pointer outranks the null object, so the key
			// reads as deleted once it lands, and a null delete that fails
			// after it leaves a noncurrent version instead of exposing an
			// older one to a retry that then finds no null to expire.
			nullEntry, resp := s3a.lifecycleNullVersion(req, entry)
			if resp != nil {
				return resp, nil
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			marker, resp := s3a.lifecycleDeleteMarker(req.Bucket, req.ObjectPath, lifecycleAddressedVersion(req, entry))
			if resp != nil {
				return resp, nil
			}
			if marker != nil {
				// one event for the expiration: the marker that now hides the null version
				s3a.publishEvents(ctx, lifecycleOrigin(), *marker)
			}
			if nullEntry == nil {
				return done(), nil
			}
			// The marker already hides the null version: finish past the deadline.
			if _, resp := s3a.lifecycleDeleteNullVersion(context.WithoutCancel(ctx), req, nullEntry, metadataOnly); resp != nil && resp.Outcome == s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER {
				return resp, nil
			}
			return done(), nil
		default:
			if entry.IsPrefixObject() {
				return s3a.lifecycleDeletePrefixObject(ctx, req, entry), nil
			}
			err := s3a.WithFilerClient(false, func(c filer_pb.SeaweedFilerClient) error {
				return s3a.deleteUnversionedObjectWithClient(ctx, c, req.Bucket, req.ObjectPath, metadataOnly)
			})
			if err != nil {
				if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, ErrObjectNotFound) {
					return noopResolved("NOT_FOUND_AT_DELETE"), nil
				}
				return retryLater("TRANSPORT_ERROR: deleteUnversioned: " + err.Error()), nil
			}
			recordMetadataOnlyIf(metadataOnly, req)
			s3a.publishEvents(ctx, lifecycleOrigin(), s3notification.Event{Name: s3notification.EventLifecycleExpirationDelete, Bucket: req.Bucket, Key: req.ObjectPath})
			return done(), nil
		}

	case s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS,
		s3_lifecycle_pb.ActionKind_NEWER_NONCURRENT,
		s3_lifecycle_pb.ActionKind_EXPIRED_DELETE_MARKER:
		// EXPIRED_DELETE_MARKER targets the marker version itself.
		if req.VersionId == "" {
			return blocked("FATAL_EVENT_ERROR: version_id required for noncurrent / delete-marker delete"), nil
		}
		if resp := s3a.lifecycleObjectLocked(req); resp != nil {
			return resp, nil
		}
		// Latest-pointer guard for noncurrent kinds: refuse to delete
		// the version that the .versions/ directory currently points
		// to. The router can't always tell current from noncurrent
		// without sibling state, so the server checks here.
		if req.ActionKind == s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS ||
			req.ActionKind == s3_lifecycle_pb.ActionKind_NEWER_NONCURRENT {
			isLatest, lookupErr := s3a.isCurrentLatestVersion(req.Bucket, req.ObjectPath, req.VersionId)
			if lookupErr != nil {
				if isObjectEntryMiss(lookupErr) {
					return noopResolved("NOT_FOUND"), nil
				}
				return retryLater("TRANSPORT_ERROR: latest-pointer lookup: " + lookupErr.Error()), nil
			}
			if isLatest {
				return noopResolved("VERSION_IS_LATEST"), nil
			}
		}
		// Re-check sole-survivor: a fresh PUT can land between schedule
		// and dispatch. Identity-CAS upstream covers the marker bytes;
		// this covers the directory shape.
		if req.ActionKind == s3_lifecycle_pb.ActionKind_EXPIRED_DELETE_MARKER {
			outcome, err := s3a.checkSoleSurvivorMarker(ctx, req.Bucket, req.ObjectPath, req.VersionId)
			if outcome != nil || err != nil {
				return outcome, err
			}
		}
		// Route the version delete when an owner resolves: its recompute
		// repoints .versions while the file is removed, all on the filer the
		// routed reads consult. A routed failure retries rather than falling
		// back, where an absent entry would delete as success while the owner
		// still holds the version. Lifecycle never bypasses retention.
		versionDeleted := false
		var logTsNs int64
		nullMarker := req.VersionId == "null" && isDeleteMarkerEntry(entry)
		if owner := s3a.routableWriteOwner(req.Bucket, req.ObjectPath); owner != "" && nullMarker {
			// Suspended deletes routed to the owner skip the gateway lock, so
			// the marker is only deleted there, under its identity guard.
			guard := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
				ExpectedEntry: entry,
			}}}
			tsNs, code, settled := s3a.routedDeleteNullMarker(owner, req.Bucket, req.ObjectPath, false, guard)
			switch {
			case !settled:
				return retryLater("TRANSPORT_ERROR: routedDeleteNullMarker: owner did not settle"), nil
			case code == s3err.ErrNone:
				versionDeleted, logTsNs = true, tsNs
			case code == s3err.ErrPreconditionFailed:
				return noopResolved("STALE_IDENTITY"), nil
			default:
				return retryLater("TRANSPORT_ERROR: routedDeleteNullMarker: " + s3err.GetAPIError(code).Code), nil
			}
		} else if req.VersionId == "null" && !nullMarker {
			// The "null" version is the object entry, which a suspended PUT can
			// replace after the checks above.
			tsNs, resp := s3a.lifecycleDeleteNullVersion(ctx, req, entry, metadataOnly)
			if resp != nil {
				return resp, nil
			}
			versionDeleted, logTsNs = true, tsNs
		} else if owner != "" {
			worm, lockErr := s3a.isObjectLockEnabled(req.Bucket)
			if lockErr == nil {
				switch tsNs, code := s3a.routedDeleteSpecificVersion(owner, req.Bucket, req.ObjectPath, req.VersionId, worm && !isDeleteMarkerEntry(entry), false, metadataOnly, nil); code {
				case s3err.ErrNone:
					versionDeleted, logTsNs = true, tsNs
				case s3err.ErrAccessDenied:
					return retryLater("ACCESS_DENIED: deleteSpecificVersion: object lock"), nil
				default:
					return retryLater("TRANSPORT_ERROR: routedDeleteSpecificVersion: " + s3err.GetAPIError(code).Code), nil
				}
			}
		}
		if !versionDeleted {
			var err error
			if nullMarker {
				// A suspended delete rewrites the null marker in place, so only
				// the marker validated here is deleted, under the writers' lock.
				normalized := s3_constants.NormalizeObjectKey(req.ObjectPath)
				stale := false
				if code := s3a.withObjectWriteLock(req.Bucket, normalized, nil, func() s3err.ErrorCode {
					current, lookupErr := s3a.nullDeleteMarkerEntry(req.Bucket, req.ObjectPath)
					if lookupErr != nil {
						err = lookupErr
					} else if stale = current == nil || !identityMatches(computeEntryIdentity(current), computeEntryIdentity(entry)); !stale {
						err = s3a.deleteVersionFile(ctx, req.Bucket, normalized, req.VersionId, metadataOnly)
					}
					return s3err.ErrNone
				}); code != s3err.ErrNone {
					return retryLater("TRANSPORT_ERROR: object write lock: " + s3err.GetAPIError(code).Code), nil
				}
				if stale && err == nil {
					return noopResolved("STALE_IDENTITY"), nil
				}
			} else {
				err = s3a.deleteSpecificObjectVersion(ctx, req.Bucket, req.ObjectPath, req.VersionId, metadataOnly)
			}
			if err != nil {
				if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, ErrVersionNotFound) || errors.Is(err, ErrObjectNotFound) {
					return noopResolved("NOT_FOUND_AT_DELETE"), nil
				}
				return retryLater("TRANSPORT_ERROR: deleteSpecificVersion: " + err.Error()), nil
			}
		}
		recordMetadataOnlyIf(metadataOnly, req)
		s3a.publishEvents(ctx, lifecycleOrigin(), s3notification.Event{Name: s3notification.EventLifecycleExpirationDelete, Bucket: req.Bucket, Key: req.ObjectPath, VersionID: req.VersionId, LogTsNs: logTsNs})
		return done(), nil

	case s3_lifecycle_pb.ActionKind_ABORT_MPU:
		return blocked("FATAL_EVENT_ERROR: ABORT_MPU dispatched after fetch"), nil

	default:
		return blocked("FATAL_EVENT_ERROR: unknown action_kind " + req.ActionKind.String()), nil
	}
}

// lifecycleDeleteFolderObject expires the object "<dir>/" as DeleteObject removes
// it, versioned bucket or not; the directory stays while other keys are under it.
func (s3a *S3ApiServer) lifecycleDeleteFolderObject(ctx context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest, entry *filer_pb.Entry) *s3_lifecycle_pb.LifecycleDeleteResponse {
	if !isDirectoryMarkerOnly(entry) {
		return noopResolved("NOT_FOUND")
	}
	// no header asks to bypass retention
	r := (&http.Request{Header: http.Header{}}).WithContext(ctx)
	resolved := ""
	code := s3a.withObjectWriteLock(req.Bucket, req.ObjectPath, nil, func() s3err.ErrorCode {
		// PutObject takes the same lock and may have written the object again
		live, err := s3a.fetchObjectEntryRequired(req.Bucket, req.ObjectPath)
		switch {
		case errors.Is(err, filer_pb.ErrNotFound):
			resolved = "NOT_FOUND"
			return s3err.ErrNone
		case err != nil:
			glog.Warningf("lifecycleDeleteFolderObject: cannot read %s/%s: %v", req.Bucket, req.ObjectPath, err)
			return s3err.ErrInternalError
		case !identityMatches(computeEntryIdentity(live), req.ExpectedIdentity):
			resolved = "STALE_IDENTITY"
			return s3err.ErrNone
		}
		// the stale history goes with the key, but not versions with data in it
		return s3a.deleteDirectoryMarker(r, req.Bucket, req.ObjectPath, req, nil)
	})
	if resolved != "" {
		return noopResolved(resolved)
	}
	if code == s3err.ErrNoSuchKey {
		return noopResolved("STALE_IDENTITY")
	}
	if code == s3err.ErrNotImplemented {
		return noopResolved("NO_OBJECT_TRANSACTION")
	}
	if code == s3err.ErrPreconditionFailed {
		return noopResolved("HOLDS_VERSIONS")
	}
	if code == s3err.ErrAccessDenied {
		return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_SKIPPED_OBJECT_LOCK, Reason: "locked"}
	}
	if code != s3err.ErrNone {
		return retryLater("TRANSPORT_ERROR: deleteDirectoryMarker: " + s3err.GetAPIError(code).Code)
	}
	s3a.publishEvents(ctx, lifecycleOrigin(), s3notification.Event{Name: s3notification.EventLifecycleExpirationDelete, Bucket: req.Bucket, Key: req.ObjectPath})
	return done()
}

// lifecycleDeletePrefixObject removes an object that other keys are nested under
// as DeleteObject does, the directory staying for them. It commits only on the
// entry that was checked.
func (s3a *S3ApiServer) lifecycleDeletePrefixObject(ctx context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest, entry *filer_pb.Entry) *s3_lifecycle_pb.LifecycleDeleteResponse {
	unchanged := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
		Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
		ExpectedEntry: entry,
	}}}
	var logTsNs int64
	var err error
	code := s3a.withObjectWriteLock(req.Bucket, req.ObjectPath, nil, func() s3err.ErrorCode {
		// not "locked": the plain delete that would allow on a filer without
		// transactions does not check the entry
		logTsNs, err = s3a.deleteObjectKeyOnOwner(ctx, s3a.routableWriteOwner(req.Bucket, req.ObjectPath), nil, req.Bucket, req.ObjectPath, unchanged, false)
		return s3err.ErrNone
	})
	switch {
	case code != s3err.ErrNone:
		return retryLater("TRANSPORT_ERROR: object write lock: " + s3err.GetAPIError(code).Code)
	case errors.Is(err, errObjectPrecondition):
		return noopResolved("STALE_IDENTITY")
	case errors.Is(err, errNoObjectTransaction):
		return noopResolved("NO_OBJECT_TRANSACTION")
	case err != nil:
		return retryLater("TRANSPORT_ERROR: deleteObjectKey: " + err.Error())
	}
	s3a.publishEvents(ctx, lifecycleOrigin(), s3notification.Event{Name: s3notification.EventLifecycleExpirationDelete, Bucket: req.Bucket, Key: req.ObjectPath, LogTsNs: logTsNs})
	return done()
}

// lifecycleDeleteMarker writes an expiration's delete marker as a
// compare-and-set on the .versions pointer, skipping it when the latest is
// already a delete marker. An attempt the worker gave up on may still be
// running while its retry writes, so whichever commits second sees the marker.
// A non-empty expected is the version that passed the expiration checks; a
// different latest resolves the request as stale instead of hiding it.
func (s3a *S3ApiServer) lifecycleDeleteMarker(bucket, object, expected string) (marker *s3notification.Event, resp *s3_lifecycle_pb.LifecycleDeleteResponse) {
	normalized := s3_constants.NormalizeObjectKey(object)
	if s3a.objectWriteOwner(bucket, normalized) != "" {
		return s3a.lifecycleDeleteMarkerIf(bucket, object, normalized, expected)
	}
	// Off the ring the marker commits without the guard, so the pointer read
	// and the write serialize with other writers on the object write lock.
	code := s3a.withObjectWriteLock(bucket, normalized, nil, func() s3err.ErrorCode {
		marker, resp = s3a.lifecycleDeleteMarkerIf(bucket, object, normalized, expected)
		return s3err.ErrNone
	})
	if code != s3err.ErrNone {
		return nil, retryLater("TRANSPORT_ERROR: object write lock: " + s3err.GetAPIError(code).Code)
	}
	return marker, resp
}

// It returns the marker's event when it wrote one.
func (s3a *S3ApiServer) lifecycleDeleteMarkerIf(bucket, object, normalized, expected string) (*s3notification.Event, *s3_lifecycle_pb.LifecycleDeleteResponse) {
	for range 3 {
		pointer, err := s3a.getObjectScopedEntryRoutedByKey(bucket, normalized, s3a.bucketDir(bucket), normalized+s3_constants.VersionsFolder)
		if err != nil {
			if !isObjectEntryMiss(err) {
				return nil, retryLater("TRANSPORT_ERROR: latest-pointer lookup: " + err.Error())
			}
			pointer = nil
		}
		if pointer != nil && string(pointer.Extended[s3_constants.ExtLatestVersionIsDeleteMarker]) == "true" && !nullVersionIsLatest(pointer) {
			return nil, nil
		}
		if expected != "" && pointer != nil {
			if latest := pointerLatestVersion(pointer); latest != "" && latest != expected {
				return nil, noopResolved("VERSION_NOT_LATEST")
			}
		}
		guard := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
			ExpectedEntry: pointer,
		}}}
		versionId, logTsNs, err := s3a.createDeleteMarkerIf(bucket, object, guard, nil)
		if err != nil {
			if errors.Is(err, errLatestVersionChanged) {
				continue
			}
			return nil, retryLater("TRANSPORT_ERROR: createDeleteMarker: " + err.Error())
		}
		return &s3notification.Event{Name: s3notification.EventLifecycleExpirationDeleteMarkerCreated, Bucket: bucket, Key: object, VersionID: versionId, LogTsNs: logTsNs}, nil
	}
	return nil, retryLater("LATEST_CHANGED: createDeleteMarker")
}

// lifecycleNullVersion reads the null object the suspended expiration will
// delete. When it is the version validated for expiration, a different or
// missing entry resolves the request as stale.
func (s3a *S3ApiServer) lifecycleNullVersion(req *s3_lifecycle_pb.LifecycleDeleteRequest, validated *filer_pb.Entry) (*filer_pb.Entry, *s3_lifecycle_pb.LifecycleDeleteResponse) {
	nullEntry, err := s3a.getObjectEntryRoutedByKey(req.Bucket, req.ObjectPath)
	if err != nil && !isObjectEntryMiss(err) {
		return nil, retryLater("TRANSPORT_ERROR: null version lookup: " + err.Error())
	}
	if err != nil || !isNullVersionObject(nullEntry, req.ObjectPath) {
		nullEntry = nil
	}
	if lifecycleAddressedVersion(req, validated) == "null" && (nullEntry == nil || !identityMatches(computeEntryIdentity(nullEntry), computeEntryIdentity(validated))) {
		return nil, noopResolved("STALE_IDENTITY")
	}
	return nullEntry, nil
}

// lifecycleDeleteNullVersion deletes the null object and returns a nil
// response once it is gone. Only nullEntry is deleted: a null object written
// since is newer, stays, and resolves as STALE_IDENTITY. Lifecycle never
// bypasses retention.
func (s3a *S3ApiServer) lifecycleDeleteNullVersion(ctx context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest, nullEntry *filer_pb.Entry, metadataOnly bool) (int64, *s3_lifecycle_pb.LifecycleDeleteResponse) {
	if owner := s3a.routableWriteOwner(req.Bucket, req.ObjectPath); owner != "" {
		worm, lockErr := s3a.isObjectLockEnabled(req.Bucket)
		if lockErr != nil {
			return 0, retryLater("TRANSPORT_ERROR: object lock lookup: " + lockErr.Error())
		}
		guard := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
			ExpectedEntry: nullEntry,
		}}}
		switch tsNs, code, _ := s3a.routedDeleteNullVersion(owner, req.Bucket, req.ObjectPath, worm, false, metadataOnly, guard); code {
		case s3err.ErrNone:
			return tsNs, nil
		case s3err.ErrPreconditionFailed:
			return 0, noopResolved("STALE_IDENTITY")
		case s3err.ErrAccessDenied:
			return 0, retryLater("ACCESS_DENIED: deleteNullVersion: object lock")
		default:
			return 0, retryLater("TRANSPORT_ERROR: routedDeleteNullVersion: " + s3err.GetAPIError(code).Code)
		}
	}
	// Off the ring, writers serialize on the object write lock instead.
	dir, name := util.NewFullPath(s3a.bucketDir(req.Bucket), req.ObjectPath).DirAndName()
	var opErr error
	code := s3a.withObjectWriteLock(req.Bucket, req.ObjectPath, func() s3err.ErrorCode {
		current, err := s3a.getEntry(dir, name)
		switch {
		case errors.Is(err, filer_pb.ErrNotFound):
			return s3err.ErrPreconditionFailed
		case err != nil:
			opErr = err
			return s3err.ErrInternalError
		case !identityMatches(computeEntryIdentity(current), computeEntryIdentity(nullEntry)):
			return s3err.ErrPreconditionFailed
		}
		return s3err.ErrNone
	}, func() s3err.ErrorCode {
		if opErr = s3a.deleteSpecificObjectVersion(ctx, req.Bucket, req.ObjectPath, "null", metadataOnly); opErr != nil {
			return s3err.ErrInternalError
		}
		return s3err.ErrNone
	})
	switch {
	case code == s3err.ErrNone:
		return 0, nil
	case code == s3err.ErrPreconditionFailed:
		return 0, noopResolved("STALE_IDENTITY")
	case opErr != nil:
		return 0, retryLater("TRANSPORT_ERROR: deleteNullVersion: " + opErr.Error())
	default:
		return 0, retryLater("TRANSPORT_ERROR: deleteNullVersion: " + s3err.GetAPIError(code).Code)
	}
}

// pointerLatestVersion reads the latest version off a .versions pointer the
// way getLatestObjectVersion does: a named pointer with its file outranks the
// null object, the null-is-latest signal names the null version, and anything
// else leaves the latest to the caller's earlier read.
func pointerLatestVersion(pointer *filer_pb.Entry) string {
	id := string(pointer.GetExtended()[s3_constants.ExtLatestVersionIdKey])
	if id != "" && len(pointer.GetExtended()[s3_constants.ExtLatestVersionFileNameKey]) > 0 {
		return id
	}
	if nullVersionIsLatest(pointer) {
		return "null"
	}
	return ""
}

// lifecycleRequireLatest refuses a current-version expiration whose version
// is no longer the key's latest. A version file never changes, so the identity
// check cannot see a newer write.
func (s3a *S3ApiServer) lifecycleRequireLatest(req *s3_lifecycle_pb.LifecycleDeleteRequest, entry *filer_pb.Entry) *s3_lifecycle_pb.LifecycleDeleteResponse {
	latest, err := s3a.getLatestObjectVersion(req.Bucket, req.ObjectPath)
	if err != nil {
		if isObjectEntryMiss(err) {
			return noopResolved("NOT_FOUND")
		}
		return retryLater("TRANSPORT_ERROR: latest-version lookup: " + err.Error())
	}
	if versionIdOrNull(latest) != lifecycleAddressedVersion(req, entry) {
		return noopResolved("VERSION_NOT_LATEST")
	}
	return nil
}

// lifecycleObjectLocked refuses to remove a version held by retention or legal
// hold. Lifecycle never bypasses them, so the nil http.Request is never read.
func (s3a *S3ApiServer) lifecycleObjectLocked(req *s3_lifecycle_pb.LifecycleDeleteRequest) *s3_lifecycle_pb.LifecycleDeleteResponse {
	err := s3a.enforceObjectLockProtections(nil, req.Bucket, req.ObjectPath, req.VersionId, false)
	if err == nil {
		return nil
	}
	if !isObjectLocked(err) {
		glog.V(2).Infof("lifecycle: lock check failed %s/%s@%s: %v", req.Bucket, req.ObjectPath, req.VersionId, err)
		return retryLater("TRANSPORT_ERROR: lock check: " + err.Error())
	}
	glog.V(2).Infof("lifecycle: SKIPPED_OBJECT_LOCK %s/%s@%s: %v", req.Bucket, req.ObjectPath, req.VersionId, err)
	return &s3_lifecycle_pb.LifecycleDeleteResponse{
		Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_SKIPPED_OBJECT_LOCK,
		Reason:  err.Error(),
	}
}

func versionIdOrNull(e *filer_pb.Entry) string {
	if id := string(e.Extended[s3_constants.ExtVersionIdKey]); id != "" {
		return id
	}
	return "null"
}

func lifecycleAddressedVersion(req *s3_lifecycle_pb.LifecycleDeleteRequest, entry *filer_pb.Entry) string {
	if req.VersionId != "" {
		return req.VersionId
	}
	return versionIdOrNull(entry)
}

func (s3a *S3ApiServer) lifecycleAbortMPU(ctx context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest) (*s3_lifecycle_pb.LifecycleDeleteResponse, error) {
	// req.ObjectPath is `.uploads/<upload_id>` (set by the router from the
	// init directory's bucket-relative path); reject anything that isn't
	// exactly that shape so a malformed event can't escalate to a wider rm.
	const uploadsPrefix = s3_constants.MultipartUploadsFolder + "/"
	if !strings.HasPrefix(req.ObjectPath, uploadsPrefix) {
		return blocked("FATAL_EVENT_ERROR: ABORT_MPU object_path missing .uploads/ prefix"), nil
	}
	uploadID := req.ObjectPath[len(uploadsPrefix):]
	// Reject "." and ".." explicitly: util.JoinPath in the filer cleans
	// path components, so .uploads/.. would resolve to the bucket root.
	if uploadID == "" || uploadID == "." || uploadID == ".." || strings.ContainsRune(uploadID, '/') {
		return blocked("FATAL_EVENT_ERROR: ABORT_MPU object_path malformed: " + req.ObjectPath), nil
	}

	uploadsFolder := s3a.genUploadsFolder(req.Bucket)
	// Pre-check existence: filer.DeleteEntry suppresses ErrNotFound and
	// returns success, so without this check an already-aborted upload
	// would report DONE instead of the correct NOOP_RESOLVED.
	uploadEntry, err := s3a.getEntry(uploadsFolder, uploadID)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return noopResolved("NOT_FOUND"), nil
		}
		return retryLater("TRANSPORT_ERROR: getEntry: " + err.Error()), nil
	}
	if uploadEntry == nil {
		return noopResolved("NOT_FOUND"), nil
	}
	object := string(uploadEntry.Extended[s3_constants.ExtMultipartObjectKey])
	code := s3a.withObjectWriteLock(req.Bucket, object, nil, func() s3err.ErrorCode {
		_, code := s3a.removeUploadDir(req.Bucket, uploadID, object)
		return code
	})
	if code == s3err.ErrNone {
		return done(), nil
	}
	return retryLater("TRANSPORT_ERROR: removeUploadDir: " + s3err.GetAPIError(code).Code), nil
}

// pendingLatestPointerAge is the age up to which a delete marker can still be
// waiting for its writer to set the latest pointer.
const pendingLatestPointerAge = time.Minute

// checkSoleSurvivorMarker returns nil to proceed with the delete, or a
// terminal response when state has drifted: count != 1, the surviving
// entry is a different version, the .versions/ directory's latest
// pointer doesn't name versionId, or a bare null-version exists outside
// .versions/. A pointer missing next to a new marker is treated as
// retry-later — the create races with the directory metadata update. Next to
// an older one it was lost or cleared, and the sole version is the latest
// unless there is a null version. The pointer is not repaired on the way: that
// could take the word of a filer that misses the null version, and hide it.
// The versions, the pointer and the null version are read only on the object's
// write owner, where the delete commits: a filer that lags behind can miss a
// version, which the delete would make latest.
func (s3a *S3ApiServer) checkSoleSurvivorMarker(ctx context.Context, bucket, object, versionId string) (*s3_lifecycle_pb.LifecycleDeleteResponse, error) {
	bucketDir := s3a.bucketDir(bucket)
	normalized := s3_constants.NormalizeObjectKey(object)
	versionsName := normalized + s3_constants.VersionsFolder
	owner := s3a.routableWriteOwner(bucket, normalized)
	var entries []*filer_pb.Entry
	list := func(client filer_pb.SeaweedFilerClient) error {
		entries = nil
		return filer_pb.SeaweedList(ctx, client, bucketDir+"/"+versionsName, "", func(entry *filer_pb.Entry, _ bool) error {
			entries = append(entries, entry)
			return nil
		}, "", false, 2)
	}
	lookup := s3a.getEntry
	var err error
	if owner == "" {
		err = s3a.withFilerClient(ctx, false, list)
	} else {
		err = pb.WithGrpcFilerClient(false, 0, owner, s3a.option.GrpcDialOption, security.FilerAdminToken, list)
		lookup = func(dir, name string) (*filer_pb.Entry, error) {
			return s3a.lookupEntryOnFiler(ctx, owner, dir, name)
		}
	}
	if err != nil {
		if isObjectEntryMiss(err) {
			return noopResolved("NOT_FOUND"), nil
		}
		return retryLater("TRANSPORT_ERROR: sole-survivor list: " + err.Error()), nil
	}
	if len(entries) == 0 {
		return noopResolved("NOT_FOUND"), nil
	}
	if len(entries) > 1 {
		return noopResolved("NOT_SOLE_SURVIVOR"), nil
	}
	if versionId != "" && entries[0].GetName() != s3a.getVersionFileName(versionId) {
		return noopResolved("MARKER_REPLACED"), nil
	}
	// Latest-pointer check: createDeleteMarker writes the marker file
	// and then updates the parent directory's Extended map. Reading
	// before the second step lands would see count==1 but no pointer;
	// retry-later rather than mistakenly delete.
	versionsEntry, err := lookup(bucketDir, versionsName)
	if err != nil {
		if isObjectEntryMiss(err) {
			return noopResolved("NOT_FOUND"), nil
		}
		return retryLater("TRANSPORT_ERROR: latest-pointer lookup: " + err.Error()), nil
	}
	latest := string(versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey])
	if latest == "" {
		if time.Since(time.Unix(entries[0].GetAttributes().GetMtime(), 0)) < pendingLatestPointerAge {
			return retryLater("PENDING_LATEST_POINTER"), nil
		}
		latest = versionIdFromEntry(entries[0])
	}
	if latest != versionId {
		return noopResolved("MARKER_NOT_LATEST"), nil
	}
	// Null-version check: pre-versioning objects survive as the bare
	// <bucket>/<key>. Both regular files and explicit S3 directory-key
	// markers (object names ending in /) qualify; the listing path
	// (s3api_object_versioning.go processExplicitDirectory) treats both
	// as the null version. A file "dir" is not the key "dir/".
	bareEntry, err := lookup(util.NewFullPath(bucketDir, normalized).DirAndName())
	if err != nil {
		if isObjectEntryMiss(err) {
			return nil, nil
		}
		return retryLater("TRANSPORT_ERROR: null-version lookup: " + err.Error()), nil
	}
	if bareEntry.IsDirectoryKeyObject() || !bareEntry.IsDirectory && !strings.HasSuffix(normalized, "/") {
		return noopResolved("NULL_VERSION_PRESENT"), nil
	}
	return nil, nil
}

// isCurrentLatestVersion reports whether versionId is the version the
// .versions/ directory currently points to. SeaweedFS records the latest
// version on the parent directory's Extended map; without consulting it,
// a noncurrent-kind dispatch can't safely distinguish current from
// noncurrent and would risk deleting the live version. While the pointer
// names no version, reads return the "null" object, so it is the latest.
// The pointer commits on the object's write owner, so it is read there.
func (s3a *S3ApiServer) isCurrentLatestVersion(bucket, object, versionId string) (bool, error) {
	normalized := s3_constants.NormalizeObjectKey(object)
	entry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, normalized, s3a.bucketDir(bucket), normalized+s3_constants.VersionsFolder)
	if err != nil {
		return false, err
	}
	latest := pointerLatestVersion(entry)
	if latest == "" {
		latest = "null"
	}
	another := hasLatestVersionPointer(entry) && s3a.latestPointerVersionId(entry) == ""
	if !another {
		another, err = pointsToAnotherKey(func(dir, name string) (*filer_pb.Entry, error) {
			return s3a.getObjectScopedEntryRoutedByKey(bucket, normalized, dir, name)
		}, s3a.getVersionedObjectDir(bucket, normalized), entry)
		if err != nil {
			return false, err
		}
	}
	if another {
		read, err := s3a.getLatestObjectVersion(bucket, object)
		if err != nil {
			return false, err
		}
		latest = versionIdOrNull(read)
	}
	return latest == versionId, nil
}

// computeEntryIdentity captures (mtime, size, head fid, sorted-Extended hash):
// an overwrite changes mtime/size/fid; a metadata edit changes Extended; a
// snapshot-restore that preserves mtime+size still differs in head_fid.
func computeEntryIdentity(entry *filer_pb.Entry) *s3_lifecycle_pb.EntryIdentity {
	if entry == nil {
		return nil
	}
	id := &s3_lifecycle_pb.EntryIdentity{}
	if entry.Attributes != nil {
		// FuseAttributes splits the timestamp across Mtime (seconds) and
		// MtimeNs (nanosecond component); EntryIdentity.MtimeNs is the
		// combined nanoseconds-since-epoch value.
		id.MtimeNs = entry.Attributes.Mtime*int64(1e9) + int64(entry.Attributes.MtimeNs)
		id.Size = int64(entry.Attributes.FileSize)
	}
	if len(entry.GetChunks()) > 0 {
		id.HeadFid = entry.GetChunks()[0].GetFileIdString()
	}
	id.ExtendedHash = s3lifecycle.HashExtended(entry.Extended)
	return id
}

func identityMatches(live, want *s3_lifecycle_pb.EntryIdentity) bool {
	if want == nil {
		// No CAS witness (early bootstrap); skip.
		return true
	}
	if live == nil {
		return false
	}
	if live.MtimeNs != want.MtimeNs || live.Size != want.Size {
		return false
	}
	if live.HeadFid != want.HeadFid {
		return false
	}
	return bytes.Equal(live.ExtendedHash, want.ExtendedHash)
}

// entryUsesMetadataOnlyDelete reports whether the lifecycle delete path
// can skip per-chunk DeleteFile RPCs and rely on the volume's TTL to
// reclaim chunks. Per-write TTL stamping (PR 9377) sets Attributes.TtlSec
// on every entry whose lifecycle rule fits within volume TTL — observing
// a non-zero TtlSec on the live entry is the authoritative signal.
// Defensive nil-checks because the caller may be racing a concurrent
// rewrite that nil-ed Attributes briefly during meta-log replay.
func entryUsesMetadataOnlyDelete(entry *filer_pb.Entry) bool {
	return entry != nil && entry.Attributes != nil && entry.Attributes.TtlSec > 0
}

// recordMetadataOnlyIf bumps the metadata-only counter when on=true.
// Skipped when off so callers don't need a guard at every call site.
// rule_hash is hex-encoded so operators can group by rule when
// debugging; nil rule_hash collapses to the empty string.
func recordMetadataOnlyIf(on bool, req *s3_lifecycle_pb.LifecycleDeleteRequest) {
	if !on || req == nil {
		return
	}
	stats_collect.S3LifecycleMetadataOnlyCounter.WithLabelValues(req.Bucket, hex.EncodeToString(req.RuleHash)).Inc()
}

func done() *s3_lifecycle_pb.LifecycleDeleteResponse {
	return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE}
}
func noopResolved(reason string) *s3_lifecycle_pb.LifecycleDeleteResponse {
	return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, Reason: reason}
}
func blocked(reason string) *s3_lifecycle_pb.LifecycleDeleteResponse {
	return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_BLOCKED, Reason: reason}
}
func retryLater(reason string) *s3_lifecycle_pb.LifecycleDeleteResponse {
	return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, Reason: reason}
}
