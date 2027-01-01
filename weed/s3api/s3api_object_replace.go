package s3api

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// replaceAttempts bounds how often a write reads what it replaces again because
// it changed before the commit.
const replaceAttempts = 10

// replaceCheck decides, when a write commits, whether it may still replace what
// its key holds. The handlers decide that before the data arrives, which can take
// long: meanwhile the object can come under Object Lock, or get tags that a policy
// looks at, and the bucket can block public ACLs.
type replaceCheck struct {
	bucket, object string
	// path is the entry the write replaces, empty if it replaces none.
	path string
	// grants are those of the new object.
	grants []*s3.Grant
	// policyReq is set if a policy looks at the tags of the object, and decided are
	// the tags of the last decision, nil without an object.
	policyReq *http.Request
	decided   map[string][]byte
}

type policyRequestKey struct{}

// withPolicyRequest makes newReplaceCheck decide for policyReq instead of r, where
// that does not name the object or no longer has the headers that the caller sent.
func withPolicyRequest(r, policyReq *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), policyRequestKey{}, policyReq))
}

// replaceGuard has to hold when the filer stores the new entry, or else the decision
// of a replaceCheck is out of date.
type replaceGuard struct {
	// replaced has to hold on the entry that the write replaces.
	replaced *filer_pb.WriteCondition
	// current, if the tags were decided on in a bucket with versions, has to hold on
	// the entry at currentKey and, with versionsDir, on the one that is the latest.
	current                 *filer_pb.WriteCondition
	currentKey, versionsDir string
}

func (g replaceGuard) isSet() bool {
	return g.replaced != nil || g.current != nil
}

// inRequest returns the condition of a transaction for the current object, where cond
// is the one of the client and altKey the key it is checked on as well.
func (g replaceGuard) inRequest(cond *filer_pb.WriteCondition, altKey string) (request *filer_pb.WriteCondition, key, versionsDir string) {
	switch {
	case g.current == nil:
		return cond, "", altKey
	case g.versionsDir == "":
		// There is no object while the folder stays like this, so the answer of the
		// gateway for cond stays right as well.
		return g.current, g.currentKey, ""
	}
	return bothHold(cond, g.current), g.currentKey, g.versionsDir
}

func bothHold(a, b *filer_pb.WriteCondition) *filer_pb.WriteCondition {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &filer_pb.WriteCondition{Clauses: slices.Concat(a.Clauses, b.Clauses)}
}

// newReplaceCheck decides on the tags of the object as it is now.
func (s3a *S3ApiServer) newReplaceCheck(r *http.Request, bucket, object, path string) (*replaceCheck, s3err.ErrorCode) {
	c := &replaceCheck{bucket: bucket, object: object, path: path, grants: uploadGrants(r)}
	bucketPolicyOnTags := s3a.policyEngine != nil && (s3a.policyEngine.HasExistingObjectTagCondition(bucket, policy_engine.PolicyEffectDeny) ||
		s3a.policyEngine.HasExistingObjectTagCondition(bucket, policy_engine.PolicyEffectAllow))
	if policyReq, ok := r.Context().Value(policyRequestKey{}).(*http.Request); ok {
		r = policyReq
	}
	if !bucketPolicyOnTags && !policy_engine.ObjectTagUseNoted(r.Context()) {
		return c, s3err.ErrNone
	}
	c.policyReq = r.Clone(policy_engine.WithRequestTime(r.Context(), time.Now()))
	_, code := s3a.decideOnCurrentTags(c)
	return c, code
}

// decideOnCurrentTags decides the policies again if the tags of the object are not
// those of the last decision. It returns the guard on the entry that has them.
func (s3a *S3ApiServer) decideOnCurrentTags(c *replaceCheck) (guard replaceGuard, code s3err.ErrorCode) {
	guard, current, err := s3a.currentObjectGuard(c.bucket, c.object)
	if err != nil {
		glog.Errorf("tags of %s/%s before it is replaced: %v", c.bucket, c.object, err)
		return guard, s3err.ErrInternalError
	}
	if current == nil {
		c.decided = nil
		return guard, s3err.ErrNone
	}
	tags := map[string][]byte{}
	for key, value := range current.Extended {
		if strings.HasPrefix(key, s3_constants.AmzObjectTaggingPrefix) {
			tags[key] = value
		}
	}
	if c.decided != nil && maps.EqualFunc(tags, c.decided, slices.Equal) {
		return guard, s3err.ErrNone
	}
	c.decided = tags
	return guard, s3a.recheckPolicyWithObjectEntry(c.policyReq, c.bucket, c.object, string(s3_constants.ACTION_WRITE), current.Extended, "replaceCheck")
}

// currentObjectGuard returns the entry that holds the object now, nil if none does, as
// it is stored, and the guard that it still does.
func (s3a *S3ApiServer) currentObjectGuard(bucket, object string) (guard replaceGuard, current *filer_pb.Entry, err error) {
	read := func(key string) (*filer_pb.Entry, error) {
		dir, name := util.FullPath(key).DirAndName()
		entry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, object, dir, name)
		if err != nil && isObjectEntryMiss(err) {
			return nil, nil
		}
		return entry, err
	}
	object = s3_constants.NormalizeObjectKey(object)
	ownKey := strings.TrimSuffix(s3a.toFilerPath(bucket, object), "/")
	versioned, err := s3a.isVersioningConfigured(bucket)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return guard, nil, err
	}
	if !versioned {
		// The object is the entry that is replaced.
		current, err = read(ownKey)
		return replaceGuard{replaced: entryUnchanged(current)}, current, err
	}

	guard.currentKey, guard.versionsDir = ownKey, s3a.toFilerPath(bucket, object+s3_constants.VersionsFolder)
	latest, err := s3a.resolveObjectEntry(bucket, object, "")
	switch {
	case err == nil && isDeleteMarkerEntry(latest):
		// The filer takes a delete marker for no object.
		guard.current = entryUnchanged(nil)
		return guard, latest, nil
	case err == nil:
		if dir, versionFile := s3a.objectMetadataUpdateDirectory(bucket, object, true, "", latest); versionFile {
			guard.currentKey = dir + "/" + latest.Name
		}
	case !isObjectEntryMiss(err):
		return guard, nil, err
	default:
		folder, err := read(guard.versionsDir)
		if err != nil {
			return guard, nil, err
		}
		if folder != nil && !hasLatestVersionPointer(folder) && !nullVersionIsLatest(folder) {
			// The filer cannot tell which version is the latest here.
			return replaceGuard{current: entryUnchanged(folder), currentKey: guard.versionsDir}, nil, nil
		}
	}
	// Read again: the entry above can have a version id that is not stored.
	stored, err := read(guard.currentKey)
	if err != nil {
		return guard, nil, err
	}
	if latest != nil || isNullVersionObject(stored, object) {
		current = stored
	}
	if isBareDirectory(stored) && stored.GetAttributes().GetMime() == "" {
		stored = nil // no object for the filer either
	}
	guard.current = entryUnchanged(stored)
	return guard, current, nil
}

// checkInPlaceWrite refuses a write of the entry at the object's own path once the
// bucket has versioning enabled, as every bucket with Object Lock has: that entry
// is a version then, and sent again the request adds one.
func (s3a *S3ApiServer) checkInPlaceWrite(bucket string) s3err.ErrorCode {
	versioningState, err := s3a.getVersioningState(bucket)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return s3err.ErrInternalError
	}
	if versioningState == s3_constants.VersioningEnabled {
		return s3err.ErrOperationAborted
	}
	return s3err.ErrNone
}

// mayReplace is the check at the commit. The guard it returns goes with the write.
// exact makes the guard on the replaced entry the entry as it is now, which also lets
// a write replace one with lock attributes in a bucket without Object Lock.
func (s3a *S3ApiServer) mayReplace(c *replaceCheck, exact bool) (guard replaceGuard, code s3err.ErrorCode) {
	if code = s3a.mayStoreGrants(c.bucket, c.grants); code != s3err.ErrNone {
		return guard, code
	}
	if c.policyReq != nil {
		if guard, code = s3a.decideOnCurrentTags(c); code != s3err.ErrNone {
			return guard, code
		}
	}
	if c.path == "" {
		return guard, s3err.ErrNone
	}
	if guard.replaced == nil {
		guard.replaced = wormDeleteCondition(true, false)
		if exact || c.policyReq != nil {
			dir, name := util.FullPath(c.path).DirAndName()
			stored, err := s3a.getObjectScopedEntryRoutedByKey(c.bucket, c.object, dir, name)
			if err != nil && !isObjectEntryMiss(err) {
				glog.Errorf("read %s before it is replaced: %v", c.path, err)
				return guard, s3err.ErrInternalError
			}
			guard.replaced = entryUnchanged(stored)
		}
	}
	// After the read, so that it is not older than the entry of the guard.
	return guard, s3a.checkInPlaceWrite(c.bucket)
}

// joinGuard returns where a transaction of a single PUT carries guard: with the
// condition of the request, which the filer checks again in the store transaction
// that writes the entry, or without one on the PUT.
func joinGuard(cond, guard *filer_pb.WriteCondition) (request, put *filer_pb.WriteCondition) {
	if cond == nil || guard == nil {
		return cond, guard
	}
	return bothHold(cond, guard), nil
}

// mayReplaceMarker is the check before a "<dir>/" marker is written, under the
// object write lock. Whether the marker that is there is locked is decided on the
// entry, if the bucket has Object Lock now.
func (s3a *S3ApiServer) mayReplaceMarker(c *replaceCheck) (guard replaceGuard, objectLockEnabled bool, code s3err.ErrorCode) {
	if guard, code = s3a.mayReplace(c, false); code != s3err.ErrNone {
		return guard, false, code
	}
	objectLockEnabled, err := s3a.isObjectLockEnabledOnFiler(c.bucket)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		glog.Errorf("object lock of bucket %s before %s is replaced: %v", c.bucket, c.object, err)
		return guard, false, s3err.ErrInternalError
	}
	return guard, objectLockEnabled, s3err.ErrNone
}
