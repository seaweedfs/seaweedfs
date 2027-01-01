package s3api

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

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
// looks at.
type replaceCheck struct {
	bucket, object string
	// path is the entry the write replaces, empty if it replaces none.
	path string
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

// newReplaceCheck decides on the tags of the object as it is now.
func (s3a *S3ApiServer) newReplaceCheck(r *http.Request, bucket, object, path string) (*replaceCheck, s3err.ErrorCode) {
	c := &replaceCheck{bucket: bucket, object: object, path: path}
	bucketPolicyOnTags := s3a.policyEngine != nil && (s3a.policyEngine.HasExistingObjectTagCondition(bucket, policy_engine.PolicyEffectDeny) ||
		s3a.policyEngine.HasExistingObjectTagCondition(bucket, policy_engine.PolicyEffectAllow))
	if policyReq, ok := r.Context().Value(policyRequestKey{}).(*http.Request); ok {
		r = policyReq
	}
	if !bucketPolicyOnTags && !policy_engine.ObjectTagUseNoted(r.Context()) {
		return c, s3err.ErrNone
	}
	c.policyReq = r.Clone(policy_engine.WithRequestTime(r.Context(), time.Now()))
	return c, s3a.decideOnCurrentTags(c)
}

// decideOnCurrentTags decides the policies again if the tags of the object are not
// those of the last decision.
func (s3a *S3ApiServer) decideOnCurrentTags(c *replaceCheck) s3err.ErrorCode {
	entry, err := s3a.resolveObjectEntry(c.bucket, c.object, "")
	if err != nil && !isObjectEntryMiss(err) {
		glog.Errorf("tags of %s/%s before it is replaced: %v", c.bucket, c.object, err)
		return s3err.ErrInternalError
	}
	if err != nil || entry == nil {
		c.decided = nil
		return s3err.ErrNone
	}
	tags := map[string][]byte{}
	for key, value := range entry.Extended {
		if strings.HasPrefix(key, s3_constants.AmzObjectTaggingPrefix) {
			tags[key] = value
		}
	}
	if c.decided != nil && maps.EqualFunc(tags, c.decided, slices.Equal) {
		return s3err.ErrNone
	}
	c.decided = tags
	return s3a.recheckPolicyWithObjectEntry(c.policyReq, c.bucket, c.object, string(s3_constants.ACTION_WRITE), entry.Extended, "replaceCheck")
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

// mayReplace is the check at the commit. The guard it returns has to hold on the
// replaced entry when the filer stores the new one, or else the answer is out of
// date. exact makes that the entry as it is now, which also lets a write replace an
// entry with lock attributes in a bucket without Object Lock.
func (s3a *S3ApiServer) mayReplace(c *replaceCheck, exact bool) (guard *filer_pb.WriteCondition, code s3err.ErrorCode) {
	// Read before the decisions, so that none is older than the entry of the guard.
	if c.path != "" {
		guard = wormDeleteCondition(true, false)
		if exact || c.policyReq != nil {
			dir, name := util.FullPath(c.path).DirAndName()
			stored, err := s3a.getObjectScopedEntryRoutedByKey(c.bucket, c.object, dir, name)
			if err != nil && !isObjectEntryMiss(err) {
				glog.Errorf("read %s before it is replaced: %v", c.path, err)
				return nil, s3err.ErrInternalError
			}
			guard = entryUnchanged(stored)
		}
	}
	if c.policyReq != nil {
		if code = s3a.decideOnCurrentTags(c); code != s3err.ErrNone {
			return nil, code
		}
	}
	if c.path != "" {
		if code = s3a.checkInPlaceWrite(c.bucket); code != s3err.ErrNone {
			return nil, code
		}
	}
	return guard, s3err.ErrNone
}

// joinGuard returns where a transaction of a single PUT carries guard: with the
// condition of the request, which the filer checks again in the store transaction
// that writes the entry, or without one on the PUT.
func joinGuard(cond, guard *filer_pb.WriteCondition) (request, put *filer_pb.WriteCondition) {
	if cond == nil || guard == nil {
		return cond, guard
	}
	return &filer_pb.WriteCondition{Clauses: slices.Concat(cond.Clauses, guard.Clauses)}, nil
}

// mayReplaceMarker is the check before a "<dir>/" marker is written, under the
// object write lock. Whether the marker that is there is locked is decided on the
// entry, if the bucket has Object Lock now.
func (s3a *S3ApiServer) mayReplaceMarker(c *replaceCheck) (objectLockEnabled bool, code s3err.ErrorCode) {
	if _, code = s3a.mayReplace(c, false); code != s3err.ErrNone {
		return false, code
	}
	objectLockEnabled, err := s3a.isObjectLockEnabled(c.bucket)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		glog.Errorf("object lock of bucket %s before %s is replaced: %v", c.bucket, c.object, err)
		return false, s3err.ErrInternalError
	}
	return objectLockEnabled, s3err.ErrNone
}
