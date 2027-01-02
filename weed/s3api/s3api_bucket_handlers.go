package s3api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go/private/protocol/xml/xmlutil"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3bucket"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lifecycle_xml"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A bucket creation lists collections. The RPC carried no deadline, so a
// transient failure anywhere down the chain -- gateway to filer, filer to
// master, master to volume server -- held the S3 request open until the client
// gave up on it. The budget is taken outside the filer failover walk, so it
// covers the whole walk rather than granting each filer a fresh one.
const collectionListTimeout = 15 * time.Second

func (s3a *S3ApiServer) ListBucketsHandler(w http.ResponseWriter, r *http.Request) {

	glog.V(3).Infof("ListBucketsHandler")

	// Get authenticated identity from context (set by Auth middleware)
	// For unauthenticated requests, this returns empty string
	identityId := s3_constants.GetIdentityNameFromContext(r)

	// Get the full identity object for permission and ownership checks
	// This is especially important for JWT users whose identity is not in the identities list
	// Note: We store the full Identity object in context for simplicity. Future optimization
	// could use a lightweight, credential-free view (name, account, actions, principal ARN)
	// for better data minimization.
	var identity *Identity
	if s3a.iam.isEnabled() {
		// Try to get the full identity from context first (works for all auth types including JWT)
		if identityObj := s3_constants.GetIdentityFromContext(r); identityObj != nil {
			if id, ok := identityObj.(*Identity); ok {
				identity = id
			} else {
				glog.Warningf("ListBucketsHandler: identity object in context has unexpected type: %T", identityObj)
			}
		}
		// Fallback to looking up by name if not in context (backward compatibility)
		if identity == nil && identityId != "" {
			identity = s3a.iam.lookupByIdentityName(identityId)
		}
	}

	maxBuckets, prefix, startAfter, errCode := getListBucketsArgs(r.URL.Query())
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	var buckets []ListAllMyBucketsEntry
	var nextToken string
	var err error
	// Unauthenticated users should not see any buckets, unless auth is off:
	// then every request may use every bucket, so all of them are listed.
	if identity != nil {
		if fromIndex, granted := s3a.iam.canListBucketsFromOwnerIndex(r, identity); fromIndex && s3a.bucketOwnerIndexReady() {
			buckets, nextToken, err = s3a.listBucketsFromOwnerIndex(r, identity, granted, prefix, startAfter, maxBuckets)
		} else {
			buckets, nextToken, err = s3a.scanVisibleBuckets(r, identity, prefix, startAfter, maxBuckets)
		}
	} else if !s3a.iam.isEnabled() {
		buckets, nextToken, err = s3a.scanVisibleBuckets(r, nil, prefix, startAfter, maxBuckets)
	}
	if err != nil {
		glog.Errorf("ListBucketsHandler: %v", err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	response := ListAllMyBucketsResult{
		Owner: CanonicalUser{
			ID:          identityId,
			DisplayName: identityId,
		},
		Buckets:           ListAllMyBucketsList{Bucket: buckets},
		ContinuationToken: nextToken,
		Prefix:            prefix,
	}

	glog.V(3).Infof("ListBucketsHandler response: %+v", response)
	writeSuccessResponseXML(w, r, response)
}

const (
	// maxBucketsPerPage caps a single ListBuckets response, matching AWS.
	maxBucketsPerPage = 10000
	// bucketScanPageSize is the filer page size while scanning /buckets.
	bucketScanPageSize = 1000
)

func getListBucketsArgs(values url.Values) (maxBuckets int, prefix string, startAfter string, errCode s3err.ErrorCode) {
	maxBuckets = maxBucketsPerPage
	if v := values.Get("max-buckets"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxBucketsPerPage {
			return 0, "", "", s3err.ErrInvalidMaxBuckets
		}
		maxBuckets = n
	}
	prefix = values.Get("prefix")
	if v := values.Get("continuation-token"); v != "" {
		name, err := decodeContinuationToken(v)
		if err != nil {
			return 0, "", "", s3err.ErrInvalidContinuationToken
		}
		startAfter = name
	}
	return maxBuckets, prefix, startAfter, s3err.ErrNone
}

// The continuation token is the last returned bucket name, base64-encoded so
// clients treat it as opaque per the S3 API contract.
func encodeContinuationToken(bucket string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(bucket))
}

func decodeContinuationToken(token string) (string, error) {
	name, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(name) == 0 {
		return "", fmt.Errorf("invalid continuation token %q", token)
	}
	return string(name), nil
}

// bucketVisibleToIdentity reports whether ListBuckets should include the bucket:
// the identity owns it or has explicit permission to list it. It is an error if
// the bucket cannot be read to decide that.
func (s3a *S3ApiServer) bucketVisibleToIdentity(r *http.Request, bucket, owner string, identity *Identity) (bool, error) {
	if !s3a.iam.isEnabled() {
		return true, nil
	}
	// The query of ListBuckets is not about the bucket: ?location would name
	// another action, and its prefix is not one of keys.
	r = objectKeyPolicyRequest(r, http.MethodGet, bucket, "", "")
	if !identity.allowsPermissionBoundary(r, s3_constants.ACTION_LIST, bucket, "") {
		return false, nil
	}
	if isBucketOwnedByIdentity(owner, identity) {
		return true, nil
	}
	errCode := s3a.iam.VerifyActionPermission(r, identity, s3_constants.ACTION_LIST, bucket, "")
	if errCode == s3err.ErrInternalError {
		return false, fmt.Errorf("bucket %s cannot be read to check the access to it", bucket)
	}
	return errCode == s3err.ErrNone, nil
}

// scanVisibleBuckets pages through /buckets and collects up to maxBuckets
// entries visible to the identity, returning a continuation token when more
// remain. It never buffers the full bucket set.
func (s3a *S3ApiServer) scanVisibleBuckets(r *http.Request, identity *Identity, prefix, startAfter string, maxBuckets int) (buckets []ListAllMyBucketsEntry, nextToken string, err error) {
	startFrom := startAfter
	for len(buckets) <= maxBuckets {
		entries, isLast, listErr := s3a.list(s3a.option.BucketsPath, prefix, startFrom, false, bucketScanPageSize)
		if listErr != nil {
			return nil, "", listErr
		}
		if len(entries) == 0 {
			break
		}
		for _, entry := range entries {
			startFrom = entry.Name
			if !entry.IsDirectory || strings.HasPrefix(entry.Name, ".") {
				continue
			}
			visible, err := s3a.bucketVisibleToIdentity(r, entry.Name, bucketEntryOwner(entry), identity)
			if err != nil {
				return nil, "", err
			}
			if !visible {
				continue
			}
			buckets = append(buckets, ListAllMyBucketsEntry{
				Name:         entry.Name,
				CreationDate: time.Unix(entry.Attributes.Crtime, 0).UTC(),
			})
			if len(buckets) > maxBuckets {
				break
			}
		}
		if isLast || len(buckets) > maxBuckets {
			break
		}
	}
	if len(buckets) > maxBuckets {
		buckets = buckets[:maxBuckets]
		nextToken = encodeContinuationToken(buckets[maxBuckets-1].Name)
	}
	return buckets, nextToken, nil
}

// isBucketOwnedByIdentity checks if a bucket with the given owner id (its
// AmzIdentityId metadata) is owned by the given identity.
//
// Ownership rules:
// - Admin users: considered owners of all buckets
// - Non-admin users: own buckets whose owner id matches identity.Name or formerOwnerID
// - Buckets without owner metadata are not owned by anyone (except admins)
func isBucketOwnedByIdentity(owner string, identity *Identity) bool {
	if identity == nil {
		return false
	}

	// Admin users are considered owners of all buckets
	if identity.isAdmin() {
		return true
	}

	// Non-admin users with no name cannot own buckets.
	// This prevents misconfigured identities from matching buckets with empty owner IDs.
	return owner != "" && (owner == identity.Name || owner == identity.formerOwnerID)
}

func (s3a *S3ApiServer) PutBucketHandler(w http.ResponseWriter, r *http.Request) {

	// collect parameters
	bucket, _ := s3_constants.GetBucketAndObject(r)

	// Only bucket-level PUTs with a registered sub-resource route land in a
	// dedicated handler; anything else that reaches here is an operation we do
	// not implement, not a bare CreateBucket.
	if subresource, found := unroutedSubresource(r, nil); found {
		glog.V(1).Infof("unimplemented bucket PUT subresource ?%s", subresource)
		s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
		return
	}

	// validate the bucket name
	err := s3bucket.VerifyS3BucketName(bucket)
	if err != nil {
		glog.Errorf("put invalid bucket name: %v %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidBucketName)
		return
	}

	// Check if bucket already exists and handle ownership/settings
	// Get authenticated identity from context (secure, cannot be spoofed)
	currentIdentityId := s3_constants.GetIdentityNameFromContext(r)

	if _, errCode := putObjectACLValue(r, nil, s3_constants.AmzCannedAcl); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Parse any requested bucket ACL (canned ACL or grant headers) up front so it
	// can be validated, persisted on creation, and factored into the already-exists
	// response. A "private" canned ACL is the default and counts as no explicit ACL.
	requestHasACL := hasExplicitBucketACL(r)

	// Object Lock is set in the same call that creates the bucket.
	if onlyInQuery(r, s3_constants.AmzBucketObjectLockEnabled) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	objectLockEnabled := strings.EqualFold(r.Header.Get(s3_constants.AmzBucketObjectLockEnabled), "true")

	// Whether ACLs count in the bucket, and who owns what others upload.
	ownership := r.Header.Get(s3_constants.AmzObjectOwnership)
	if ownership != "" && !s3_constants.ValidateOwnership(ownership) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidArgument)
		return
	}
	if ownership == s3_constants.OwnershipBucketOwnerEnforced && requestHasACL {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidBucketAclWithObjectOwnership)
		return
	}
	tags, errCode := newBucketTags(r)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	// As in AWS, s3:CreateBucket alone does not allow these settings.
	var subresources []string
	if ownership != "" {
		subresources = append(subresources, "ownershipControls")
	}
	if requestHasACL {
		subresources = append(subresources, "acl")
	}
	if objectLockEnabled {
		subresources = append(subresources, "object-lock", "versioning")
	}
	if len(tags) > 0 {
		subresources = append(subresources, "tagging")
	}
	if s3a.iam.isEnabled() {
		for _, subresource := range subresources {
			if _, allowed := s3a.userCanAdminBucket(r, bucket, subresource); !allowed {
				s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
				return
			}
		}
	}

	var aclGrantsBytes []byte
	if requestHasACL {
		accountId := s3a.ownerAccountId(r)
		_, grants, errCode := ParseAndValidateAclHeaders(r, aclOwnerAccountManager{AccountManager: s3a.iam, ownerId: accountId}, "", accountId, accountId, false)
		if errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
		if len(grants) > 0 {
			grantsBytes, err := json.Marshal(grants)
			if err != nil {
				glog.Errorf("PutBucketHandler: marshal ACL grants for %s: %v", bucket, err)
				s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
				return
			}
			aclGrantsBytes = grantsBytes
		}
	}

	var metadataBytes []byte
	if len(tags) > 0 {
		if metadataBytes, err = (&BucketMetadata{Tags: tags}).marshal(); err != nil {
			glog.Errorf("PutBucketHandler: tags of %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
	}

	// Check collection existence first
	collectionExists := false
	if s3a.isTableBucket(bucket) {
		s3err.WriteErrorResponse(w, r, s3err.ErrBucketAlreadyExists)
		return
	}
	listCtx, cancelList := context.WithTimeout(r.Context(), collectionListTimeout)
	if err := s3a.withFilerClient(listCtx, false, func(client filer_pb.SeaweedFilerClient) error {
		if resp, err := client.CollectionList(listCtx, &filer_pb.CollectionListRequest{
			IncludeEcVolumes:     true,
			IncludeNormalVolumes: true,
		}); err != nil {
			return fmt.Errorf("list collections: %w", err)
		} else {
			for _, c := range resp.Collections {
				if s3a.getCollectionName(bucket) == c.Name {
					collectionExists = true
					break
				}
			}
		}
		return nil
	}); err != nil {
		// Advisory: the answer decides nothing below except whether to log that a
		// leftover collection is being reused. s3a.exists is what decides whether
		// the bucket already exists, so a listing that failed is no reason to
		// refuse the creation.
		glog.Warningf("PutBucketHandler: list collections for %s: %v", bucket, err)
	}
	cancelList()

	// Bucket already exists: report whether the caller already owns it or the
	// name is taken / the request conflicts.
	if exist, err := s3a.exists(s3a.option.BucketsPath, bucket, true); err == nil && exist {
		errCode := s3a.existingBucketError(r, bucket, currentIdentityId, requestHasACL)
		if errCode == s3err.ErrBucketAlreadyOwnedByYou {
			s3a.healBucketOwnerIndex(bucket, currentIdentityId)
		}
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// If collection exists but bucket directory doesn't, this is an inconsistent state
	// that can occur when a previous bucket deletion partially completed (collection
	// deletion failed but directory deletion succeeded, or volumes were recreated),
	// or another client uses a collection of that name.
	// Proceed to create the missing bucket directory. The filer keeps the collection
	// when this bucket is deleted.
	if collectionExists {
		glog.Warningf("PutBucketHandler: collection exists but bucket directory missing for %s, recovering by creating bucket directory", bucket)
	}

	// Capture any Object Lock configuration error from within the callback
	// The mkdir callback doesn't support returning errors, so we capture it here
	var objectLockSetupError error

	// Create the folder for bucket with all settings atomically
	// This ensures Object Lock configuration is set in the same CreateEntry call,
	// preventing race conditions where the bucket exists without Object Lock enabled
	var bucketCrtime int64
	formerNs := s3a.bucketCopies.get(bucket).stamp()
	if err := s3a.mkdirExclusive(s3a.option.BucketsPath, bucket, func(entry *filer_pb.Entry) {
		bucketCrtime = entry.Attributes.Crtime

		// Set bucket owner
		s3a.setBucketOwner(r, nil)(entry)

		// Persist a requested non-default ACL so GetBucketAcl and idempotent
		// recreation observe it (private is the default and is not stored).
		if len(aclGrantsBytes) > 0 {
			if entry.Extended == nil {
				entry.Extended = make(map[string][]byte)
			}
			entry.Extended[s3_constants.ExtAmzAclKey] = aclGrantsBytes
		}

		if ownership != "" {
			if entry.Extended == nil {
				entry.Extended = make(map[string][]byte)
			}
			entry.Extended[s3_constants.ExtOwnershipKey] = []byte(ownership)
		}

		if len(metadataBytes) > 0 {
			entry.Content = metadataBytes
		}

		// Set Object Lock configuration atomically during bucket creation
		if objectLockEnabled {
			glog.V(3).Infof("PutBucketHandler: enabling Object Lock and Versioning for bucket %s atomically", bucket)

			if entry.Extended == nil {
				entry.Extended = make(map[string][]byte)
			}

			// Enable versioning (required for Object Lock)
			entry.Extended[s3_constants.ExtVersioningKey] = []byte(s3_constants.VersioningEnabled)

			// Create and store Object Lock configuration
			objectLockConfig := &ObjectLockConfiguration{
				ObjectLockEnabled: s3_constants.ObjectLockEnabled,
			}
			if err := StoreObjectLockConfigurationInExtended(entry, objectLockConfig); err != nil {
				glog.Errorf("PutBucketHandler: failed to store Object Lock config for bucket %s: %v", bucket, err)
				objectLockSetupError = err
				// Note: The entry will still be created, but we'll roll it back below
			} else {
				glog.V(3).Infof("PutBucketHandler: set ObjectLockConfig for bucket %s: %+v", bucket, objectLockConfig)
			}
		}
	}); err != nil {
		// If mkdir failed because another request created the bucket concurrently,
		// return the appropriate already-exists error instead of InternalError.
		if exist, checkErr := s3a.exists(s3a.option.BucketsPath, bucket, true); checkErr == nil && exist {
			glog.V(3).Infof("PutBucketHandler: bucket %s was created concurrently", bucket)
			// From the entry itself, not the bucket registry: the pre-check
			// above has just cached this name as not found, so in the race this
			// branch exists for the registry would still say "no table bucket".
			if concurrentEntryIsForeign(s3a.getEntry(s3a.option.BucketsPath, bucket)) {
				s3err.WriteErrorResponse(w, r, s3err.ErrBucketAlreadyExists)
				return
			}
			s3a.rereadBucket(bucket, 0)
			errCode := s3a.existingBucketError(r, bucket, currentIdentityId, requestHasACL)
			if errCode == s3err.ErrBucketAlreadyOwnedByYou {
				s3a.healBucketOwnerIndex(bucket, currentIdentityId)
			}
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
		if errors.Is(err, filer_pb.ErrBucketNameTaken) {
			glog.V(1).Infof("PutBucketHandler: %v", err)
			s3err.WriteErrorResponse(w, r, s3err.ErrBucketAlreadyExists)
			return
		}
		glog.Errorf("PutBucketHandler mkdir: %v", err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	// If Object Lock setup failed, roll back the bucket creation
	// This ensures we don't leave a bucket without the requested Object Lock configuration
	if objectLockSetupError != nil {
		glog.Errorf("PutBucketHandler: rolling back bucket %s creation due to Object Lock setup failure: %v", bucket, objectLockSetupError)
		if deleteErr := s3a.rm(context.Background(), s3a.option.BucketsPath, bucket, true, true); deleteErr != nil {
			glog.Errorf("PutBucketHandler: failed to rollback bucket %s after Object Lock setup failure: %v", bucket, deleteErr)
		}
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	// The checks above cached the name as not found, and what is cached of a
	// former bucket of this name no longer counts.
	s3a.rereadBucket(bucket, formerNs)

	// Index the bucket under its owner; the metadata subscription would catch
	// up eventually, but writing here keeps ListBuckets read-your-writes.
	if currentIdentityId != "" {
		if err := s3a.addBucketToOwnerIndex(currentIdentityId, bucket, bucketCrtime); err != nil {
			glog.Warningf("PutBucketHandler: owner index add %s/%s: %v", currentIdentityId, bucket, err)
		}
	}

	w.Header().Set("Location", "/"+bucket)
	writeSuccessResponseEmpty(w, r)
}

// healBucketOwnerIndex re-creates the owner index entry for a bucket the
// caller owns, repairing holes left by crashes between bucket creation and
// index write.
func (s3a *S3ApiServer) healBucketOwnerIndex(bucket, identityId string) {
	if identityId == "" {
		return
	}
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone || config.IdentityId != identityId {
		return
	}
	if err := s3a.addBucketToOwnerIndex(identityId, bucket, config.Crtime); err != nil {
		glog.V(1).Infof("owner index heal %s/%s: %v", identityId, bucket, err)
	}
}

func (s3a *S3ApiServer) DeleteBucketHandler(w http.ResponseWriter, r *http.Request) {

	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("DeleteBucketHandler %s", bucket)

	// Same as PutBucketHandler: a query key no DELETE route claimed is an
	// unimplemented subresource, not a bare DeleteBucket.
	if subresource, found := unroutedSubresource(r, nil); found {
		glog.V(1).Infof("unimplemented bucket DELETE subresource ?%s", subresource)
		s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
		return
	}
	// The teardown below retries, and a failover walk repeats it once per
	// filer, so the backoff comes out of one allowance held here.
	r = r.WithContext(withFilerRetryBudget(r.Context(), filerRetryRequestBudget))

	if s3a.isTableBucket(bucket) {
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// Check if bucket has object lock enabled
	bucketConfig, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// If object lock is enabled, check for objects with active locks
	if bucketConfig.ObjectLockConfig != nil {
		hasLockedObjects, checkErr := s3a.hasObjectsWithActiveLocks(r.Context(), bucket)
		if checkErr != nil {
			glog.Errorf("DeleteBucketHandler: failed to check for locked objects in bucket %s: %v", bucket, checkErr)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
		if hasLockedObjects {
			glog.V(3).Infof("DeleteBucketHandler: bucket %s has objects with active object locks, cannot delete", bucket)
			s3err.WriteErrorResponse(w, r, s3err.ErrBucketNotEmpty)
			return
		}
	}

	if !s3a.option.AllowDeleteBucketNotEmpty {
		if hasUserObjects, err := s3a.bucketHasUserObjects(r.Context(), bucket); err != nil {
			glog.Errorf("failed to list bucket %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		} else if hasUserObjects {
			s3err.WriteErrorResponse(w, r, s3err.ErrBucketNotEmpty)
			return
		}
	}

	if !s3a.iam.untrackInFlight(r) {
		return
	}
	// The filer resolves and drops the bucket's collection inside the delete;
	// it keeps a shared one rather than risk another bucket's volumes.
	holdsLockedObject := false
	var deleted *filer_pb.DeleteEntryResponse
	err := retryFilerOp(r.Context(), "rm bucket "+bucket, func() error {
		return s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			var err error
			deleted, err = filer_pb.DoRemoveRequest(r.Context(), client, &filer_pb.DeleteEntryRequest{
				Directory:            s3a.option.BucketsPath,
				Name:                 bucket,
				IsDeleteData:         true, // what a kept collection would hold on to
				IsRecursive:          true,
				IgnoreRecursiveError: true,
				// one can be stored behind the checks above
				RefuseObjectLocked: true,
			})
			if holdsLockedObject = status.Code(err) == codes.FailedPrecondition; holdsLockedObject {
				return nil // an answer: neither sent again nor to another filer
			}
			return err
		})
	})
	if err != nil {
		glog.Errorf("DeleteBucketHandler: delete bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	if holdsLockedObject {
		s3err.WriteErrorResponse(w, r, s3err.ErrBucketNotEmpty)
		return
	}

	if owner := bucketConfig.IdentityId; owner != "" {
		if err := s3a.removeBucketFromOwnerIndex(owner, bucket); err != nil {
			glog.Warningf("DeleteBucketHandler: owner index remove %s/%s: %v", owner, bucket, err)
		}
	}

	// Clean up bucket-related caches, locks, and metrics after successful deletion
	s3a.removeBucketCopy(bucket, deleted.GetMetadataEvent())
	stats_collect.DeleteBucketMetrics(bucket)

	s3a.PruneBucketActions(bucket)

	s3err.WriteEmptyResponse(w, r, http.StatusNoContent)
}

// PruneBucketActions removes the identity actions that were scoped to a deleted
// bucket via s3.configure. It uses a bounded background context so the cleanup
// survives client disconnect; the bucket is already gone and this is best-effort
// bookkeeping.
func (s3a *S3ApiServer) PruneBucketActions(bucket string) {
	if s3a.iam == nil {
		return
	}
	if kept, err := s3a.otherBucketHasName(bucket); err != nil || kept {
		glog.Warningf("keep the IAM actions for bucket %s: another one has its name: %v, error: %v", bucket, kept, err)
		return
	}
	pruneCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := s3a.iam.PruneBucketFromConfiguration(pruneCtx, bucket); err != nil {
		glog.Errorf("failed to prune IAM actions for deleted bucket %s: %v", bucket, err)
	}
}

// otherBucketHasName tells whether a bucket is left after one of the name was
// deleted: table buckets do not follow the configured folder, so an S3 bucket
// and a table bucket can share a name, and actions do not say which they mean.
func (s3a *S3ApiServer) otherBucketHasName(bucket string) (bool, error) {
	if s3a.option.BucketsPath == s3tables.TablesPath {
		return false, nil
	}
	for _, dir := range []string{s3a.option.BucketsPath, s3tables.TablesPath} {
		entry, err := s3a.getEntry(dir, bucket)
		if errors.Is(err, filer_pb.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		if dir == s3a.option.BucketsPath || s3tables.IsTableBucketEntry(entry) {
			return true, nil
		}
	}
	return false, nil
}

// bucketSettleTimeout bounds the wait for filers that disagree about an object.
const bucketSettleTimeout = 5 * time.Second

// bucketHasUserObjects checks whether a bucket contains any user objects.
// Empty directories left behind by deleted objects and the .uploads staging
// folder do not count as user objects; stored versions inside a <key>.versions
// directory do.
//
// Filers with their own stores follow each other with a delay, and an object is
// written and deleted on the filer that owns its key. So all filers are asked,
// and an object that its owner does not have is either on its way there or
// deleted: which one shows when the filers agree. Until then it counts.
func (s3a *S3ApiServer) bucketHasUserObjects(ctx context.Context, bucket string) (bool, error) {
	settleCtx, cancel := context.WithTimeout(ctx, bucketSettleTimeout)
	defer cancel()
	for {
		dir, name, err := s3a.findUserObject(ctx, bucket)
		if err != nil || name == "" {
			return false, err
		}
		object := strings.TrimPrefix(dir+"/"+name, s3a.bucketDir(bucket)+"/")
		if key, isVersion := strings.CutSuffix(dir, s3_constants.VersionsFolder); isVersion {
			object = strings.TrimPrefix(key, s3a.bucketDir(bucket)+"/")
		}
		owner := s3a.routableWriteOwner(bucket, object)
		if owner == "" {
			return true, nil
		}
		entry, err := s3a.lookupEntryOnFiler(settleCtx, owner, dir, name)
		isGone := errors.Is(err, filer_pb.ErrNotFound) || err == nil && entry.IsDirectory && !entry.IsDirectoryKeyObject()
		if !isGone {
			return true, nil
		}
		select {
		case <-settleCtx.Done():
			return true, nil
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// findUserObject returns an object that any filer lists in the bucket, or no name.
func (s3a *S3ApiServer) findUserObject(ctx context.Context, bucket string) (dir, name string, err error) {
	root := s3a.bucketDir(bucket)
	dir, name, err = firstUserObject(root, func(dir, startFrom string, limit uint32) ([]*filer_pb.Entry, bool, error) {
		return s3a.list(dir, "", startFrom, false, limit)
	})
	if err != nil || name != "" || s3a.filerClient == nil {
		return
	}
	filers := s3a.filerClient.GetAllFilers()
	if len(filers) == 1 {
		return
	}
	// The current one too: it may be another than the one listed above.
	var mu sync.Mutex
	var asking sync.WaitGroup
	for _, filer := range filers {
		if s3a.silentFilers.has(filer) {
			continue // but not one that was only slow: it may have the object
		}
		asking.Go(func() {
			foundDir, foundName, askErr := firstUserObject(root, func(dir, startFrom string, limit uint32) ([]*filer_pb.Entry, bool, error) {
				return s3a.listOnFiler(ctx, filer, dir, startFrom, limit)
			})
			if askErr != nil {
				// a filer that is down does not keep buckets from being deleted
				glog.Warningf("look for objects of bucket %s on filer %s: %v", bucket, filer, askErr)
				return
			}
			if foundName != "" {
				mu.Lock()
				dir, name = foundDir, foundName
				mu.Unlock()
			}
		})
	}
	asking.Wait()
	if name == "" {
		err = ctx.Err() // then the filers were not all asked
	}
	return
}

// listOnFiler also returns what the filer listed before an error, in any attempt.
// SeaweedList would hold the last entry back until the listing goes on or ends.
func (s3a *S3ApiServer) listOnFiler(ctx context.Context, filer pb.ServerAddress, dir, startFrom string, limit uint32) (entries []*filer_pb.Entry, isLast bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, bucketAskTimeout)
	defer cancel()
	err = listRetry(dir, func() error {
		var listed []*filer_pb.Entry
		err := s3a.onConnectedFiler(ctx, filer, func(client filer_pb.SeaweedFilerClient) error {
			stream, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{Directory: dir, StartFromFileName: startFrom, Limit: limit})
			if err != nil {
				return err
			}
			for {
				resp, err := stream.Recv()
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				if resp.Entry != nil {
					listed = append(listed, resp.Entry)
				}
			}
		})
		if err != nil {
			entries = append(entries, listed...)
			return err
		}
		entries = listed
		return nil
	})
	return entries, len(entries) < int(limit), err
}

// firstUserObject walks the directories under root until it finds an object.
func firstUserObject(root string, list func(dir, startFrom string, limit uint32) (entries []*filer_pb.Entry, isLast bool, err error)) (inDir, name string, err error) {
	dirs := []string{root}
	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]
		startFrom := ""
		// Start with a small batch — most non-empty buckets have a real object
		// early; switch to larger batches to page through quickly.
		limit := uint32(10)
		for {
			entries, isLast, err := list(dir, startFrom, limit)
			for _, entry := range entries { // also those before an error
				startFrom = entry.Name
				if entry.Name == "" || entry.Name == "." || entry.Name == ".." || strings.Contains(entry.Name, "/") {
					continue
				}
				if !entry.IsDirectory {
					return dir, entry.Name, nil
				}
				// An explicit directory object counts even under a reserved name.
				if entry.IsDirectoryKeyObject() {
					return dir, entry.Name, nil
				}
				// Multipart staging folders are invisible to object listing at
				// every level, so they never count. A <key>.versions directory
				// is descended into since it may still hold stored versions.
				if entry.Name == s3_constants.MultipartUploadsFolder {
					continue
				}
				dirs = append(dirs, dir+"/"+entry.Name)
			}
			if isFilerNotFound(err) {
				break // the directory was deleted between listing and walking it
			}
			if err != nil {
				return "", "", err
			}
			if isLast || len(entries) == 0 {
				break
			}
			limit = 1000
		}
	}
	return "", "", nil
}

// hasObjectsWithActiveLocks checks if any objects in the bucket have active retention or legal hold
// Delegates to the shared HasObjectsWithActiveLocks function in object_lock_utils.go
func (s3a *S3ApiServer) hasObjectsWithActiveLocks(ctx context.Context, bucket string) (bool, error) {
	bucketPath := s3a.option.BucketsPath + "/" + bucket
	var hasLocks bool
	var checkErr error

	err := s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		hasLocks, checkErr = HasObjectsWithActiveLocks(ctx, client, bucketPath)
		return checkErr
	})
	if err != nil {
		return false, err
	}
	return hasLocks, nil
}

func (s3a *S3ApiServer) HeadBucketHandler(w http.ResponseWriter, r *http.Request) {

	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("HeadBucketHandler %s", bucket)

	if _, err := s3a.getBucketEntry(bucket); err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		glog.Errorf("HeadBucketHandler: failed to get bucket entry for %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	w.Header().Set(s3err.BucketRegionHeader, s3err.BucketRegion())
	writeSuccessResponseEmpty(w, r)
}

func (s3a *S3ApiServer) checkBucket(r *http.Request, bucket string) s3err.ErrorCode {
	// Use cached bucket config instead of direct getEntry call (optimization)
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		return errCode
	}

	//if iam is enabled, the access was already checked before
	if s3a.iam.isEnabled() {
		return s3err.ErrNone
	}
	if !s3a.hasAccess(r, config.IdentityId) {
		return s3err.ErrAccessDenied
	}
	return s3err.ErrNone
}

// ErrAutoCreatePermissionDenied is returned when a user lacks permission to auto-create buckets
var ErrAutoCreatePermissionDenied = errors.New("permission denied - requires Admin permission")

// ErrAutoCreateDisabled is returned when bucket auto-creation is disabled by configuration
var ErrAutoCreateDisabled = errors.New("bucket auto-creation is disabled")

// ErrInvalidBucketName is returned when a bucket name doesn't meet S3 naming requirements
var ErrInvalidBucketName = errors.New("invalid bucket name")

// existingBucketError returns the error for a PutBucket whose target bucket
// already exists: BucketAlreadyOwnedByYou for an idempotent recreate by the
// owner, or BucketAlreadyExists when the name is owned by someone else or the
// request conflicts with the existing bucket (a different Object Lock setting,
// or an ACL on the request or the existing bucket).
func (s3a *S3ApiServer) existingBucketError(r *http.Request, bucket, currentIdentityId string, requestHasACL bool) s3err.ErrorCode {
	entry, err := s3a.getEntry(s3a.option.BucketsPath, bucket)
	if err != nil {
		// We just observed the bucket exists but can't read it; report it as taken.
		glog.Errorf("PutBucketHandler: failed to read existing bucket %s: %v", bucket, err)
		return s3err.ErrBucketAlreadyExists
	}

	var existingOwnerId string
	if entry.Extended != nil {
		if id, ok := entry.Extended[s3_constants.AmzIdentityId]; ok {
			existingOwnerId = string(id)
		}
	}

	// Different owner: the name is taken in the shared namespace.
	if existingOwnerId != "" && existingOwnerId != currentIdentityId && !isFormerOwner(r, existingOwnerId) {
		glog.V(3).Infof("PutBucketHandler: bucket %s owned by %s, requested by %s", bucket, existingOwnerId, currentIdentityId)
		return s3err.ErrBucketAlreadyExists
	}

	// Same owner (or an unowned bucket the caller can claim). Recreating your own
	// bucket is idempotent and returns BucketAlreadyOwnedByYou, unless the request
	// conflicts with the existing bucket: a different Object Lock setting, or an ACL
	// on the request or the existing bucket.
	// (s3-tests: test_bucket_create_exists vs test_bucket_recreate_*_acl.)
	if requestHasACL {
		return s3err.ErrBucketAlreadyExists
	}

	objectLockRequested := strings.EqualFold(r.Header.Get(s3_constants.AmzBucketObjectLockEnabled), "true")
	bucketConfig, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		// Can't read the existing bucket's settings, so we can't tell whether this
		// recreate conflicts; surface the failure instead of assuming idempotency.
		glog.Errorf("PutBucketHandler: failed to get bucket config for %s: %v", bucket, errCode)
		return errCode
	}
	currentObjectLockEnabled := bucketConfig.ObjectLockConfig != nil &&
		bucketConfig.ObjectLockConfig.ObjectLockEnabled == s3_constants.ObjectLockEnabled
	if objectLockRequested != currentObjectLockEnabled || len(bucketConfig.ACL) > 0 {
		glog.V(3).Infof("PutBucketHandler: bucket %s already exists", bucket)
		return s3err.ErrBucketAlreadyExists
	}

	glog.V(3).Infof("PutBucketHandler: bucket %s already owned by requester", bucket)
	return s3err.ErrBucketAlreadyOwnedByYou
}

// hasExplicitBucketACL reports whether the request carries an explicit, non-default
// bucket ACL via a canned ACL header (other than "private") or grant headers.
func hasExplicitBucketACL(r *http.Request) bool {
	if canned := r.Header.Get(s3_constants.AmzCannedAcl); canned != "" && !strings.EqualFold(canned, s3_constants.CannedAclPrivate) {
		return true
	}
	for _, h := range []string{s3_constants.AmzAclFullControl, s3_constants.AmzAclRead, s3_constants.AmzAclReadAcp, s3_constants.AmzAclWrite, s3_constants.AmzAclWriteAcp} {
		if r.Header.Get(h) != "" {
			return true
		}
	}
	return false
}

// setBucketOwner creates a function that sets the bucket owner from the request
// context, falling back to an already-verified identity when authentication did
// not go through the middleware that records it there.
func (s3a *S3ApiServer) setBucketOwner(r *http.Request, verified *Identity) func(entry *filer_pb.Entry) {
	currentIdentityId := s3_constants.GetIdentityNameFromContext(r)
	if identityObj := s3_constants.GetIdentityFromContext(r); identityObj != nil {
		if identity, ok := identityObj.(*Identity); ok && s3a.iam != nil &&
			s3a.iam.identityAnonymous != nil && identity.Name == s3a.iam.identityAnonymous.Name {
			currentIdentityId = ""
		}
	}
	// Record the canonical account id too so GetBucketAcl can report the bucket
	// owner instead of whoever is reading (e.g. an admin or another account).
	// Nothing is recorded when auth is off (client-supplied header, untrusted)
	// or for the anonymous account: those buckets report the admin fallback.
	accountId := r.Header.Get(s3_constants.AmzAccountId)
	if verified != nil && s3a.iam != nil && s3a.iam.identityAnonymous != nil &&
		verified.Name == s3a.iam.identityAnonymous.Name {
		verified = nil
	}
	if currentIdentityId == "" && verified != nil {
		currentIdentityId = verified.Name
	}
	if accountId == "" && verified != nil && verified.Account != nil {
		accountId = verified.Account.Id
	}
	if accountId == AccountAnonymous.Id || (s3a.iam != nil && !s3a.iam.isEnabled()) {
		accountId = ""
	}
	return func(entry *filer_pb.Entry) {
		if currentIdentityId == "" && accountId == "" {
			return
		}
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		if currentIdentityId != "" {
			entry.Extended[s3_constants.AmzIdentityId] = []byte(currentIdentityId)
		}
		if accountId != "" {
			entry.Extended[s3_constants.ExtAmzOwnerKey] = []byte(accountId)
		}
	}
}

// autoCreateBucket creates a bucket if it doesn't exist, setting the owner from the request context
// Only identities that may administer the named bucket are allowed to auto-create it
func (s3a *S3ApiServer) autoCreateBucket(r *http.Request, bucket string) error {
	// Validate the bucket name before auto-creating
	if err := s3bucket.VerifyS3BucketName(bucket); err != nil {
		return fmt.Errorf("auto-create bucket %s: %w", bucket, errors.Join(ErrInvalidBucketName, err))
	}

	if !s3a.option.AutoCreateBucket {
		return fmt.Errorf("auto-create bucket %s: %w", bucket, ErrAutoCreateDisabled)
	}

	// Check if user may administer this bucket
	adminIdentity, allowed := s3a.userCanAdminBucket(r, bucket, "")
	if !allowed {
		return fmt.Errorf("auto-create bucket %s: %w", bucket, ErrAutoCreatePermissionDenied)
	}

	var bucketCrtime int64
	var ownerId string
	formerNs := s3a.bucketCopies.get(bucket).stamp()
	if err := s3a.mkdirExclusive(s3a.option.BucketsPath, bucket, func(entry *filer_pb.Entry) {
		bucketCrtime = entry.Attributes.Crtime
		s3a.setBucketOwner(r, adminIdentity)(entry)
		ownerId = bucketEntryOwner(entry)
	}); err != nil {
		// In case of a race condition where another request created the bucket
		// in the meantime, check for existence before returning an error.
		if exist, err2 := s3a.exists(s3a.option.BucketsPath, bucket, true); err2 != nil {
			glog.Warningf("autoCreateBucket: failed to check existence for bucket %s: %v", bucket, err2)
			return fmt.Errorf("failed to auto-create bucket %s: %w", bucket, errors.Join(err, err2))
		} else if exist {
			entry, getErr := s3a.getEntry(s3a.option.BucketsPath, bucket)
			if getErr != nil {
				glog.Warningf("autoCreateBucket: failed to get entry for existing bucket %s: %v", bucket, getErr)
				return fmt.Errorf("failed to auto-create bucket %s: %w", bucket, errors.Join(err, getErr))
			}
			if concurrentEntryIsForeign(entry, nil) {
				// A table bucket carries no S3 owner and must not gain one —
				// or a write intended for a missing plain bucket.
				s3a.rereadBucket(bucket, 0)
				return fmt.Errorf("auto-create bucket %s: name taken by a table bucket: %w", bucket, err)
			}
			// The bucket exists, which is fine. However, we should ensure it has an owner.
			// If it was created by a concurrent request that didn't set an owner,
			// we'll set it here to ensure consistency.
			if entry.Extended == nil || len(entry.Extended[s3_constants.AmzIdentityId]) == 0 {
				// No owner set, assign current admin as owner
				var owner string
				if updateErr := s3a.updateBucketEntry(r.Context(), bucket, func(entry *filer_pb.Entry) error {
					if owner = ""; concurrentEntryIsForeign(entry, nil) || len(entry.Extended[s3_constants.AmzIdentityId]) > 0 {
						return nil
					}
					s3a.setBucketOwner(r, adminIdentity)(entry)
					owner = bucketEntryOwner(entry)
					return nil
				}); updateErr != nil {
					glog.Warningf("autoCreateBucket: failed to set owner for existing bucket %s: %v", bucket, updateErr)
				} else {
					glog.V(1).Infof("Set owner for existing bucket %s (created by concurrent request)", bucket)
					if owner != "" {
						if indexErr := s3a.addBucketToOwnerIndex(owner, bucket, entry.Attributes.Crtime); indexErr != nil {
							glog.Warningf("autoCreateBucket: owner index add %s/%s: %v", owner, bucket, indexErr)
						}
					}
				}
			}
			// Remove bucket from negative cache — it exists now
			s3a.rereadBucket(bucket, 0)
			return nil
		}
		return fmt.Errorf("failed to auto-create bucket %s: %w", bucket, err)
	}

	s3a.rereadBucket(bucket, formerNs)

	if ownerId != "" {
		if err := s3a.addBucketToOwnerIndex(ownerId, bucket, bucketCrtime); err != nil {
			glog.Warningf("autoCreateBucket: owner index add %s/%s: %v", ownerId, bucket, err)
		}
	}

	glog.V(1).Infof("Auto-created bucket %s", bucket)
	return nil
}

// handleAutoCreateBucket attempts to auto-create a bucket and writes appropriate error responses
// Returns true if the bucket was created successfully or already exists, false if an error was written
func (s3a *S3ApiServer) handleAutoCreateBucket(w http.ResponseWriter, r *http.Request, bucket, object, handlerName string) bool {
	if err := s3a.autoCreateBucket(r, bucket); err != nil {
		glog.Warningf("%s: %v", handlerName, err)
		// Check for specific errors to return appropriate S3 error codes
		if errors.Is(err, ErrAutoCreateDisabled) || errors.Is(err, filer_pb.ErrBucketNameTaken) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else if errors.Is(err, ErrInvalidBucketName) {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidBucketName)
		} else if errors.Is(err, ErrAutoCreatePermissionDenied) {
			s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		} else {
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return false
	}
	if code := s3a.checkNewBucket(r, object); code != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, code)
		return false
	}
	return true
}

// hasAccess checks the caller against the identity recorded at bucket
// creation; buckets with no recorded identity are open to any caller.
func (s3a *S3ApiServer) hasAccess(r *http.Request, bucketIdentityId string) bool {
	// Check if user is properly authenticated as admin through IAM system
	if s3a.isUserAdmin(r) {
		return true
	}

	if bucketIdentityId == "" {
		return true
	}

	// Get authenticated identity from context (secure, cannot be spoofed)
	identityId := s3_constants.GetIdentityNameFromContext(r)
	if identityId != bucketIdentityId {
		glog.V(3).Infof("hasAccess: %s != %s", identityId, bucketIdentityId)
		return false
	}
	return true
}

// isUserAdmin securely checks if the authenticated user is an admin
// This validates admin status through proper IAM authentication, not spoofable headers
func (s3a *S3ApiServer) isUserAdmin(r *http.Request) bool {
	// Reuse the identity the Auth middleware stored; re-authenticating here would
	// fail once the request body has been read.
	if identityObj := s3_constants.GetIdentityFromContext(r); identityObj != nil {
		if identity, ok := identityObj.(*Identity); ok {
			return identity != nil && identity.isAdmin()
		}
	}
	if s3a.iam == nil {
		return false
	}
	// Use a minimal admin action to authenticate and check admin status
	adminAction := Action("Admin")
	identity, errCode := s3a.iam.authRequest(r, adminAction)
	if errCode != s3err.ErrNone {
		return false
	}

	// Check if the authenticated identity has admin privileges
	return identity != nil && identity.isAdmin()
}

// userCanAdminBucket securely checks if the authenticated identity may
// administer the named bucket: a global Admin, or a bucket-scoped grant such
// as "Admin:prefix*" matching the bucket name — the same rule explicit
// CreateBucket already enforces, including attached IAM policy denies.
// The verified identity is returned so callers can attribute ownership even
// when no middleware recorded it in the request context.
func (s3a *S3ApiServer) userCanAdminBucket(r *http.Request, bucket, subresource string) (*Identity, bool) {
	if identityObj := s3_constants.GetIdentityFromContext(r); identityObj != nil {
		if identity, ok := identityObj.(*Identity); ok {
			return identity, s3a.verifyBucketAdmin(r, identity, bucket, subresource)
		}
	}
	if s3a.iam == nil {
		return nil, false
	}
	identity, errCode := s3a.iam.authRequest(r, s3_constants.ACTION_ADMIN)
	if errCode != s3err.ErrNone {
		return nil, false
	}
	return identity, s3a.verifyBucketAdmin(r, identity, bucket, subresource)
}

// verifyBucketAdmin evaluates bucket administration as s3:CreateBucket, or as
// the action of PUT /bucket?subresource, through the same policy-aware path
// explicit creation uses: a synthesized PUT /bucket request makes attached IAM
// policies resolve (and deny) against the bucket ARN regardless of the real
// request's method or query.
func (s3a *S3ApiServer) verifyBucketAdmin(r *http.Request, identity *Identity, bucket, subresource string) bool {
	if identity == nil {
		return false
	}
	if s3a.iam == nil {
		return identity.CanDo(s3_constants.ACTION_ADMIN, bucket, "")
	}
	adminReq := objectKeyPolicyRequest(r, http.MethodPut, bucket, "", "")
	if subresource != "" {
		query := adminReq.URL.Query()
		query.Set(subresource, "")
		adminReq.URL.RawQuery = query.Encode()
	} else {
		// These headers are for the object of the upload, not for the bucket it creates.
		adminReq.Header = r.Header.Clone()
		for _, name := range []string{s3_constants.AmzCannedAcl, s3_constants.AmzAclFullControl, s3_constants.AmzAclRead, s3_constants.AmzAclReadAcp,
			s3_constants.AmzAclWrite, s3_constants.AmzAclWriteAcp, s3_constants.AmzObjectOwnership, s3_constants.AmzBucketObjectLockEnabled} {
			adminReq.Header.Del(name)
		}
	}
	return s3a.iam.VerifyActionPermission(adminReq, identity, s3_constants.ACTION_ADMIN, bucket, "") == s3err.ErrNone
}

// isBucketPublicRead checks if a bucket allows anonymous read access based on its cached ACL status
func (s3a *S3ApiServer) isBucketPublicRead(bucket string) bool {
	// Get bucket configuration which contains cached public-read status
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		glog.V(4).Infof("isBucketPublicRead: failed to get bucket config for %s: %v", bucket, errCode)
		return false
	}

	glog.V(4).Infof("isBucketPublicRead: bucket=%s, IsPublicRead=%v", bucket, config.IsPublicRead)
	// Return the cached public-read status (no JSON parsing needed)
	return config.IsPublicRead
}

// isPublicReadGrants checks if the grants allow public read access
func isPublicReadGrants(grants []*s3.Grant) bool {
	for _, grant := range grants {
		if grant.Grantee != nil && grant.Grantee.URI != nil && grant.Permission != nil {
			// Check for AllUsers group with Read permission
			if *grant.Grantee.URI == s3_constants.GranteeGroupAllUsers &&
				(*grant.Permission == s3_constants.PermissionRead || *grant.Permission == s3_constants.PermissionFullControl) {
				return true
			}
		}
	}
	return false
}

// buildResourceARN builds a resource ARN from bucket and object
// Used by the policy engine wrapper
func buildResourceARN(bucket, object string) string {
	// An already-ARN resource (IAM management actions authorize against
	// arn:aws:iam::...) passes through; no bucket name can contain ':'.
	if strings.HasPrefix(bucket, "arn:") {
		return bucket
	}
	if object == "" || object == "/" {
		return fmt.Sprintf("arn:aws:s3:::%s", bucket)
	}
	// Remove leading slash if present
	object = strings.TrimPrefix(object, "/")
	return fmt.Sprintf("arn:aws:s3:::%s/%s", bucket, object)
}

// AuthWithPublicRead allows anonymous reads granted by bucket policies or ACLs,
// deferring object ACL decisions until the GET/HEAD handler selects its entry. A
// caller with credentials that allow no more may read what everyone may.
func (s3a *S3ApiServer) AuthWithPublicRead(handler http.HandlerFunc, action Action) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scrubInternalHeaders(r)
		bucket, object := s3_constants.GetBucketAndObject(r)
		if objectRequest, deferred := s3a.deferAnonymousObjectRead(r, action, bucket, object); deferred {
			handler(w, objectRequest)
			return
		}
		authType := getRequestAuthType(r)
		isAnonymous := s3a.iam.isAnonymousRequest(r)

		glog.V(4).Infof("AuthWithPublicRead: bucket=%s, object=%s, authType=%v, isAnonymous=%v", bucket, object, authType, isAnonymous)

		// An object read that was not deferred names a subresource: what its bucket
		// grants to the public says nothing about it.
		decidedOnEntry := object != "" && s3a.iam.isEnabled() && !isSOSAPIObject(strings.TrimPrefix(object, "/"))

		// For anonymous requests, check if bucket allows public read via bucket policies or ACLs
		if isAnonymous && !decidedOnEntry {
			// Loading the bucket config on a cache miss also refreshes the
			// compiled policy, so a remotely deleted policy cannot leave a
			// stale verdict in the engine.
			if errCode := s3a.iam.loadBucketPolicy(bucket); errCode != s3err.ErrNone {
				s3err.WriteErrorResponse(w, r, errCode)
				return
			}
			isPublic := s3a.isBucketPublicRead(bucket)
			glog.V(4).Infof("AuthWithPublicRead: bucket=%s, isPublicACL=%v", bucket, isPublic)

			// Object requests are re-evaluated inside Get/HeadObjectHandler
			// once the entry is fetched, where tag conditions like
			// s3:ExistingObjectTag/<key> can resolve correctly. Only
			// bucket-level requests (List, HeadBucket) rely on this check alone.
			if isPublic && object != "" {
				glog.V(3).Infof("AuthWithPublicRead: allowing anonymous access to public-read bucket %s (ACL)", bucket)
				handler(w, r)
				return
			}

			principal := "*" // Anonymous principal
			// Evaluate bucket policy (objectEntry nil - not yet fetched)
			allowed, evaluated, err := s3a.policyEngine.EvaluatePolicy(bucket, object, string(action), principal, r, nil, nil)
			if err != nil {
				// SECURITY: Fail-close on policy evaluation errors
				// If we can't evaluate the policy, deny access rather than falling through to IAM
				glog.Errorf("AuthWithPublicRead: error evaluating bucket policy for %s/%s: %v - denying access", bucket, object, err)
				s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
				return
			} else if evaluated {
				// A bucket policy exists and was evaluated with a matching statement
				if allowed {
					// Policy explicitly allows anonymous access
					glog.V(3).Infof("AuthWithPublicRead: allowing anonymous access to bucket %s (bucket policy)", bucket)
					handler(w, r)
					return
				} else {
					// Policy explicitly denies anonymous access
					glog.V(3).Infof("AuthWithPublicRead: bucket policy explicitly denies anonymous access to %s/%s", bucket, object)
					s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
					return
				}
			}

			// No matching policy statement - fall back to the ACL grant
			if isPublic {
				glog.V(3).Infof("AuthWithPublicRead: allowing anonymous access to public-read bucket %s (ACL)", bucket)
				handler(w, r)
				return
			}
			glog.V(3).Infof("AuthWithPublicRead: no bucket policy match for %s, checking ACLs", bucket)
		}

		// For all authenticated requests and anonymous requests to non-public buckets,
		// use normal IAM auth to enforce policies
		s3a.iam.authOrPublic(handler, action, s3a.publicRead)(w, r)
	}
}

// GetBucketAclHandler Get Bucket ACL
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketAcl.html
func (s3a *S3ApiServer) GetBucketAclHandler(w http.ResponseWriter, r *http.Request) {
	// collect parameters
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("GetBucketAclHandler %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// Report the bucket's owner (recorded at creation or by PutBucketAcl), not the
	// caller; an ownerless bucket reports the registry's default owner, the admin
	// account, rather than the anonymous caller. Likewise return any stored ACL,
	// defaulting to the owner's full-control grant.
	ownerId := s3a.ownerAccountId(r)
	var storedGrants []*s3.Grant
	if bucketConfig, errCode := s3a.getBucketConfig(bucket); errCode == s3err.ErrNone {
		if !bucketConfig.aclsDisabled() {
			storedGrants = parseAclGrants(bucketConfig.ACL)
		}
		if bucketConfig.Owner != "" || bucketConfig.aclsDisabled() {
			ownerId = bucketConfig.aclOwner()
		}
	}
	// Stored grants are reported verbatim: an explicitly saved anonymous
	// full-control grant must survive a GET-to-PUT round trip unchanged.
	ownerDisplayName := s3a.iam.GetAccountNameById(ownerId)
	response := AccessControlPolicy{
		Owner: CanonicalUser{
			ID:          ownerId,
			DisplayName: ownerDisplayName,
		},
		AccessControlList: buildAccessControlList(s3a.iam, storedGrants, ownerId, ownerDisplayName),
	}
	writeSuccessResponseXML(w, r, response)
}

// PutBucketAclHandler Put bucket ACL
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketAcl.html //
func (s3a *S3ApiServer) PutBucketAclHandler(w http.ResponseWriter, r *http.Request) {
	// collect parameters
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("PutBucketAclHandler %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// Without auth the request carries no account; resolve it as PutBucketHandler does.
	aclAccountId := s3a.ownerAccountId(r)

	// XML ACLs must name the owner GetBucketAcl reports: the stored owner when
	// the bucket has one, else the request's account — an anonymous request
	// resolves to the admin account, the registry's default bucket owner.
	ownerId := aclAccountId
	bucketConfig, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if bucketConfig.Owner != "" || bucketConfig.aclsDisabled() {
		ownerId = bucketConfig.aclOwner()
	}

	// Get bucket ownership settings (these would be used for ownership validation in a full implementation)
	bucketOwnership := ""    // Default/simplified for now - in a full implementation this would be retrieved from bucket config
	bucketOwnerId := ownerId // Simplified - bucket owner is current account

	// Use the existing ACL parsing logic to handle both canned ACLs and XML body
	grants, errCode := ExtractAcl(r, s3a.iam, bucketOwnership, bucketOwnerId, ownerId, aclAccountId)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	glog.V(3).Infof("PutBucketAclHandler: bucket=%s, extracted %d grants", bucket, len(grants))
	isPublic := isPublicReadGrants(grants)
	glog.V(3).Infof("PutBucketAclHandler: bucket=%s, isPublicReadGrants=%v", bucket, isPublic)

	// Store the bucket ACL in bucket metadata
	var grantsBytes []byte
	if len(grants) > 0 {
		var err error
		if grantsBytes, err = json.Marshal(grants); err != nil {
			glog.Errorf("PutBucketAclHandler: failed to marshal grants: %v", err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
	}
	errCode = s3a.updateBucketACLSettings(r.Context(), bucket, func(config *BucketConfig) s3err.ErrorCode {
		if config.aclsDisabled() {
			return s3err.ErrAccessControlListNotSupported
		}
		if errCode := rejectPublicGrants(config, grants); errCode != s3err.ErrNone {
			return errCode
		}
		config.ACL = grantsBytes
		// An ACL update never takes over ownership: an ownerless bucket adopts
		// the ACL's owner so the stored owner and full-control grantee agree.
		if config.Owner == "" {
			config.Owner = ownerId
		}
		return s3err.ErrNone
	})
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	glog.V(3).Infof("PutBucketAclHandler: Successfully stored ACL for bucket %s with %d grants", bucket, len(grants))

	// Small delay to ensure ACL propagation across distributed caches
	// This prevents race conditions in tests where anonymous access is attempted immediately after ACL change
	time.Sleep(50 * time.Millisecond)

	writeSuccessResponseEmpty(w, r)
}

// GetBucketLifecycleConfigurationHandler Get Bucket Lifecycle configuration
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketLifecycleConfiguration.html
func (s3a *S3ApiServer) GetBucketLifecycleConfigurationHandler(w http.ResponseWriter, r *http.Request) {
	// collect parameters
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("GetBucketLifecycleConfigurationHandler %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}
	if lifecycleXML, transitionMinimumObjectSize, found, errCode := s3a.getStoredBucketLifecycleConfiguration(bucket); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	} else if found {
		w.Header().Set(bucketLifecycleTransitionMinimumObjectSizeHeader, transitionMinimumObjectSize)
		writeSuccessResponseXMLBytes(w, r, lifecycleXML)
		return
	}
	// ReadFilerConfFromFilers provides multi-filer failover
	fc, err := filer.ReadFilerConfFromFilers(s3a.option.Filers, s3a.option.GrpcDialOption, nil, security.FilerAdminToken)
	if err != nil {
		glog.Errorf("GetBucketLifecycleConfigurationHandler: %s", err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	ttls := fc.GetCollectionTtls(s3a.getCollectionName(bucket))
	if len(ttls) == 0 {
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchLifecycleConfiguration)
		return
	}

	response := lifecycle_xml.Lifecycle{}
	// Sort locationPrefixes to ensure consistent ordering of lifecycle rules
	var locationPrefixes []string
	for locationPrefix := range ttls {
		locationPrefixes = append(locationPrefixes, locationPrefix)
	}
	sort.Strings(locationPrefixes)

	for _, locationPrefix := range locationPrefixes {
		internalTtl := ttls[locationPrefix]
		ttl, _ := needle.ReadTTL(internalTtl)
		days := int(ttl.Minutes() / 60 / 24)
		if days == 0 {
			continue
		}
		prefix, found := strings.CutPrefix(locationPrefix, fmt.Sprintf("%s/%s/", s3a.option.BucketsPath, bucket))
		if !found {
			continue
		}
		id := prefix
		if utf8.RuneCountInString(id) > 255 {
			// so the document can be PUT back
			id = ""
		}
		response.Rules = append(response.Rules, lifecycle_xml.Rule{
			ID:         id,
			Status:     lifecycle_xml.Enabled,
			Prefix:     lifecycle_xml.NewPrefix(prefix),
			Expiration: lifecycle_xml.NewExpirationDays(days),
		})
	}

	if len(response.Rules) > 0 {
		w.Header().Set(bucketLifecycleTransitionMinimumObjectSizeHeader, defaultLifecycleTransitionMinimumObjectSize)
	}
	writeSuccessResponseXML(w, r, response)
}

// PutBucketLifecycleConfigurationHandler Put Bucket Lifecycle configuration
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketLifecycleConfiguration.html
func (s3a *S3ApiServer) PutBucketLifecycleConfigurationHandler(w http.ResponseWriter, r *http.Request) {
	// collect parameters
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("PutBucketLifecycleConfigurationHandler %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	lifecycleXML, err := readRequestBody(r, maxBucketLifecycleConfigurationSize)
	if err != nil {
		glog.Warningf("PutBucketLifecycleConfigurationHandler read body: %s", err)
		if errors.Is(err, errRequestBodyTooLarge) {
			s3err.WriteErrorResponse(w, r, s3err.ErrEntityTooLarge)
			return
		}
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	lifeCycleConfig := lifecycle_xml.Lifecycle{}
	if err := unmarshalXML(lifecycleXML, &lifeCycleConfig); err != nil {
		glog.Warningf("PutBucketLifecycleConfigurationHandler xml decode: %s", err)
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}
	if errCode := validateLifecycleRules(lifeCycleConfig.Rules); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Reject Transition rules — they require storage class migration
	// infrastructure that does not exist yet. Validate before touching
	// any backing state so a malformed PUT can't half-apply.
	for _, rule := range lifeCycleConfig.Rules {
		if rule.Status != lifecycle_xml.Enabled {
			continue
		}
		if rule.Transition.Set() || rule.NoncurrentVersionTransition.Set() {
			s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
			return
		}
	}

	// Migration: clear any day-TTL filer.conf entries this handler
	// installed in older builds. Per-write TTL is now driven by the
	// LifecycleTTLResolver constructed off the stored XML, so leaving a
	// stale day-TTL entry under /buckets/<bucket>/ would double-stamp
	// (volume server expires under the old rule) or contradict the new
	// XML after a rule change. The add path is gone — this loop only
	// shrinks the conf, never grows it.
	if err := s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer.ClearBucketLifecycleDayTTLs(context.Background(), client, s3a.option.BucketsPath, bucket, s3a.getCollectionName(bucket))
	}); err != nil {
		glog.Errorf("PutBucketLifecycleConfigurationHandler clear legacy day-TTLs: %s", err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	// The per-write TTL fast path stamps a volume TTL at write time that
	// can't be taken back. If it's active on this bucket, warn when the new
	// config removes or lengthens a rule: objects already written keep their
	// baked-in TTL and won't be rescued by this change (unlike the default
	// worker path, which re-evaluates the current rules each pass).
	// Compute the reason before storing, but emit only after the store
	// succeeds so a failed mutation never carries a warning for a change
	// that was not applied.
	var fastpathWarnReason string
	if cfg, _ := s3a.getBucketConfig(bucket); cfg != nil && cfg.LifecycleTTL != nil {
		fastpathWarnReason = fastpathConfigChangeLeavesStampedObjects(cfg.LifecycleXML, lifecycleXML)
	}

	if errCode := s3a.storeBucketLifecycleConfiguration(bucket, lifecycleXML, r.Header.Get(bucketLifecycleTransitionMinimumObjectSizeHeader)); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if fastpathWarnReason != "" {
		glog.Warningf("PutBucketLifecycleConfigurationHandler %s: %s", bucket, fastpathWarnReason)
		w.Header().Set(fastpathWarningHeader, fastpathWarnReason)
	}

	writeSuccessResponseEmpty(w, r)
}

// validateLifecycleRules refuses the configurations S3 refuses.
func validateLifecycleRules(rules []lifecycle_xml.Rule) s3err.ErrorCode {
	if len(rules) == 0 {
		return s3err.ErrMalformedXML
	}
	ids := make(map[string]bool, len(rules))
	for _, rule := range rules {
		if rule.Status != lifecycle_xml.Enabled && rule.Status != lifecycle_xml.Disabled {
			return s3err.ErrMalformedXML
		}
		if utf8.RuneCountInString(rule.ID) > 255 || ids[rule.ID] {
			return s3err.ErrInvalidArgument
		}
		// S3 gives a rule without an ID one of its own
		ids[rule.ID] = rule.ID != ""

		// all but one of several predicates would be ignored
		sizeGT, sizeLT, hasSizeLT := rule.Filter.SizeRange()
		if !rule.Filter.Single() || sizeGT < 0 || hasSizeLT && sizeLT <= sizeGT {
			return s3err.ErrMalformedXML
		}
		// S3 takes the rule's Prefix or a Filter; a filter prefix would replace it
		if rule.Prefix.Val() != "" && !rule.Filter.Empty() {
			return s3err.ErrMalformedXML
		}

		expiration, noncurrent, abort := rule.Expiration, rule.NoncurrentVersionExpiration, rule.AbortIncompleteMultipartUpload
		if !expiration.Set() && !noncurrent.Set() && !abort.Set() && !rule.Transition.Set() && !rule.NoncurrentVersionTransition.Set() {
			return s3err.ErrInvalidRequest
		}
		hasDays, hasDate := expiration.HasDays(), !expiration.Date.IsZero()
		hasMarker := expiration.DeleteMarker != lifecycle_xml.ExpireDeleteMarker{}
		if hasDays && hasDate {
			return s3err.ErrMalformedXML
		}
		if expiration.DeleteMarker.Val() && (hasDays || hasDate) {
			return s3err.ErrInvalidArgument
		}
		if hasDate && !expiration.Date.Equal(expiration.Date.UTC().Truncate(24*time.Hour)) {
			return s3err.ErrInvalidArgument
		}
		if hasDays && expiration.Days <= 0 || expiration.Set() && !hasDays && !hasDate && !hasMarker {
			return s3err.ErrInvalidArgument
		}
		days, versions := noncurrent.NoncurrentDays, noncurrent.NewerNoncurrentVersions
		if noncurrent.Set() && (days < 0 || versions < 0 || versions > 100 || days == 0 && versions == 0) {
			return s3err.ErrInvalidArgument
		}
		if abort.Set() && abort.DaysAfterInitiation <= 0 {
			return s3err.ErrInvalidArgument
		}
	}
	return s3err.ErrNone
}

// DeleteBucketLifecycleHandler Delete Bucket Lifecycle
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucketLifecycle.html
func (s3a *S3ApiServer) DeleteBucketLifecycleHandler(w http.ResponseWriter, r *http.Request) {
	// collect parameters
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("DeleteBucketLifecycleHandler %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// Same legacy day-TTL migration as the PUT handler.
	if err := s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer.ClearBucketLifecycleDayTTLs(context.Background(), client, s3a.option.BucketsPath, bucket, s3a.getCollectionName(bucket))
	}); err != nil {
		glog.Errorf("DeleteBucketLifecycleHandler clear legacy day-TTLs: %s", err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	// If the per-write TTL fast path is active, every previously-stamped
	// object keeps its baked-in volume TTL after the config is removed —
	// deleting the rules does not rescue them (unlike the default worker
	// path). Compute the reason before clearing, but emit only after the
	// clear succeeds so a failed mutation never carries a warning for a
	// change that was not applied.
	var fastpathWarnReason string
	if cfg, _ := s3a.getBucketConfig(bucket); cfg != nil && cfg.LifecycleTTL != nil {
		fastpathWarnReason = fastpathConfigChangeLeavesStampedObjects(cfg.LifecycleXML, nil)
	}

	if errCode := s3a.clearStoredBucketLifecycleConfiguration(bucket); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if fastpathWarnReason != "" {
		glog.Warningf("DeleteBucketLifecycleHandler %s: %s", bucket, fastpathWarnReason)
		w.Header().Set(fastpathWarningHeader, fastpathWarnReason)
	}

	s3err.WriteEmptyResponse(w, r, http.StatusNoContent)
}

// GetBucketLocationHandler Get bucket location
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketLocation.html
func (s3a *S3ApiServer) GetBucketLocationHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)

	if err := s3bucket.VerifyS3BucketName(bucket); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidBucketName)
		return
	}

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// AWS answers us-east-1 with an empty constraint.
	location := LocationConstraint{}
	if region := s3err.Region(); region != "us-east-1" {
		location.Value = region
	}
	writeSuccessResponseXML(w, r, location)
}

// GetBucketRequestPaymentHandler Get bucket request payment
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketRequestPayment.html
func (s3a *S3ApiServer) GetBucketRequestPaymentHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}
	writeSuccessResponseXML(w, r, RequestPaymentConfiguration{Payer: "BucketOwner"})
}

// PutBucketOwnershipControls https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketOwnershipControls.html
func (s3a *S3ApiServer) PutBucketOwnershipControls(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("PutBucketOwnershipControls %s", bucket)

	errCode := s3a.checkAccessByOwnership(r, bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if r.Body == nil || r.Body == http.NoBody {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	var v s3.OwnershipControls
	defer util_http.CloseRequest(r)

	body, err := readRequestBody(r, putBucketMiscConfigMaxBodyBytes)
	if err != nil {
		s3err.WriteErrorResponse(w, r, requestBodyErrorCode(err, s3err.ErrInvalidRequest))
		return
	}
	if err = xmlutil.UnmarshalXML(&v, newXMLDecoder(body, 1), ""); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	if len(v.Rules) != 1 || v.Rules[0] == nil || v.Rules[0].ObjectOwnership == nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	printOwnership := true
	ownership := *v.Rules[0].ObjectOwnership
	switch ownership {
	case s3_constants.OwnershipObjectWriter:
	case s3_constants.OwnershipBucketOwnerPreferred:
	case s3_constants.OwnershipBucketOwnerEnforced:
		printOwnership = false
	default:
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	// Persist even when it matches the implicit default, so a later delete has something to remove.
	if errCode := s3a.setBucketOwnership(r.Context(), bucket, ownership); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if printOwnership {
		result := &s3.PutBucketOwnershipControlsInput{
			OwnershipControls: &v,
		}
		s3err.WriteAwsXMLResponse(w, r, http.StatusOK, result)
	} else {
		writeSuccessResponseEmpty(w, r)
	}
}

// GetBucketOwnershipControls https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketOwnershipControls.html
func (s3a *S3ApiServer) GetBucketOwnershipControls(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("GetBucketOwnershipControls %s", bucket)

	errCode := s3a.checkAccessByOwnership(r, bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Get ownership using new bucket config system
	ownership, errCode := s3a.getBucketOwnership(bucket)
	if errCode == s3err.ErrNoSuchBucket {
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		return
	} else if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, s3err.OwnershipControlsNotFoundError)
		return
	}

	result := &s3.PutBucketOwnershipControlsInput{
		OwnershipControls: &s3.OwnershipControls{
			Rules: []*s3.OwnershipControlsRule{
				{
					ObjectOwnership: &ownership,
				},
			},
		},
	}

	s3err.WriteAwsXMLResponse(w, r, http.StatusOK, result)
}

// DeleteBucketOwnershipControls https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucketOwnershipControls.html
func (s3a *S3ApiServer) DeleteBucketOwnershipControls(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("DeleteBucketOwnershipControls %s", bucket)

	errCode := s3a.checkAccessByOwnership(r, bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if errCode := s3a.updateBucketConfig(bucket, func(config *BucketConfig) error {
		config.Ownership = ""
		config.OwnershipDeleted = true
		return nil
	}); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	s3err.WriteEmptyResponse(w, r, http.StatusNoContent)
}

// GetBucketVersioningHandler Get Bucket Versioning status
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketVersioning.html
func (s3a *S3ApiServer) GetBucketVersioningHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("GetBucketVersioning %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// Get versioning status using new bucket config system
	versioningStatus, errCode := s3a.getBucketVersioningStatus(bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// AWS S3 behavior: If versioning was never configured, don't return Status field
	var response *s3.PutBucketVersioningInput
	if versioningStatus == "" {
		// No versioning configuration - return empty response (no Status field)
		response = &s3.PutBucketVersioningInput{
			VersioningConfiguration: &s3.VersioningConfiguration{},
		}
	} else {
		// Versioning was explicitly configured - return the status
		response = &s3.PutBucketVersioningInput{
			VersioningConfiguration: &s3.VersioningConfiguration{
				Status: aws.String(versioningStatus),
			},
		}
	}
	s3err.WriteAwsXMLResponse(w, r, http.StatusOK, response)
}

// PutBucketVersioningHandler Put bucket Versioning
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html
func (s3a *S3ApiServer) PutBucketVersioningHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("PutBucketVersioning %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	if r.Body == nil || r.Body == http.NoBody {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	var versioningConfig s3.VersioningConfiguration
	defer util_http.CloseRequest(r)

	body, err := readRequestBody(r, putBucketMiscConfigMaxBodyBytes)
	if err != nil {
		glog.Warningf("PutBucketVersioningHandler read body: %s", err)
		s3err.WriteErrorResponse(w, r, requestBodyErrorCode(err, s3err.ErrMalformedXML))
		return
	}
	if err = xmlutil.UnmarshalXML(&versioningConfig, newXMLDecoder(body, 1), ""); err != nil {
		glog.Warningf("PutBucketVersioningHandler xml decode: %s", err)
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}

	if versioningConfig.Status == nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	status := *versioningConfig.Status
	if status != s3_constants.VersioningEnabled && status != s3_constants.VersioningSuspended {
		glog.Errorf("PutBucketVersioningHandler: invalid status '%s' for bucket %s", status, bucket)
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	// Check if trying to suspend versioning on a bucket with object lock enabled
	if status == s3_constants.VersioningSuspended {
		// Get bucket configuration to check for object lock
		bucketConfig, errCode := s3a.getBucketConfig(bucket)
		if errCode == s3err.ErrNone && bucketConfig.ObjectLockConfig != nil {
			// Object lock is enabled, cannot suspend versioning
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidBucketState)
			return
		}
	}

	// Update bucket versioning configuration using new bucket config system
	if errCode := s3a.setBucketVersioningStatus(bucket, status); errCode != s3err.ErrNone {
		glog.Errorf("PutBucketVersioningHandler save config: bucket=%s, status='%s', errCode=%d", bucket, status, errCode)
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	writeSuccessResponseEmpty(w, r)
}
