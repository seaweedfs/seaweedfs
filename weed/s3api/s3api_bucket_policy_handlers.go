package s3api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// Bucket policy metadata key for storing policies in filer.
// Also consumed directly by weed/admin/dash for the admin UI's bucket
// policy management, so keep it exported and don't change its value
// without updating that package too.
const BUCKET_POLICY_METADATA_KEY = "s3-bucket-policy"

// Sentinel errors for bucket policy operations
var (
	ErrPolicyNotFound   = errors.New("bucket policy not found")
	errPolicyUnreadable = errors.New("failed to parse stored bucket policy")
	// ErrBucketNotFound is already defined in s3api_object_retention.go
)

// GetBucketPolicyHandler handles GET bucket?policy requests
func (s3a *S3ApiServer) GetBucketPolicyHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)

	glog.V(3).Infof("GetBucketPolicyHandler: bucket=%s", bucket)

	// Validate bucket exists first for correct error mapping
	_, err := s3a.getBucketEntry(bucket)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else {
			glog.Errorf("Failed to check bucket existence for %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return
	}

	// Get bucket policy from filer metadata
	policyDocument, err := s3a.getBucketPolicy(bucket)
	if err != nil {
		if errors.Is(err, ErrPolicyNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucketPolicy)
		} else if errors.Is(err, ErrBucketNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else {
			glog.Errorf("Failed to get bucket policy for %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return
	}

	// Return policy as JSON
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	if err := json.NewEncoder(w).Encode(policyDocument); err != nil {
		glog.Errorf("Failed to encode bucket policy response: %v", err)
	}
}

// PutBucketPolicyHandler handles PUT bucket?policy requests
func (s3a *S3ApiServer) PutBucketPolicyHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)

	glog.V(3).Infof("PutBucketPolicyHandler: bucket=%s", bucket)

	// Read policy document from request body
	body, err := io.ReadAll(io.LimitReader(r.Body, policy_engine.MaxBucketPolicySize+1))
	if err != nil {
		glog.Errorf("Failed to read bucket policy request body: %v", err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidPolicyDocument)
		return
	}
	defer r.Body.Close()

	if len(body) > policy_engine.MaxBucketPolicySize {
		s3err.WriteErrorResponse(w, r, s3err.ErrPolicyTooLarge)
		return
	}

	// Parse and validate policy document
	var submitted policy_engine.SubmittedPolicy
	policyDoc := &submitted.PolicyDocument
	err = json.Unmarshal(body, &submitted)
	if err == nil {
		// Validate core policy structure (Effect, Action, etc.)
		err = policy_engine.ValidatePolicy(policyDoc)
	}
	if err == nil {
		// Additional bucket policy specific validation
		err = policy_engine.ValidateBucketPolicy(policyDoc, bucket)
	}
	if err != nil {
		glog.V(1).Infof("PutBucketPolicyHandler: policy of bucket %s is refused: %v", bucket, err)
		s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrMalformedPolicy, "The bucket policy is not valid: "+err.Error())
		return
	}

	if !s3a.iam.untrackInFlight(r) {
		return
	}
	// Store bucket policy
	if err := s3a.setBucketPolicy(bucket, policyDoc); err != nil {
		if errors.Is(err, ErrBucketNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else if errors.Is(err, errPublicPolicyBlocked) {
			s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		} else {
			glog.Errorf("Failed to store bucket policy for %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// DeleteBucketPolicyHandler handles DELETE bucket?policy requests
func (s3a *S3ApiServer) DeleteBucketPolicyHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)

	glog.V(3).Infof("DeleteBucketPolicyHandler: bucket=%s", bucket)

	// Validate bucket exists first for correct error mapping
	_, err := s3a.getBucketEntry(bucket)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else {
			glog.Errorf("Failed to check bucket existence for %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return
	}

	// Check if bucket policy exists
	if _, err := s3a.getBucketPolicy(bucket); err != nil && !errors.Is(err, errPolicyUnreadable) {
		if errors.Is(err, ErrPolicyNotFound) {
			w.WriteHeader(http.StatusNoContent)
		} else if errors.Is(err, ErrBucketNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else {
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return
	}

	if !s3a.iam.untrackInFlight(r) {
		return
	}
	// Delete bucket policy
	if err := s3a.deleteBucketPolicy(bucket); err != nil {
		if errors.Is(err, ErrBucketNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else {
			glog.Errorf("Failed to delete bucket policy for %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// Helper functions for bucket policy storage and retrieval

// getBucketPolicy retrieves the bucket policy from filer
func (s3a *S3ApiServer) getBucketPolicy(bucket string) (*policy_engine.PolicyDocument, error) {

	var policyDoc policy_engine.PolicyDocument
	err := s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: s3a.bucketRoot(bucket),
			Name:      bucket,
		})
		if err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) {
				return fmt.Errorf("%w: %v", ErrBucketNotFound, err)
			}
			return err
		}

		policyJSON, exists := resp.Entry.Extended[BUCKET_POLICY_METADATA_KEY]
		if !exists || len(policyJSON) == 0 {
			return ErrPolicyNotFound
		}

		if err := json.Unmarshal(policyJSON, &policyDoc); err != nil {
			return fmt.Errorf("%w: %v", errPolicyUnreadable, err)
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	return &policyDoc, nil
}

// setBucketPolicy stores a bucket policy in filer metadata
func (s3a *S3ApiServer) setBucketPolicy(bucket string, policyDoc *policy_engine.PolicyDocument) error {
	// Serialize policy to JSON
	policyJSON, err := json.Marshal(policyDoc)
	if err != nil {
		return fmt.Errorf("failed to serialize policy: %v", err)
	}

	return s3a.updateBucketEntry(context.Background(), bucket, func(entry *filer_pb.Entry) error {
		if storedPublicAccessBlock(bucket, entry.Extended).blocksPublicPolicy() && isPublicPolicy(policyDoc) {
			return errPublicPolicyBlocked
		}
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		entry.Extended[BUCKET_POLICY_METADATA_KEY] = policyJSON
		return nil
	})
}

// deleteBucketPolicy removes a bucket policy from filer metadata
func (s3a *S3ApiServer) deleteBucketPolicy(bucket string) error {
	return s3a.updateBucketEntry(context.Background(), bucket, func(entry *filer_pb.Entry) error {
		delete(entry.Extended, BUCKET_POLICY_METADATA_KEY)
		return nil
	})
}

// IAM integration functions

// updateBucketPolicyInIAM updates the IAM system with the new bucket policy
func (s3a *S3ApiServer) updateBucketPolicyInIAM(bucket string, policyDoc *policy_engine.PolicyDocument) error {
	iamManager := s3a.bucketPolicyIAMManager()
	if iamManager == nil {
		return nil
	}

	policyJSON, err := json.Marshal(policyDoc)
	if err != nil {
		return fmt.Errorf("failed to marshal policy: %w", err)
	}

	glog.V(2).Infof("Updated bucket policy for %s in IAM system", bucket)
	return iamManager.UpdateBucketPolicy(context.Background(), bucket, policyJSON)
}

// ensureBucketPolicyInIAM backfills the IAM mirror for a policy the
// subscription never saw change (one that predates the IAM integration).
// Called from the lazy bucket-config load; a mirror of the same policy is left alone.
func (s3a *S3ApiServer) ensureBucketPolicyInIAM(bucket string, c *bucketCopy) {
	iamManager := s3a.bucketPolicyIAMManager()
	if iamManager == nil {
		return
	}

	wrote, err := iamManager.EnsureBucketPolicy(context.Background(), bucket, c.entry.Extended[BUCKET_POLICY_METADATA_KEY])
	if err != nil {
		glog.Warningf("backfill bucket policy for %s into IAM: %v", bucket, err)
		return
	}
	if wrote {
		s3a.settleBucketPolicyMirror(bucket, c)
	}
}

// settleBucketPolicyMirror follows each write of the mirror, which was made for
// mirrored. Another goroutine may have mirrored a newer version before that
// write landed; the newest one is then written again, and read first if it is not
// at hand.
func (s3a *S3ApiServer) settleBucketPolicyMirror(bucket string, mirrored *bucketCopy) {
	if s3a.bucketPolicyIAMManager() == nil {
		return
	}
	for c := s3a.bucketCopies.get(bucket); c != mirrored; c = s3a.bucketCopies.get(bucket) {
		if !c.atHand() {
			// What was read counts, as there may be no room to keep it.
			var read *bucketCopy
			if err := s3a.loadBucket(bucket, func(c *bucketCopy) { read = c }); err != nil {
				glog.Warningf("read bucket %s to mirror its policy to IAM: %v", bucket, err)
				return
			}
			if c = read; c == nil {
				if c = s3a.bucketCopies.get(bucket); c != nil && !c.atHand() {
					continue // it was changed again
				}
			}
		}
		if err := s3a.writeBucketPolicyMirror(bucket, c); err != nil {
			glog.Warningf("mirror bucket policy for %s to IAM: %v", bucket, err)
		}
		mirrored = c
	}
}

// mirrorNewestBucketPolicy mirrors the policy after an event that could not be
// taken as the newest version.
func (s3a *S3ApiServer) mirrorNewestBucketPolicy(bucket string) {
	if !s3a.bucketCopies.get(bucket).atHand() {
		if err := s3a.loadBucket(bucket, nil); err != nil {
			glog.Warningf("read bucket %s after its policy changed: %v", bucket, err)
			return
		}
	}
	s3a.settleBucketPolicyMirror(bucket, &bucketCopy{})
}

func (s3a *S3ApiServer) writeBucketPolicyMirror(bucket string, c *bucketCopy) error {
	if !c.hasPolicy() {
		return s3a.removeBucketPolicyFromIAM(bucket)
	}
	var policyDoc policy_engine.PolicyDocument
	if err := json.Unmarshal(c.entry.Extended[BUCKET_POLICY_METADATA_KEY], &policyDoc); err != nil {
		return err
	}
	return s3a.updateBucketPolicyInIAM(bucket, &policyDoc)
}

// removeBucketPolicyFromIAM removes the bucket policy from the IAM system
func (s3a *S3ApiServer) removeBucketPolicyFromIAM(bucket string) error {
	iamManager := s3a.bucketPolicyIAMManager()
	if iamManager == nil {
		return nil
	}

	glog.V(2).Infof("Removed bucket policy for %s from IAM system", bucket)
	return iamManager.RemoveBucketPolicy(context.Background(), bucket)
}

// removeFormerBucketPolicyFromIAM removes the mirror of a bucket that was loaded
// without a policy. The mirror can be kept on the filer, and then outlives a bucket
// that was deleted, or a policy that was removed, while no gateway ran.
func (s3a *S3ApiServer) removeFormerBucketPolicyFromIAM(bucket string) {
	iamManager := s3a.bucketPolicyIAMManager()
	if iamManager == nil || !iamManager.HasBucketPolicy(context.Background(), bucket) {
		return
	}
	err := s3a.removeBucketPolicyFromIAM(bucket)
	// A policy that was set meanwhile may have been mirrored before the removal.
	for mirrored := []byte(nil); err == nil; {
		var entry *filer_pb.Entry
		if entry, err = s3a.getBucketEntry(bucket); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			break
		}
		current := entry.GetExtended()[BUCKET_POLICY_METADATA_KEY]
		if bytes.Equal(current, mirrored) {
			return
		}
		mirrored = current
		if len(current) == 0 {
			err = s3a.removeBucketPolicyFromIAM(bucket)
			continue
		}
		var policyDoc policy_engine.PolicyDocument
		if err = json.Unmarshal(current, &policyDoc); err == nil {
			err = s3a.updateBucketPolicyInIAM(bucket, &policyDoc)
		}
	}
	glog.Warningf("remove the former bucket policy for %s from IAM: %v", bucket, err)
}

// bucketPolicyIAMManager returns the advanced-IAM manager the
// "bucket-policy:<bucket>" mirror lives in, or nil when the integration is
// not enabled.
func (s3a *S3ApiServer) bucketPolicyIAMManager() *integration.IAMManager {
	if s3a.iam == nil || s3a.iam.iamIntegration == nil {
		return nil
	}
	if s3Integration, ok := s3a.iam.iamIntegration.(*S3IAMIntegration); ok {
		return s3Integration.iamManager
	}
	return nil
}

// mirrorBucketPolicyToIAM keeps the "bucket-policy:<bucket>" IAM mirror in
// sync with the policy stored on a bucket's filer entry. Driven from the
// metadata subscription so it covers every writer - this gateway's own
// PutBucketPolicy, another gateway's, the admin UI, bucket deletion, and
// rename - where the handlers' direct calls only ever covered the first.
func (s3a *S3ApiServer) mirrorBucketPolicyToIAM(oldEntry, newEntry *filer_pb.Entry) {
	if s3a.bucketPolicyIAMManager() == nil {
		return
	}
	removeName, updateName, updatePolicy := bucketPolicyMirrorOps(oldEntry, newEntry)
	if removeName != "" {
		if err := s3a.removeBucketPolicyFromIAM(removeName); err != nil {
			glog.Warningf("remove bucket policy for %s from IAM: %v", removeName, err)
		}
	}
	if updateName == "" {
		return
	}
	var policyDoc policy_engine.PolicyDocument
	if err := json.Unmarshal(updatePolicy, &policyDoc); err != nil {
		glog.Warningf("mirror bucket policy for %s to IAM: parse: %v", updateName, err)
		return
	}
	if err := s3a.updateBucketPolicyInIAM(updateName, &policyDoc); err != nil {
		glog.Warningf("mirror bucket policy for %s to IAM: %v", updateName, err)
	}
}

// bucketPolicyMirrorOps computes what a bucket entry change means for the
// IAM mirror: a name whose mirror must be removed, and a (name, policy) to
// write. A rename delivers both entries under different names in one event,
// and the old name's mirror has to move even when the policy bytes are
// unchanged - equality only short-circuits same-name updates.
func bucketPolicyMirrorOps(oldEntry, newEntry *filer_pb.Entry) (removeName, updateName string, updatePolicy []byte) {
	var oldName, newName string
	var oldPolicy, newPolicy []byte
	if oldEntry != nil {
		oldName = oldEntry.Name
		oldPolicy = oldEntry.Extended[BUCKET_POLICY_METADATA_KEY]
	}
	if newEntry != nil {
		newName = newEntry.Name
		newPolicy = newEntry.Extended[BUCKET_POLICY_METADATA_KEY]
	}
	if oldName != "" && oldName != newName && len(oldPolicy) > 0 {
		removeName = oldName
		oldPolicy = nil
	}
	if newName == "" || bytes.Equal(oldPolicy, newPolicy) {
		return
	}
	if len(newPolicy) == 0 {
		removeName = newName
		return
	}
	updateName = newName
	updatePolicy = newPolicy
	return
}

// GetPublicAccessBlockHandler Retrieves the PublicAccessBlock configuration for an S3 bucket
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetPublicAccessBlock.html
func (s3a *S3ApiServer) GetPublicAccessBlockHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if config.PublicAccessBlock == nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchPublicAccessBlockConfiguration)
		return
	}
	response := *config.PublicAccessBlock
	response.XMLNS = s3_constants.S3Namespace
	writeSuccessResponseXML(w, r, response)
}

// PutPublicAccessBlockHandler https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutPublicAccessBlock.html
func (s3a *S3ApiServer) PutPublicAccessBlockHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}
	body, err := readRequestBody(r, maxPublicAccessBlockConfigurationSize)
	if err != nil {
		if errors.Is(err, errRequestBodyTooLarge) {
			s3err.WriteErrorResponse(w, r, s3err.ErrEntityTooLarge)
			return
		}
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	config, err := parsePublicAccessBlock(body)
	if err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}
	if !s3a.iam.untrackInFlight(r) {
		return
	}
	if errCode := s3a.updateBucketConfig(bucket, func(bucketConfig *BucketConfig) error {
		bucketConfig.PublicAccessBlock = config
		return nil
	}); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	writeSuccessResponseEmpty(w, r)
}

// DeletePublicAccessBlockHandler https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeletePublicAccessBlock.html
func (s3a *S3ApiServer) DeletePublicAccessBlockHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if !s3a.iam.untrackInFlight(r) {
		return
	}
	if errCode := s3a.updateBucketConfig(bucket, func(bucketConfig *BucketConfig) error {
		bucketConfig.PublicAccessBlock = nil
		return nil
	}); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	s3err.WriteEmptyResponse(w, r, http.StatusNoContent)
}
