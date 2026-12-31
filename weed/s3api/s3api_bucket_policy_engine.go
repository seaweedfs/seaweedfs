package s3api

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// BucketPolicyEngine wraps the policy_engine to provide bucket policy evaluation
type BucketPolicyEngine struct {
	engine *policy_engine.PolicyEngine
	// MultipartSSELookup retrieves the canonical SSE algorithm ("AES256" or
	// "aws:kms") that was stored when a multipart upload was initiated.
	// Returns "" when the upload had no SSE or when the entry cannot be found.
	// Set by S3ApiServer after construction to give the engine filer access.
	MultipartSSELookup func(bucket, object, uploadID string) string
	// RestrictsPublicBuckets reports whether a bucket's public access block
	// sets RestrictPublicBuckets. Set by S3ApiServer after construction.
	RestrictsPublicBuckets func(bucket string) bool
	// AccountID returns the id of the account that GetCallerIdentity tells the
	// callers. Set by S3ApiServer after construction.
	AccountID func() string
}

// NewBucketPolicyEngine creates a new bucket policy engine
func NewBucketPolicyEngine() *BucketPolicyEngine {
	return &BucketPolicyEngine{
		engine: policy_engine.NewPolicyEngine(),
	}
}

// LoadBucketPolicy loads a bucket policy into the engine from the filer entry
func (bpe *BucketPolicyEngine) LoadBucketPolicy(bucket string, entry *filer_pb.Entry) error {
	if entry == nil || entry.Extended == nil {
		return nil
	}

	policyJSON, exists := entry.Extended[BUCKET_POLICY_METADATA_KEY]
	if !exists || len(policyJSON) == 0 {
		// No policy for this bucket - remove it if it exists
		bpe.engine.DeleteBucketPolicy(bucket)
		return nil
	}

	// Set the policy in the engine
	if err := bpe.engine.SetBucketPolicy(bucket, string(policyJSON)); err != nil {
		glog.Errorf("Failed to load bucket policy for %s: %v", bucket, err)
		return err
	}

	glog.V(3).Infof("Loaded bucket policy for %s into policy engine", bucket)
	return nil
}

// LoadBucketPolicyFromCache loads a bucket policy from a cached BucketConfig
//
// This function loads the policy directly into the engine
func (bpe *BucketPolicyEngine) LoadBucketPolicyFromCache(bucket string, policyDoc *policy_engine.PolicyDocument) error {
	if policyDoc == nil {
		// No policy for this bucket - remove it if it exists
		bpe.engine.DeleteBucketPolicy(bucket)
		return nil
	}

	// Policy is already in correct format, just load it
	// We need to re-marshal to string because SetBucketPolicy expects JSON string
	policyJSON, err := json.Marshal(policyDoc)
	if err != nil {
		glog.Errorf("Failed to marshal bucket policy for %s: %v", bucket, err)
		return err
	}

	// Set the policy in the engine
	if err := bpe.engine.SetBucketPolicy(bucket, string(policyJSON)); err != nil {
		glog.Errorf("Failed to load bucket policy for %s: %v", bucket, err)
		return err
	}

	glog.V(4).Infof("Loaded bucket policy for %s into policy engine from cache", bucket)
	return nil
}

// DeleteBucketPolicy removes a bucket policy from the engine
func (bpe *BucketPolicyEngine) DeleteBucketPolicy(bucket string) error {
	return bpe.engine.DeleteBucketPolicy(bucket)
}

// HasPolicyForBucket checks if a bucket has a policy configured
func (bpe *BucketPolicyEngine) HasPolicyForBucket(bucket string) bool {
	return bpe.engine.HasPolicyForBucket(bucket)
}

func (bpe *BucketPolicyEngine) HasExistingObjectTagCondition(bucket string, effect policy_engine.PolicyEffect) bool {
	return bpe.engine.HasExistingObjectTagCondition(bucket, effect)
}

// GetBucketPolicy gets the policy for a bucket
func (bpe *BucketPolicyEngine) GetBucketPolicy(bucket string) (*policy_engine.PolicyDocument, error) {
	return bpe.engine.GetBucketPolicy(bucket)
}

// ListBucketPolicies returns all buckets that have policies
func (bpe *BucketPolicyEngine) ListBucketPolicies() []string {
	return bpe.engine.GetAllBucketsWithPolicies()
}

// EvaluatePolicy evaluates whether an action is allowed by bucket policy
//
// Parameters:
//   - bucket: the bucket name
//   - object: the object key (can be empty for bucket-level operations)
//   - action: the action being performed (e.g., "Read", "Write")
//   - principal: the principal ARN or identifier
//   - r: the HTTP request (optional, used for condition evaluation and action resolution)
//   - objectEntry: the object's metadata from entry.Extended (can be nil at auth time,
//     should be passed when available for tag-based conditions like s3:ExistingObjectTag)
//
// Returns:
//   - allowed: whether the policy allows the action
//   - evaluated: whether a policy was found and evaluated (false = no policy exists)
//   - error: any error during evaluation
func (bpe *BucketPolicyEngine) EvaluatePolicy(bucket, object, action, principal string, r *http.Request, claims map[string]interface{}, objectEntry map[string][]byte) (allowed bool, evaluated bool, err error) {
	// Validate required parameters
	if bucket == "" {
		return false, false, fmt.Errorf("bucket cannot be empty")
	}
	if action == "" {
		return false, false, fmt.Errorf("action cannot be empty")
	}

	// Most buckets have no policy, and need none of what is gathered below.
	if !bpe.engine.HasPolicyForBucket(bucket) {
		return false, false, nil
	}

	if principal == "*" && bpe.restrictsPublicPolicy(bucket) {
		return false, true, nil
	}

	// Convert action to S3 action format
	// ResolveS3Action handles nil request internally (falls back to mapBaseActionToS3Format)
	s3Action := ResolveS3Action(r, action, bucket, object)

	// Build resource ARN
	resource := buildResourceARN(bucket, object)

	glog.V(4).Infof("EvaluatePolicy: bucket=%s, resource=%s, action=%s, principal=%s",
		bucket, resource, s3Action, principal)

	// Evaluate using the policy engine
	args := &policy_engine.PolicyEvaluationArgs{
		Action:       s3Action,
		Resource:     resource,
		Principal:    principal,
		ObjectEntry:  objectEntry,
		ObjectUnread: objectEntry == nil && object != "" && object != "/",
	}
	args.SessionOwners, _ = claims[s3_constants.SessionOwnersClaim].([]string)
	args.Accounts = bpe.accountNames(principal)

	// glog.V(4).Infof("EvaluatePolicy [Wrapper]: bucket=%s, resource=%s, action=%s, principal=%s",
	// 	bucket, resource, s3Action, principal)

	// Extract conditions and claims from request if available
	if r != nil {
		args.OriginalGrantConditions = policy_engine.OriginalGrantConditionsFromRequest(r)
		args.Conditions = bpe.engine.ExtractConditionValuesFromRequest(r)
		addEmptyListPrefix(args.Conditions, r, Action(action))
		maps.Copy(args.Conditions, conditionalWriteKeys(r, s3Action))

		// Extract principal-related variables (aws:username, etc.) from principal ARN
		principalVars := principalVariables(principal, claims)
		for k, v := range principalVars {
			args.Conditions[k] = v
		}

		// Extract JWT claims if authenticated via JWT or STS
		if claims != nil {
			args.Claims = claims
		} else {
			// If claims were not provided directly, try to get them from context Identity?
			// But the caller is responsible for passing them.
			// Falling back to empty claims if not provided.
		}

		args.InheritedSSEAlgorithm = inheritedSSE(r, s3Action, bucket, object, bpe.MultipartSSELookup)
	}

	result := bpe.engine.EvaluatePolicy(bucket, args)

	switch result {
	case policy_engine.PolicyResultAllow:
		// glog.V(4).Infof("EvaluatePolicy [Wrapper]: ALLOW - bucket=%s, action=%s, principal=%s", bucket, s3Action, principal)
		if principal == "*" && bpe.restrictsPublicPolicy(bucket) {
			return false, true, nil
		}
		return true, true, nil
	case policy_engine.PolicyResultDeny:
		// glog.V(4).Infof("EvaluatePolicy [Wrapper]: DENY - bucket=%s, action=%s, principal=%s", bucket, s3Action, principal)
		return false, true, nil
	case policy_engine.PolicyResultIndeterminate:
		// No policy exists for this bucket
		// glog.V(4).Infof("EvaluatePolicy [Wrapper]: INDETERMINATE (no policy) - bucket=%s", bucket)
		return false, false, nil
	default:
		return false, false, fmt.Errorf("unknown policy result: %v", result)
	}
}

// accountNames returns the names that a policy can have for the account of a
// principal, none for an anonymous one. The ARN of the principal can have the
// placeholder for the account instead of the id that GetCallerIdentity returns,
// or like that of a federated session no account at all. So a policy with
// either of the two means the account.
func (bpe *BucketPolicyEngine) accountNames(principal string) (names []string) {
	if !strings.HasPrefix(principal, "arn:") {
		return nil
	}
	ids := []string{defaultAccountID}
	if arn := strings.Split(principal, ":"); len(arn) > 5 {
		ids = append(ids, arn[4])
	}
	if bpe.AccountID != nil {
		ids = append(ids, bpe.AccountID())
	}
	for _, id := range ids {
		if id != "" && !slices.Contains(names, id) {
			names = append(names, id, "arn:aws:iam::"+id+":root")
		}
	}
	return names
}

// restrictsPublicPolicy reports whether RestrictPublicBuckets denies the
// bucket to anonymous callers, which it does while the bucket has a public
// policy. It is checked before and after evaluation, so a policy replaced
// in between cannot slip an anonymous grant past it.
func (bpe *BucketPolicyEngine) restrictsPublicPolicy(bucket string) bool {
	doc, err := bpe.engine.GetBucketPolicy(bucket)
	if err != nil || !isPublicPolicy(doc) {
		return false
	}
	return bpe.RestrictsPublicBuckets != nil && bpe.RestrictsPublicBuckets(bucket)
}

// principalVariables resolves the policy variables of a principal. A role
// session's ARN ends in the session name the caller chose, so its user comes
// from the session itself: the user the session was issued to.
func principalVariables(principal string, claims map[string]interface{}) map[string][]string {
	vars := policy_engine.ExtractPrincipalVariables(principal)
	if types := vars["aws:principaltype"]; len(types) == 1 && types[0] == "AssumedRole" {
		if user, ok := claims["aws:username"].(string); ok && user != "" {
			vars["aws:username"] = []string{user}
			vars["aws:userid"] = []string{user}
		}
	}
	return vars
}

// inheritedSSE is the encryption of the upload a request adds a part to or
// completes. Such a request names none of its own, so a policy condition on
// s3:x-amz-server-side-encryption means the upload's.
func inheritedSSE(r *http.Request, s3Action, bucket, object string, lookup func(bucket, object, uploadID string) string) string {
	uploadID := r.URL.Query().Get("uploadId")
	if lookup == nil || uploadID == "" || !policy_engine.IsMultipartContinuationAction(s3Action) {
		return ""
	}
	return lookup(bucket, object, uploadID)
}
