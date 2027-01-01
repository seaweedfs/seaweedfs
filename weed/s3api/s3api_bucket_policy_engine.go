package s3api

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// BucketPolicyEngine wraps the policy_engine to provide bucket policy evaluation
type BucketPolicyEngine struct {
	engine *policy_engine.PolicyEngine
	// unreadable has the buckets that unreadableBucketPolicy is in effect for. It
	// changes together with the policy, under loading.
	unreadable sync.Map
	loading    sync.Mutex
	// UploadConditions is S3ApiServer.uploadConditions. Set by S3ApiServer after
	// construction to give the engine filer access.
	UploadConditions func(bucket, object, uploadID string) map[string][]string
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
	bpe.loading.Lock()
	defer bpe.loading.Unlock()
	if policyDoc != &unreadableBucketPolicy {
		bpe.unreadable.Delete(bucket)
	}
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

	if policyDoc == &unreadableBucketPolicy {
		bpe.unreadable.Store(bucket, true) // not before, as requests do not wait for the lock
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

// repairs reports whether the request is one of an admin to replace or delete a
// policy that cannot be read.
func (bpe *BucketPolicyEngine) repairs(identity *Identity, action Action, bucket string) bool {
	if action != s3_constants.ACTION_PUT_BUCKET_POLICY && action != s3_constants.ACTION_DELETE_BUCKET_POLICY || !identity.isAdmin() {
		return false
	}
	_, unreadable := bpe.unreadable.Load(bucket)
	return unreadable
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
		addListingConditions(args.Conditions, r, Action(action))
		maps.Copy(args.Conditions, conditionalWriteKeys(r, s3Action))
		addUploadConditions(args.Conditions, r, s3Action, bucket, object, bpe.UploadConditions)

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
// principal: with the placeholder for the account, or the id that GetCallerIdentity
// returns.
func (bpe *BucketPolicyEngine) accountNames(principal string) []string {
	accountID := ""
	if bpe.AccountID != nil {
		accountID = bpe.AccountID()
	}
	return utils.AccountNames(principal, defaultAccountID, accountID)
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

// principalVariables resolves the policy variables of a principal. Many users
// share a role, and a role session's ARN ends in the session name the caller
// chose, so the user comes from the claims: the one the session was issued to,
// or the one of an OIDC token. The tags of a principal are in its claims.
func principalVariables(principal string, claims map[string]interface{}) map[string][]string {
	vars := policy_engine.ExtractPrincipalVariables(principal)
	if utils.ExtractRoleNameFromPrincipal(principal) != "" {
		user, _ := claims["aws:username"].(string)
		userID, _ := claims["aws:userid"].(string)
		if user != "" || userID != "" {
			vars["aws:userid"] = []string{cmp.Or(userID, user)}
			delete(vars, "aws:username")
		}
		if user != "" {
			vars["aws:username"] = []string{user}
		}
	}
	if owners, _ := claims[s3_constants.SessionOwnersClaim].([]string); len(vars[policy_engine.PrincipalArnKey]) > 0 {
		vars[policy_engine.PrincipalArnKey] = append(vars[policy_engine.PrincipalArnKey], owners...)
	}
	conditions := make(map[string]interface{})
	addPrincipalClaims(conditions, claims)
	for key, value := range conditions {
		vars[key] = policy_engine.ClaimValues(value)
	}
	return vars
}

// addPrincipalClaims adds what the claims tell of a principal, such as its tags, to the
// conditions that a policy is decided on. The user is left out: whether aws:username and
// aws:userid in the claims are those of the principal depends on the kind of principal.
func addPrincipalClaims(conditions, claims map[string]interface{}) {
	claims = maps.Clone(claims)
	delete(claims, "aws:username")
	delete(claims, "aws:userid")
	policy_engine.AddIdentityClaims(conditions, claims)
}
