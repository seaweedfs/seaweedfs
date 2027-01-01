package iamapi

// This file provides IAM API handlers for the standalone IAM server.
// Common IAM types and helpers are imported from the shared weed/iam package.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	iamlib "github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"
	"google.golang.org/protobuf/proto"
)

// Constants from shared package
const (
	charsetUpper            = iamlib.CharsetUpper
	charset                 = iamlib.Charset
	policyDocumentVersion   = iamlib.PolicyDocumentVersion
	StatementActionAdmin    = iamlib.StatementActionAdmin
	StatementActionWrite    = iamlib.StatementActionWrite
	StatementActionWriteAcp = iamlib.StatementActionWriteAcp
	StatementActionRead     = iamlib.StatementActionRead
	StatementActionReadAcp  = iamlib.StatementActionReadAcp
	StatementActionList     = iamlib.StatementActionList
	StatementActionTagging  = iamlib.StatementActionTagging
	StatementActionDelete   = iamlib.StatementActionDelete
	USER_DOES_NOT_EXIST     = iamlib.UserDoesNotExist
	accessKeyStatusActive   = iamlib.AccessKeyStatusActive
	accessKeyStatusInactive = iamlib.AccessKeyStatusInactive
)

var policyLock = sync.RWMutex{}

const policyArnPrefix = "arn:aws:iam:::policy/"

// policyDefaultVersionId is the single managed-policy version SeaweedFS exposes.
// Managed policies are stored as one current document with no version history,
// so the API presents exactly one version ("v1") which is always the default.
const policyDefaultVersionId = "v1"

// parsePolicyArn validates an IAM policy ARN and extracts the policy name.
func parsePolicyArn(policyArn string) (string, *IamError) {
	if !strings.HasPrefix(policyArn, policyArnPrefix) {
		return "", &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("invalid policy ARN: %s", policyArn)}
	}
	policyName := strings.TrimPrefix(policyArn, policyArnPrefix)
	if policyName == "" {
		return "", &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("invalid policy ARN: %s", policyArn)}
	}
	return policyName, nil
}

// userPolicyKey returns a namespaced key for inline user policies to prevent collision with managed policies.
// getOrCreateUserPolicies returns the policy map for a user, creating it if needed.
// Returns a pointer to the user's policy map from Policies.InlinePolicies.
func (p *Policies) getOrCreateUserPolicies(userName string) map[string]policy_engine.PolicyDocument {
	if p.InlinePolicies == nil {
		p.InlinePolicies = make(map[string]map[string]policy_engine.PolicyDocument)
	}
	if p.InlinePolicies[userName] == nil {
		p.InlinePolicies[userName] = make(map[string]policy_engine.PolicyDocument)
	}
	return p.InlinePolicies[userName]
}

// getOrCreateGroupPolicies returns the policy map for a group, creating it if needed.
func (p *Policies) getOrCreateGroupPolicies(groupName string) map[string]policy_engine.PolicyDocument {
	if p.GroupInlinePolicies == nil {
		p.GroupInlinePolicies = make(map[string]map[string]policy_engine.PolicyDocument)
	}
	if p.GroupInlinePolicies[groupName] == nil {
		p.GroupInlinePolicies[groupName] = make(map[string]policy_engine.PolicyDocument)
	}
	return p.GroupInlinePolicies[groupName]
}

// computeAggregatedActionsForUser computes the union of actions across all inline policies for a user.
// Directly accesses user's policies from Policies.InlinePolicies[userName] for O(1) lookup.
// If policies is non-nil, it uses that instead of fetching from storage (for I/O optimization).
// When policies is nil, it fetches from storage using GetPolicies.
//
// Performance: O(user_policies) instead of O(all_policies) with per-user index.
//
// Best-effort aggregation: If GetActions fails for a policy document, that policy is logged at Warning level
// but is NOT removed from persistent storage. This intentional choice ensures:
// - Stored policy documents survive even if they temporarily fail to parse
// - The policy data is preserved for potential future fixes or manual inspection
// - Only the runtime action set (ident.Actions) is affected when GetActions fails
// This keeps persistent state consistent while gracefully handling parsing errors.
func computeAggregatedActionsForUser(iama *IamApiServer, userName string, policies *Policies) ([]string, error) {
	var aggregatedActions []string
	actionSet := make(map[string]bool)

	var policiesToUse Policies
	if policies != nil {
		// Use provided Policies (caller already fetched, avoids redundant I/O)
		policiesToUse = *policies
	} else {
		// Fetch from storage
		if err := iama.s3ApiConfig.GetPolicies(&policiesToUse); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return nil, err
		}
	}

	// Direct O(1) access to user's policies using per-user index
	userPolicies := policiesToUse.InlinePolicies[userName]
	if len(userPolicies) == 0 {
		return aggregatedActions, nil
	}

	for policyName, policyDocument := range userPolicies {
		actions, err := GetActions(&policyDocument)
		if err != nil {
			// The S3 servers apply the policy as it is stored.
			glog.V(1).Infof("actions do not stand for all of the stored policy '%s' of user %s: %v", policyName, userName, err)
		}
		for _, action := range actions {
			if !actionSet[action] {
				actionSet[action] = true
				aggregatedActions = append(aggregatedActions, action)
			}
		}
	}

	return aggregatedActions, nil
}

// Helper function wrappers using shared package
func MapToStatementAction(action string) string {
	return iamlib.MapToStatementAction(action)
}

func MapToIdentitiesAction(action string) string {
	return iamlib.MapToIdentitiesAction(action)
}

type Policies struct {
	// Policies: managed policies (flat map, unchanged for backward compatibility)
	Policies map[string]policy_engine.PolicyDocument `json:"policies"`

	// InlinePolicies: user-indexed inline policies for O(1) lookup
	// Structure: [userName][policyName] -> PolicyDocument
	// Enables fast access without iterating all policies
	InlinePolicies map[string]map[string]policy_engine.PolicyDocument `json:"inlinePolicies"`

	// GroupInlinePolicies: group-indexed inline policies for O(1) lookup
	// Structure: [groupName][policyName] -> PolicyDocument
	GroupInlinePolicies map[string]map[string]policy_engine.PolicyDocument `json:"groupInlinePolicies,omitempty"`

	// stored is what the credential store had when GetPolicies read these. PutPolicies
	// saves what differs from it.
	stored *Policies
}

func Hash(s *string) string {
	return iamlib.Hash(s)
}

func StringWithCharset(length int, charset string) (string, error) {
	return iamlib.GenerateRandomString(length, charset)
}

func stringSlicesEqual(a, b []string) bool {
	return iamlib.StringSlicesEqual(a, b)
}

func validateAccessKeyStatus(status string) error {
	switch status {
	case accessKeyStatusActive, accessKeyStatusInactive:
		return nil
	case "":
		return fmt.Errorf("Status parameter is required")
	default:
		return fmt.Errorf("Status must be '%s' or '%s'", accessKeyStatusActive, accessKeyStatusInactive)
	}
}

func (iama *IamApiServer) ListUsers(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *ListUsersResponse) {
	resp = &ListUsersResponse{}
	if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
		return resp
	}
	for _, ident := range s3cfg.Identities {
		user := iamlib.NewUser(ident.Name)
		resp.ListUsersResult.Users = append(resp.ListUsersResult.Users, &user)
	}
	return resp
}

func (iama *IamApiServer) ListAccessKeys(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*ListAccessKeysResponse, *IamError) {
	resp := &ListAccessKeysResponse{}
	userName := values.Get("UserName")
	found := userName == ""
	for _, ident := range s3cfg.Identities {
		if userName != "" && userName != ident.Name {
			continue
		}
		found = true
		for _, cred := range ident.Credentials {
			status := cred.Status
			if status == "" {
				status = accessKeyStatusActive
			}
			identName := ident.Name
			accessKey := cred.AccessKey
			resp.ListAccessKeysResult.AccessKeyMetadata = append(resp.ListAccessKeysResult.AccessKeyMetadata,
				&iam.AccessKeyMetadata{UserName: &identName, AccessKeyId: &accessKey, Status: &status},
			)
		}
	}
	if !found {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
	}
	return resp, nil
}

// GetAccessKeyLastUsed reports which user owns an access key. Key usage is not tracked,
// so the last-use record always reads as never used.
func (iama *IamApiServer) GetAccessKeyLastUsed(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *GetAccessKeyLastUsedResponse, err *IamError) {
	resp = &GetAccessKeyLastUsedResponse{}
	accessKeyId := values.Get("AccessKeyId")
	if accessKeyId == "" {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("AccessKeyId is required")}
	}
	owner := iamlib.FindAccessKeyOwner(s3cfg, accessKeyId)
	if owner == nil {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the access key with id %s cannot be found", accessKeyId)}
	}
	userName := owner.UserName()
	resp.GetAccessKeyLastUsedResult.UserName = &userName
	resp.GetAccessKeyLastUsedResult.AccessKeyLastUsed = iamlib.NewAccessKeyNeverUsed()
	return resp, nil
}

func (iama *IamApiServer) CreateUser(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *CreateUserResponse) {
	resp = &CreateUserResponse{}
	userName := values.Get("UserName")
	resp.CreateUserResult.User.User = iamlib.NewUser(userName)
	s3cfg.Identities = append(s3cfg.Identities, &iam_pb.Identity{Name: userName})
	return resp
}

func (iama *IamApiServer) DeleteUser(s3cfg *iam_pb.S3ApiConfiguration, userName string) (resp *DeleteUserResponse, err *IamError) {
	resp = &DeleteUserResponse{}
	for i, ident := range s3cfg.Identities {
		if userName == ident.Name {
			// AWS IAM behavior: prevent deletion if user has dependent resources.
			if accounts := serviceAccountsOf(s3cfg, userName); len(accounts) > 0 {
				return resp, &IamError{
					Code:  iam.ErrCodeDeleteConflictException,
					Error: fmt.Errorf("cannot delete user %s: user has %d service account(s). Delete service accounts first", userName, len(accounts)),
				}
			}
			if len(ident.Credentials) > 0 {
				return resp, &IamError{
					Code:  iam.ErrCodeDeleteConflictException,
					Error: fmt.Errorf("cannot delete user %s: user has %d access key(s). Delete access keys first", userName, len(ident.Credentials)),
				}
			}
			// The credential manager removes the inline policies with the user.
			if iama.targetedCredentialManager(userName) == nil {
				policies := Policies{}
				if pErr := iama.s3ApiConfig.GetPolicies(&policies); pErr != nil && !errors.Is(pErr, filer_pb.ErrNotFound) {
					return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: pErr}
				}
				if policies.InlinePolicies != nil {
					if _, exists := policies.InlinePolicies[userName]; exists {
						delete(policies.InlinePolicies, userName)
						if pErr := iama.s3ApiConfig.PutPolicies(&policies); pErr != nil {
							return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: pErr}
						}
					}
				}
			}
			s3cfg.Identities = append(s3cfg.Identities[:i], s3cfg.Identities[i+1:]...)
			// Remove user from all groups
			removeUserFromAllGroups(s3cfg, userName)
			return resp, nil
		}
	}
	return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
}

func (iama *IamApiServer) GetUser(s3cfg *iam_pb.S3ApiConfiguration, userName string) (resp *GetUserResponse, err *IamError) {
	resp = &GetUserResponse{}
	for _, ident := range s3cfg.Identities {
		if userName == ident.Name {
			resp.GetUserResult.User.User = iamlib.NewUser(ident.Name)
			return resp, nil
		}
	}
	return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
}

// UpdateUser renames a user. persist stores the user with its new name, and what refers to it.
func (iama *IamApiServer) UpdateUser(s3cfg *iam_pb.S3ApiConfiguration, values url.Values, persist func() *IamError) (resp *UpdateUserResponse, err *IamError) {
	resp = &UpdateUserResponse{}
	userName := values.Get("UserName")
	newUserName := values.Get("NewUserName")
	if newUserName == "" {
		return resp, nil
	}

	// Find the source identity first
	var sourceIdent *iam_pb.Identity
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			sourceIdent = ident
			break
		}
	}
	if sourceIdent == nil {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
	}

	// No-op if renaming to the same name
	if newUserName == userName {
		return resp, nil
	}
	if nameErr := credential.ValidateUserOrGroupName(newUserName); nameErr != nil {
		return resp, &IamError{Code: "ValidationError", Error: nameErr}
	}
	if iama.iam != nil {
		if cm := iama.iam.GetCredentialManager(); cm != nil && cm.IsStaticIdentity(userName) {
			return resp, &IamError{Code: iam.ErrCodeUnmodifiableEntityException, Error: fmt.Errorf("user %s is in the configuration of the server, and is renamed there", userName)}
		}
	}

	// Check for name collision before renaming
	for _, ident := range s3cfg.Identities {
		if ident.Name == newUserName {
			return resp, &IamError{
				Code:  iam.ErrCodeEntityAlreadyExistsException,
				Error: fmt.Errorf("user %s already exists", newUserName),
			}
		}
	}
	// A user with the name of an account would be taken for it: for everyone if it
	// is "anonymous", or for the owner of the account's table buckets.
	if iama.iam != nil && iama.iam.IsAccountInUse(newUserName) {
		return resp, &IamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("%s is the name of an account", newUserName)}
	}
	if cm := iama.targetedCredentialManager(userName); cm != nil {
		err := cm.ClearUserLeftovers(context.Background(), newUserName)
		if err == nil {
			_, err = iama.dropLegacyUserPolicies(context.Background(), newUserName)
		}
		if err != nil {
			return resp, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err}
		}
	}
	// Check for inline policy collision
	policies := Policies{}
	if pErr := iama.s3ApiConfig.GetPolicies(&policies); pErr != nil && !errors.Is(pErr, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: pErr}
	}
	userPolicies, hasPolicies := policies.InlinePolicies[userName]
	if !s3api.LeftByRename(policies.InlinePolicies[newUserName], userPolicies) {
		return resp, &IamError{
			Code:  iam.ErrCodeEntityAlreadyExistsException,
			Error: fmt.Errorf("inline policies already exist for user %s", newUserName),
		}
	}

	// Both names have the policies while the user is renamed: the actions of a user
	// without its policies allow more than the policies did.
	if hasPolicies {
		policies.InlinePolicies[newUserName] = userPolicies
		defer func() { err = iama.dropPoliciesOfRenamedUser(userName, newUserName, userPolicies, err) }()
		if pErr := iama.s3ApiConfig.PutPolicies(&policies); pErr != nil {
			return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: pErr}
		}
	}
	sourceIdent.Name = newUserName
	// Update group membership references
	updateUserInGroups(s3cfg, userName, newUserName)
	// Update service account parent references
	for _, sa := range s3cfg.ServiceAccounts {
		if sa.ParentUser == userName {
			sa.ParentUser = newUserName
		}
	}
	return resp, persist()
}

// dropPoliciesOfRenamedUser removes the inline policies from the name that is not the user's
// after a rename that ended with err. Only the user's own policies go: another gateway can have
// created a user with that name since. It returns err, or what went wrong here.
func (iama *IamApiServer) dropPoliciesOfRenamedUser(oldName, newName string, own map[string]policy_engine.PolicyDocument, err *IamError) *IamError {
	unused := oldName
	if err != nil {
		switch {
		case iama.isUserMissing(newName), err.Code == iam.ErrCodeEntityAlreadyExistsException:
			unused = newName // another client may have created a user with that name meanwhile
		case !iama.isUserMissing(oldName):
			return err
		}
	}
	policies := Policies{}
	dropErr := iama.s3ApiConfig.GetPolicies(&policies)
	if stored, exists := policies.InlinePolicies[unused]; exists && dropErr == nil {
		maps.DeleteFunc(stored, func(policyName string, doc policy_engine.PolicyDocument) bool {
			ownDoc, found := own[policyName]
			return found && reflect.DeepEqual(doc, ownDoc)
		})
		if len(stored) == 0 {
			delete(policies.InlinePolicies, unused)
		}
		dropErr = iama.s3ApiConfig.PutPolicies(&policies)
	}
	if dropErr != nil && !errors.Is(dropErr, filer_pb.ErrNotFound) {
		glog.Warningf("rename user %s to %s: the inline policies are still stored for %s, too: %v", oldName, newName, unused, dropErr)
		if err == nil {
			return &IamError{Code: iam.ErrCodeServiceFailureException, Error: dropErr}
		}
	}
	return err
}

// isUserMissing reports whether the credential store is known to have no such user.
func (iama *IamApiServer) isUserMissing(userName string) bool {
	cm := iama.targetedCredentialManager(userName)
	if cm == nil {
		return false
	}
	_, err := cm.GetUser(context.Background(), userName)
	return errors.Is(err, credential.ErrUserNotFound)
}

func GetPolicyDocument(policy *string) (policy_engine.PolicyDocument, error) {
	var submitted policy_engine.SubmittedPolicy
	if err := json.Unmarshal([]byte(*policy), &submitted); err != nil {
		return policy_engine.PolicyDocument{}, err
	}
	if err := policy_engine.ValidatePolicy(&submitted.PolicyDocument); err != nil {
		return policy_engine.PolicyDocument{}, err
	}
	return submitted.PolicyDocument, nil
}

func (iama *IamApiServer) CreatePolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *CreatePolicyResponse, iamError *IamError) {
	resp = &CreatePolicyResponse{}
	policyName := values.Get("PolicyName")
	policyDocumentString := values.Get("PolicyDocument")
	policyDocument, err := GetPolicyDocument(&policyDocumentString)
	if err != nil {
		return resp, &IamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}
	policyId := Hash(&policyName)
	arn := fmt.Sprintf("arn:aws:iam:::policy/%s", policyName)
	resp.CreatePolicyResult.Policy.PolicyName = &policyName
	resp.CreatePolicyResult.Policy.Arn = &arn
	resp.CreatePolicyResult.Policy.PolicyId = &policyId
	policies := Policies{}
	// Note: Lock is already held by DoActions, no need to acquire here
	if err = iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if policies.Policies == nil {
		policies.Policies = make(map[string]policy_engine.PolicyDocument)
	}
	policies.Policies[policyName] = policyDocument
	if err = iama.s3ApiConfig.PutPolicies(&policies); err != nil {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	return resp, nil
}

type IamError struct {
	Code  string
	Error error
}

// checkInlinePolicy refuses, before anything is written, a document that the
// credential store would not keep: the S3 servers have only the actions then.
func (iama *IamApiServer) checkInlinePolicy(document policy_engine.PolicyDocument) *IamError {
	var cm *credential.CredentialManager
	if iama.iam != nil {
		cm = iama.iam.GetCredentialManager()
	}
	if cm != nil && cm.KeepsInlinePolicies() {
		return nil
	}
	actions, err := GetActions(&document)
	if err != nil {
		return &IamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}
	if cm == nil {
		return nil
	}
	if err = cm.CheckInlinePolicy(document); err == nil {
		// GetActions leaves out what no action stands for.
		grants := 0
		for _, statement := range document.Statement {
			grants += len(statement.Action.Strings()) * (len(statement.Resource.Strings()) + len(statement.NotResource.Strings()))
		}
		if len(actions) < grants {
			err = credential.ErrPolicyNotKept
		}
	}
	if err != nil {
		return &IamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	return nil
}

// https://docs.aws.amazon.com/IAM/latest/APIReference/API_PutUserPolicy.html
func (iama *IamApiServer) PutUserPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *PutUserPolicyResponse, iamError *IamError) {
	resp = &PutUserPolicyResponse{}
	userName := values.Get("UserName")
	policyName := values.Get("PolicyName")
	policyDocumentString := values.Get("PolicyDocument")
	policyDocument, err := GetPolicyDocument(&policyDocumentString)
	if err != nil {
		return resp, &IamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}
	if iamError = iama.checkInlinePolicy(policyDocument); iamError != nil {
		return resp, iamError
	}

	// Verify the user exists before persisting the policy
	var targetIdent *iam_pb.Identity
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			targetIdent = ident
			break
		}
	}
	if targetIdent == nil {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the user with name %s cannot be found", userName)}
	}

	// Persist inline policy to storage using per-user indexed structure
	policies := Policies{}
	if err = iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	userPolicies := policies.getOrCreateUserPolicies(userName)
	userPolicies[policyName] = policyDocument

	// Recompute aggregated actions (inline + managed)
	aggregatedActions, computeErr := computeAllActionsForUser(iama, userName, &policies, targetIdent, s3cfg)
	if computeErr != nil {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: computeErr}
	}
	hadAdmin := slices.Contains(targetIdent.Actions, s3_constants.ACTION_ADMIN)
	targetIdent.Actions = aggregatedActions

	// Without the policy it was made of, the Admin action is not bound to S3 and to a
	// condition any more, so it goes before the policy is replaced.
	if hadAdmin && !slices.Contains(aggregatedActions, s3_constants.ACTION_ADMIN) {
		if iamError = iama.storeIdentity(s3cfg, userName, &policies); iamError != nil {
			return resp, iamError
		}
	}
	if err = iama.s3ApiConfig.PutPolicies(&policies); err != nil {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	return resp, nil
}

// storeIdentity writes the actions that policies give the one identity a handler changed in
// s3cfg, or all of s3cfg if that is how it is stored.
func (iama *IamApiServer) storeIdentity(s3cfg *iam_pb.S3ApiConfiguration, userName string, policies *Policies) *IamError {
	if cm := iama.targetedCredentialManager(userName); cm != nil {
		if err := iama.persistIdentity(context.Background(), cm, s3cfg, userName, policies); err != nil {
			return &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err}
		}
	} else if err := iama.s3ApiConfig.PutS3ApiConfiguration(s3cfg); err != nil {
		return &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	return nil
}

func (iama *IamApiServer) GetUserPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *GetUserPolicyResponse, err *IamError) {
	resp = &GetUserPolicyResponse{}
	userName := values.Get("UserName")
	policyName := values.Get("PolicyName")
	for _, ident := range s3cfg.Identities {
		if userName != ident.Name {
			continue
		}

		resp.GetUserPolicyResult.UserName = userName
		resp.GetUserPolicyResult.PolicyName = policyName

		// Try to retrieve stored inline policy from persistent storage using per-user index
		policies := Policies{}
		if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			// Propagate storage errors
			return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}

		// Direct O(1) access to user's policy using per-user index
		if userPolicies := policies.InlinePolicies[userName]; userPolicies != nil {
			if policyDocument, exists := userPolicies[policyName]; exists {
				policyDocumentJSON, err := json.Marshal(policyDocument)
				if err != nil {
					return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
				}
				resp.GetUserPolicyResult.PolicyDocument = iamlib.PolicyDocumentText(policyDocumentJSON)
				return resp, nil
			} else {
				// User's inline policies exist but this specific policy does not
				return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: errors.New("policy not found")}
			}
		}

		if len(ident.Actions) == 0 {
			return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: errors.New("no actions found")}
		}

		policyDocument := policy_engine.PolicyDocument{Version: policyDocumentVersion}
		statements := make(map[string][]string)
		seenAction := make(map[string]map[string]bool)
		for _, action := range ident.Actions {
			// parse "Read:EXAMPLE-BUCKET" or "Read:EXAMPLE-BUCKET/prefix/*"
			// Use SplitN so the path component (which may contain ':') is preserved intact.
			act := strings.SplitN(action, ":", 2)

			resource := "*"
			if len(act) == 2 {
				// Preserve the stored path verbatim so bucket-level and
				// object-level resources remain distinguishable. GetActions
				// stores the path exactly as parsed from the original ARN
				// (e.g. "b-le*" for the bucket, "b-le*/*" for objects), and
				// reconstruction should not rewrite one into the other.
				resource = fmt.Sprintf("arn:aws:s3:::%s", act[1])
			}
			s3Action := fmt.Sprintf("s3:%s", MapToIdentitiesAction(act[0]))
			// Dedupe actions per resource: the Read/Write/List internal verbs map to
			// coarse wildcards (s3:Get*, s3:Put*, s3:List*), so multiple distinct
			// original actions can collapse to the same reconstructed verb.
			if seenAction[resource] == nil {
				seenAction[resource] = make(map[string]bool)
			}
			if seenAction[resource][s3Action] {
				continue
			}
			seenAction[resource][s3Action] = true
			statements[resource] = append(statements[resource], s3Action)
		}
		for resource, actions := range statements {
			isEqAction := false
			for i, statement := range policyDocument.Statement {
				// Use order-independent comparison to avoid duplicates from different action orderings
				if stringSlicesEqual(statement.Action.Strings(), actions) {
					policyDocument.Statement[i].Resource = policy_engine.NewStringOrStringSlicePtr(append(
						policyDocument.Statement[i].Resource.Strings(), resource)...)
					isEqAction = true
					break
				}
			}
			if isEqAction {
				continue
			}
			policyDocumentStatement := policy_engine.PolicyStatement{
				Effect:   policy_engine.PolicyEffectAllow,
				Action:   policy_engine.NewStringOrStringSlice(actions...),
				Resource: policy_engine.NewStringOrStringSlicePtr(resource),
			}
			policyDocument.Statement = append(policyDocument.Statement, policyDocumentStatement)
		}
		policyDocumentJSON, err := json.Marshal(policyDocument)
		if err != nil {
			return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		resp.GetUserPolicyResult.PolicyDocument = iamlib.PolicyDocumentText(policyDocumentJSON)
		return resp, nil
	}
	return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
}

// DeleteUserPolicy removes the inline policy from a user (clears their actions).
func (iama *IamApiServer) DeleteUserPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *DeleteUserPolicyResponse, err *IamError) {
	resp = &DeleteUserPolicyResponse{}
	userName := values.Get("UserName")
	policyName := values.Get("PolicyName")

	// First, verify the user exists in identities before modifying storage
	var targetIdent *iam_pb.Identity
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			targetIdent = ident
			break
		}
	}
	if targetIdent == nil {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
	}

	// User exists; now proceed with removing the stored inline policy from persistent storage
	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		// Propagate storage errors immediately
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	// Without this policy there is nothing to delete, and the user keeps its actions,
	// which can be from elsewhere.
	if _, found := policies.InlinePolicies[userName][policyName]; !found {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the user policy with name %s cannot be found", policyName)}
	}
	delete(policies.InlinePolicies[userName], policyName)

	// Recompute aggregated actions from remaining inline + managed policies
	aggregatedActions, computeErr := computeAllActionsForUser(iama, userName, &policies, targetIdent, s3cfg)
	if computeErr != nil {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: computeErr}
	}
	targetIdent.Actions = aggregatedActions

	// The identity is written before the policy is deleted, so that a delete that fails
	// half way still finds the policy when it is repeated. DoActions writes it again, for
	// the S3 servers: they read the policies when they get the identity.
	if err := iama.storeIdentity(s3cfg, userName, &policies); err != nil {
		return resp, err
	}
	if err := iama.s3ApiConfig.PutPolicies(&policies); err != nil {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	return resp, nil
}

// ListUserPolicies lists the names of inline policies attached to a user.
// https://docs.aws.amazon.com/IAM/latest/APIReference/API_ListUserPolicies.html
func (iama *IamApiServer) ListUserPolicies(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *ListUserPoliciesResponse, iamError *IamError) {
	resp = &ListUserPoliciesResponse{}
	userName := values.Get("UserName")
	if userName == "" {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}

	// Verify the user exists
	found := false
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			found = true
			break
		}
	}
	if !found {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
	}

	// List inline policy names from persistent storage
	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	if userPolicies := policies.InlinePolicies[userName]; userPolicies != nil {
		for policyName := range userPolicies {
			resp.ListUserPoliciesResult.PolicyNames = append(resp.ListUserPoliciesResult.PolicyNames, policyName)
		}
		sort.Strings(resp.ListUserPoliciesResult.PolicyNames)
	}
	resp.ListUserPoliciesResult.IsTruncated = false
	return resp, nil
}

// GetPolicy retrieves a managed policy by ARN.
func (iama *IamApiServer) GetPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *GetPolicyResponse, iamError *IamError) {
	resp = &GetPolicyResponse{}
	policyArn := values.Get("PolicyArn")
	policyName, iamError := parsePolicyArn(policyArn)
	if iamError != nil {
		return resp, iamError
	}

	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	if _, exists := policies.Policies[policyName]; !exists {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}

	policyId := Hash(&policyName)
	path := "/"
	defaultVersionId := policyDefaultVersionId
	isAttachable := true
	resp.GetPolicyResult.Policy.PolicyName = &policyName
	resp.GetPolicyResult.Policy.Arn = &policyArn
	resp.GetPolicyResult.Policy.PolicyId = &policyId
	resp.GetPolicyResult.Policy.Path = &path
	resp.GetPolicyResult.Policy.DefaultVersionId = &defaultVersionId
	resp.GetPolicyResult.Policy.IsAttachable = &isAttachable
	return resp, nil
}

// DeletePolicy removes a managed policy. Rejects deletion if the policy is still attached to any user
// (matching AWS IAM behavior: must detach before deleting).
func (iama *IamApiServer) DeletePolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *DeletePolicyResponse, iamError *IamError) {
	resp = &DeletePolicyResponse{}
	policyArn := values.Get("PolicyArn")
	policyName, iamError := parsePolicyArn(policyArn)
	if iamError != nil {
		return resp, iamError
	}

	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	if _, exists := policies.Policies[policyName]; !exists {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}

	// Reject deletion if the policy is still attached to any user
	for _, ident := range s3cfg.Identities {
		for _, name := range ident.PolicyNames {
			if name == policyName {
				return resp, &IamError{
					Code:  iam.ErrCodeDeleteConflictException,
					Error: fmt.Errorf("policy %s is still attached to user %s", policyName, ident.Name),
				}
			}
		}
	}

	// Reject deletion if the policy is attached to any group
	if groupName, attached := isPolicyAttachedToAnyGroup(s3cfg, policyName); attached {
		return resp, &IamError{
			Code:  iam.ErrCodeDeleteConflictException,
			Error: fmt.Errorf("policy %s is still attached to group %s", policyName, groupName),
		}
	}

	delete(policies.Policies, policyName)
	if err := iama.s3ApiConfig.PutPolicies(&policies); err != nil {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	return resp, nil
}

// ListPolicies lists all managed policies.
func (iama *IamApiServer) ListPolicies(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *ListPoliciesResponse, iamError *IamError) {
	resp = &ListPoliciesResponse{}
	if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
		return resp, nil
	}
	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	for policyName := range policies.Policies {
		name := policyName
		arn := fmt.Sprintf("arn:aws:iam:::policy/%s", name)
		policyId := Hash(&name)
		resp.ListPoliciesResult.Policies = append(resp.ListPoliciesResult.Policies, &iam.Policy{
			PolicyName: &name,
			Arn:        &arn,
			PolicyId:   &policyId,
		})
	}
	return resp, nil
}

// CreatePolicyVersion replaces a managed policy's document with a new version.
// SeaweedFS keeps a single current document per managed policy (no version
// history), so the new document always becomes version "v1" / the default. This
// is what the AWS Terraform provider calls to update an aws_iam_policy in place.
// https://docs.aws.amazon.com/IAM/latest/APIReference/API_CreatePolicyVersion.html
func (iama *IamApiServer) CreatePolicyVersion(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *CreatePolicyVersionResponse, iamError *IamError) {
	resp = &CreatePolicyVersionResponse{}
	policyArn := values.Get("PolicyArn")
	policyName, iamError := parsePolicyArn(policyArn)
	if iamError != nil {
		return resp, iamError
	}
	policyDocumentString := values.Get("PolicyDocument")
	if policyDocumentString == "" {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("PolicyDocument is required")}
	}
	// SeaweedFS stores a single, always-default managed policy version. On AWS,
	// SetAsDefault=false stages a non-default version without activating it; we
	// can't honor that, so reject it rather than silently changing permissions.
	if !strings.EqualFold(values.Get("SetAsDefault"), "true") {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("SetAsDefault must be true: SeaweedFS stores a single managed policy version")}
	}
	policyDocument, err := GetPolicyDocument(&policyDocumentString)
	if err != nil {
		return resp, &IamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}

	policies := Policies{}
	if err = iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if _, exists := policies.Policies[policyName]; !exists {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}
	policies.Policies[policyName] = policyDocument
	if err = iama.s3ApiConfig.PutPolicies(&policies); err != nil {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	// The denormalized Identity.Actions caches were derived from the old
	// document; refresh every identity that has this managed policy attached
	// (directly or via group membership) so the new document takes effect.
	recomputeActionsForManagedPolicy(iama, s3cfg, &policies, policyName)

	versionId := policyDefaultVersionId
	isDefault := true
	document := policyDocumentString
	resp.CreatePolicyVersionResult.PolicyVersion = iam.PolicyVersion{
		VersionId:        &versionId,
		IsDefaultVersion: &isDefault,
		Document:         &document,
	}
	return resp, nil
}

// ListPolicyVersions lists the versions of a managed policy. SeaweedFS stores a
// single current document per policy, so exactly one version ("v1", the
// default) is reported.
// https://docs.aws.amazon.com/IAM/latest/APIReference/API_ListPolicyVersions.html
func (iama *IamApiServer) ListPolicyVersions(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *ListPolicyVersionsResponse, iamError *IamError) {
	resp = &ListPolicyVersionsResponse{}
	policyName, iamError := parsePolicyArn(values.Get("PolicyArn"))
	if iamError != nil {
		return resp, iamError
	}
	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if _, exists := policies.Policies[policyName]; !exists {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}

	versionId := policyDefaultVersionId
	isDefault := true
	resp.ListPolicyVersionsResult.Versions = []*iam.PolicyVersion{{
		VersionId:        &versionId,
		IsDefaultVersion: &isDefault,
	}}
	resp.ListPolicyVersionsResult.IsTruncated = false
	return resp, nil
}

// GetPolicyVersion returns the document for a managed policy version. Only the
// single stored version ("v1") exists.
// https://docs.aws.amazon.com/IAM/latest/APIReference/API_GetPolicyVersion.html
func (iama *IamApiServer) GetPolicyVersion(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *GetPolicyVersionResponse, iamError *IamError) {
	resp = &GetPolicyVersionResponse{}
	policyName, iamError := parsePolicyArn(values.Get("PolicyArn"))
	if iamError != nil {
		return resp, iamError
	}
	versionId := values.Get("VersionId")
	if versionId == "" {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("VersionId is required")}
	}
	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	policyDocument, exists := policies.Policies[policyName]
	if !exists {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}
	if versionId != policyDefaultVersionId {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy version %s not found", versionId)}
	}
	policyDocumentJSON, err := json.Marshal(policyDocument)
	if err != nil {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	isDefault := true
	document := iamlib.PolicyDocumentText(policyDocumentJSON)
	resp.GetPolicyVersionResult.PolicyVersion = iam.PolicyVersion{
		VersionId:        &versionId,
		IsDefaultVersion: &isDefault,
		Document:         &document,
	}
	return resp, nil
}

// DeletePolicyVersion is accepted for API completeness. With a single stored
// version that is always the default, the only valid responses are NoSuchEntity
// (unknown version) and the AWS "cannot delete the default version" conflict.
// https://docs.aws.amazon.com/IAM/latest/APIReference/API_DeletePolicyVersion.html
func (iama *IamApiServer) DeletePolicyVersion(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *DeletePolicyVersionResponse, iamError *IamError) {
	resp = &DeletePolicyVersionResponse{}
	policyName, iamError := parsePolicyArn(values.Get("PolicyArn"))
	if iamError != nil {
		return resp, iamError
	}
	versionId := values.Get("VersionId")
	if versionId == "" {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("VersionId is required")}
	}
	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if _, exists := policies.Policies[policyName]; !exists {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}
	if versionId == policyDefaultVersionId {
		return resp, &IamError{Code: iam.ErrCodeDeleteConflictException, Error: fmt.Errorf("cannot delete the default version of policy %s", policyName)}
	}
	return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy version %s not found", versionId)}
}

// recomputeActionsForManagedPolicy refreshes Identity.Actions for every identity
// affected by a change to the managed policy named policyName: users with the
// policy attached directly, and members of groups the policy is attached to.
func recomputeActionsForManagedPolicy(iama *IamApiServer, s3cfg *iam_pb.S3ApiConfiguration, policies *Policies, policyName string) {
	affected := make(map[string]*iam_pb.Identity)
	identIndex := make(map[string]*iam_pb.Identity, len(s3cfg.Identities))
	for _, ident := range s3cfg.Identities {
		identIndex[ident.Name] = ident
		for _, pn := range ident.PolicyNames {
			if pn == policyName {
				affected[ident.Name] = ident
				break
			}
		}
	}
	for _, g := range s3cfg.Groups {
		attached := false
		for _, pn := range g.PolicyNames {
			if pn == policyName {
				attached = true
				break
			}
		}
		if !attached {
			continue
		}
		for _, member := range g.Members {
			if ident, ok := identIndex[member]; ok {
				affected[member] = ident
			}
		}
	}
	for name, ident := range affected {
		aggregatedActions, err := computeAllActionsForUser(iama, name, policies, ident, s3cfg)
		if err != nil {
			glog.Warningf("Failed to recompute actions for user %s after managed policy %s change: %v", name, policyName, err)
			continue
		}
		ident.Actions = aggregatedActions
	}
}

// AttachUserPolicy attaches a managed policy to a user.
func (iama *IamApiServer) AttachUserPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *AttachUserPolicyResponse, iamError *IamError) {
	resp = &AttachUserPolicyResponse{}
	userName := values.Get("UserName")
	policyArn := values.Get("PolicyArn")
	policyName, iamError := parsePolicyArn(policyArn)
	if iamError != nil {
		return resp, iamError
	}

	// Verify managed policy exists
	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if _, exists := policies.Policies[policyName]; !exists {
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}

	// Find user and attach policy
	for _, ident := range s3cfg.Identities {
		if ident.Name != userName {
			continue
		}
		// Check if already attached
		for _, name := range ident.PolicyNames {
			if name == policyName {
				return resp, nil // Already attached, idempotent
			}
		}
		prevPolicyNames := ident.PolicyNames
		ident.PolicyNames = append(ident.PolicyNames, policyName)

		// Recompute aggregated actions (inline + managed + group)
		aggregatedActions, err := computeAllActionsForUser(iama, userName, &policies, ident, s3cfg)
		if err != nil {
			// Roll back PolicyNames to keep identity consistent
			ident.PolicyNames = prevPolicyNames
			return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to compute actions after attaching policy: %w", err)}
		}
		ident.Actions = aggregatedActions
		return resp, nil
	}
	return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
}

// DetachUserPolicy detaches a managed policy from a user.
func (iama *IamApiServer) DetachUserPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *DetachUserPolicyResponse, iamError *IamError) {
	resp = &DetachUserPolicyResponse{}
	userName := values.Get("UserName")
	policyArn := values.Get("PolicyArn")
	policyName, iamError := parsePolicyArn(policyArn)
	if iamError != nil {
		return resp, iamError
	}

	for _, ident := range s3cfg.Identities {
		if ident.Name != userName {
			continue
		}
		// Find and remove policy name from the list
		prevPolicyNames := make([]string, len(ident.PolicyNames))
		copy(prevPolicyNames, ident.PolicyNames)

		found := false
		for i, name := range ident.PolicyNames {
			if name == policyName {
				ident.PolicyNames = append(ident.PolicyNames[:i], ident.PolicyNames[i+1:]...)
				found = true
				break
			}
		}
		if !found {
			return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s is not attached to user %s", policyName, userName)}
		}

		// Recompute aggregated actions (inline + managed)
		policies := Policies{}
		if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			// Roll back PolicyNames on storage error
			ident.PolicyNames = prevPolicyNames
			return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		aggregatedActions, err := computeAllActionsForUser(iama, userName, &policies, ident, s3cfg)
		if err != nil {
			// Roll back PolicyNames to keep identity consistent
			ident.PolicyNames = prevPolicyNames
			return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to compute actions after detaching policy: %w", err)}
		}
		ident.Actions = aggregatedActions
		return resp, nil
	}
	return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
}

// ListAttachedUserPolicies lists the managed policies attached to a user.
func (iama *IamApiServer) ListAttachedUserPolicies(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *ListAttachedUserPoliciesResponse, iamError *IamError) {
	resp = &ListAttachedUserPoliciesResponse{}
	userName := values.Get("UserName")
	for _, ident := range s3cfg.Identities {
		if ident.Name != userName {
			continue
		}
		if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
			return resp, nil
		}
		for _, policyName := range ident.PolicyNames {
			name := policyName
			arn := fmt.Sprintf("arn:aws:iam:::policy/%s", name)
			resp.ListAttachedUserPoliciesResult.AttachedPolicies = append(
				resp.ListAttachedUserPoliciesResult.AttachedPolicies,
				&iam.AttachedPolicy{PolicyName: &name, PolicyArn: &arn},
			)
		}
		return resp, nil
	}
	return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
}

// computeAllActionsForUser computes the union of actions from user inline policies,
// user managed policies, group inline policies, and group managed policies.
// If s3cfg is provided, group memberships are resolved to include group policies.
func computeAllActionsForUser(iama *IamApiServer, userName string, policies *Policies, ident *iam_pb.Identity, s3cfgs ...*iam_pb.S3ApiConfiguration) ([]string, error) {
	actionSet := make(map[string]bool)
	var aggregatedActions []string

	addUniqueActions := func(actions []string) {
		for _, action := range actions {
			if !actionSet[action] {
				actionSet[action] = true
				aggregatedActions = append(aggregatedActions, action)
			}
		}
	}

	// Include user inline policy actions
	inlineActions, err := computeAggregatedActionsForUser(iama, userName, policies)
	if err != nil {
		return nil, err
	}
	addUniqueActions(inlineActions)

	// The S3 servers read managed and group policies themselves. An Admin action
	// made of one would administer IAM too, and outlive the policy.
	addPolicyActions := func(actions []string) {
		addUniqueActions(slices.DeleteFunc(actions, func(action string) bool {
			return action == s3_constants.ACTION_ADMIN
		}))
	}

	// Include user managed policy actions
	for _, policyName := range ident.PolicyNames {
		if policyDoc, exists := policies.Policies[policyName]; exists {
			actions, err := GetActions(&policyDoc)
			if err != nil {
				glog.Warningf("Failed to get actions from managed policy '%s' for user %s: %v", policyName, userName, err)
				continue
			}
			addPolicyActions(actions)
		}
	}

	// Include group policies (both inline and managed) if s3cfg is available
	if len(s3cfgs) > 0 && s3cfgs[0] != nil {
		s3cfg := s3cfgs[0]
		for _, g := range s3cfg.Groups {
			if g.Disabled {
				continue
			}
			isMember := false
			for _, m := range g.Members {
				if m == userName {
					isMember = true
					break
				}
			}
			if !isMember {
				continue
			}
			// Group managed policies
			for _, policyName := range g.PolicyNames {
				if policyDoc, exists := policies.Policies[policyName]; exists {
					actions, err := GetActions(&policyDoc)
					if err != nil {
						glog.Warningf("Failed to get actions from group managed policy '%s' (group %s) for user %s: %v", policyName, g.Name, userName, err)
						continue
					}
					addPolicyActions(actions)
				}
			}
			// Group inline policies
			if groupPolicies := policies.GroupInlinePolicies[g.Name]; groupPolicies != nil {
				for policyName, policyDoc := range groupPolicies {
					actions, err := GetActions(&policyDoc)
					if err != nil {
						glog.V(1).Infof("the inline policy '%s' of group %s gives user %s no actions: %v", policyName, g.Name, userName, err)
						continue
					}
					addPolicyActions(actions)
				}
			}
		}
	}

	return aggregatedActions, nil
}

// GetActions returns the actions that stand for what a policy allows, and an error if none stands
// for a part of it. There are no actions for a policy with a Deny.
func GetActions(policy *policy_engine.PolicyDocument) ([]string, error) {
	var actions []string
	var unmapped error

	for _, statement := range policy.Statement {
		if statement.Effect != policy_engine.PolicyEffectAllow {
			return nil, fmt.Errorf("not a valid effect: '%s'. Only 'Allow' is possible", statement.Effect)
		}
		for _, resource := range statement.Resource.Strings() {
			// Parse "arn:aws:s3:::my-bucket/shared/*"; the path may hold colons itself
			res := strings.SplitN(resource, ":", 6)
			if len(res) != 6 || res[0] != "arn" || res[1] != "aws" || res[2] != "s3" {
				continue
			}
			for _, action := range statement.Action.Strings() {
				// Parse "s3:Get*"
				act := strings.Split(action, ":")
				if len(act) != 2 || act[0] != "s3" {
					continue
				}
				statementAction := MapToStatementAction(act[1])

				if statementAction == "" {
					unmapped = fmt.Errorf("not a valid action: '%s'", act[1])
					continue
				}

				path := res[5]
				if path == "*" {
					actions = append(actions, statementAction)
					continue
				}
				actions = append(actions, fmt.Sprintf("%s:%s", statementAction, path))
			}
		}
	}
	return actions, unmapped
}

func (iama *IamApiServer) CreateAccessKey(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *CreateAccessKeyResponse, iamErr *IamError) {
	resp = &CreateAccessKeyResponse{}
	userName := values.Get("UserName")
	status := iam.StatusTypeActive

	accessKeyId := values.Get("AccessKeyId")
	secretAccessKey := values.Get("SecretAccessKey")
	if accessKeyId != "" {
		if err := iamlib.ValidateCallerSuppliedAccessKeyId(accessKeyId); err != nil {
			return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: err}
		}
	}
	if secretAccessKey != "" {
		if err := iamlib.ValidateCallerSuppliedSecretAccessKey(secretAccessKey); err != nil {
			return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: err}
		}
	}
	if (accessKeyId != "") != (secretAccessKey != "") {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("AccessKeyId and SecretAccessKey must be supplied together")}
	}
	if owner := iamlib.FindAccessKeyOwner(s3cfg, accessKeyId); owner != nil {
		glog.V(4).Infof("CreateAccessKey: supplied AccessKeyId already in use by %s %s", owner.Type, owner.Name)
		return resp, &IamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("AccessKeyId is already in use")}
	}
	if accessKeyId == "" {
		var err error
		accessKeyId, err = StringWithCharset(21, charsetUpper)
		if err != nil {
			return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to generate access key: %w", err)}
		}
	}
	if secretAccessKey == "" {
		var err error
		secretAccessKey, err = StringWithCharset(42, charset)
		if err != nil {
			return resp, &IamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to generate secret key: %w", err)}
		}
	}

	resp.CreateAccessKeyResult.AccessKey.AccessKeyId = &accessKeyId
	resp.CreateAccessKeyResult.AccessKey.SecretAccessKey = &secretAccessKey
	resp.CreateAccessKeyResult.AccessKey.UserName = &userName
	resp.CreateAccessKeyResult.AccessKey.Status = &status
	changed := false
	for _, ident := range s3cfg.Identities {
		if userName == ident.Name {
			ident.Credentials = append(ident.Credentials,
				&iam_pb.Credential{AccessKey: accessKeyId, SecretKey: secretAccessKey, Status: accessKeyStatusActive})
			changed = true
			break
		}
	}
	if !changed {
		if nameErr := credential.ValidateUserOrGroupName(userName); nameErr != nil {
			return resp, &IamError{Code: "ValidationError", Error: nameErr}
		}
		s3cfg.Identities = append(s3cfg.Identities,
			&iam_pb.Identity{
				Name: userName,
				Credentials: []*iam_pb.Credential{
					{
						AccessKey: accessKeyId,
						SecretKey: secretAccessKey,
						Status:    accessKeyStatusActive,
					},
				},
			},
		)
	}
	return resp, nil
}

// UpdateAccessKey updates the status of an access key (Active or Inactive).
func (iama *IamApiServer) UpdateAccessKey(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *UpdateAccessKeyResponse, err *IamError) {
	resp = &UpdateAccessKeyResponse{}
	userName := values.Get("UserName")
	accessKeyId := values.Get("AccessKeyId")
	status := values.Get("Status")

	if userName == "" {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}
	if accessKeyId == "" {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("AccessKeyId is required")}
	}
	if err := validateAccessKeyStatus(status); err != nil {
		return resp, &IamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}

	for _, ident := range s3cfg.Identities {
		if ident.Name != userName {
			continue
		}
		for _, cred := range ident.Credentials {
			if cred.AccessKey == accessKeyId {
				cred.Status = status
				return resp, nil
			}
		}
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the access key with id %s for user %s cannot be found", accessKeyId, userName)}
	}
	return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
}

func (iama *IamApiServer) DeleteAccessKey(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*DeleteAccessKeyResponse, *IamError) {
	resp := &DeleteAccessKeyResponse{}
	userName := values.Get("UserName")
	accessKeyId := values.Get("AccessKeyId")
	for _, ident := range s3cfg.Identities {
		if userName != ident.Name {
			continue
		}
		for i, cred := range ident.Credentials {
			if cred.AccessKey == accessKeyId {
				ident.Credentials = append(ident.Credentials[:i], ident.Credentials[i+1:]...)
				return resp, nil
			}
		}
		return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the access key with id %s for user %s cannot be found", accessKeyId, userName)}
	}
	return resp, &IamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(USER_DOES_NOT_EXIST, userName)}
}

// handleImplicitUsername adds the name of the authenticated caller to values
// when 'UserName' is not specified, per AWS: "If you do not specify a user name,
// IAM determines the user name implicitly based on the Amazon Web Services
// access key ID signing the request." The name comes from the identity the
// authentication middleware verified, which the request context carries; the
// Authorization header itself is attacker-controlled and is never re-parsed.
func (iama *IamApiServer) handleImplicitUsername(r *http.Request, values url.Values) {
	if values.Get("UserName") != "" {
		return
	}
	if name := s3_constants.GetIdentityNameFromContext(r); name != "" {
		values.Set("UserName", name)
	}
}

// targetedCredentialManager returns the credential manager through which a change to the named
// identity is written on its own instead of via SaveConfiguration, or nil when this server has
// none, or the identity is static: static identities live outside the store and keep the
// full-save path.
func (iama *IamApiServer) targetedCredentialManager(userName string) *credential.CredentialManager {
	if iama.iam == nil {
		return nil
	}
	cm := iama.iam.GetCredentialManager()
	if cm == nil || cm.IsStaticIdentity(userName) {
		return nil
	}
	return cm
}

// dropLegacyUserPolicies is for a name that no user has any more. A new user would get them.
func (iama *IamApiServer) dropLegacyUserPolicies(ctx context.Context, userName string) (bool, error) {
	if configure, ok := iama.s3ApiConfig.(*IamS3ApiConfigure); ok {
		return configure.dropLegacyUserPolicies(ctx, userName)
	}
	return false, nil
}

// storeNewUser creates a user. isNew is false if the configuration has one of that name.
func (iama *IamApiServer) storeNewUser(ctx context.Context, cm *credential.CredentialManager, identity *iam_pb.Identity, isNew bool) error {
	if isNew {
		if _, err := iama.dropLegacyUserPolicies(ctx, identity.Name); err != nil {
			return err
		}
	}
	return cm.CreateUser(ctx, identity)
}

// findIdentityByName returns the identity named userName in s3cfg, or nil.
func findIdentityByName(s3cfg *iam_pb.S3ApiConfiguration, userName string) *iam_pb.Identity {
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			return ident
		}
	}
	return nil
}

// groupsWithMember returns the groups in s3cfg that list userName as a member. Taken before a
// handler renames the user, it names the group records that handler will change.
func groupsWithMember(s3cfg *iam_pb.S3ApiConfiguration, userName string) []*iam_pb.Group {
	var groups []*iam_pb.Group
	for _, g := range s3cfg.Groups {
		for _, m := range g.Members {
			if m == userName {
				groups = append(groups, g)
				break
			}
		}
	}
	return groups
}

// serviceAccountsOf returns the service accounts in s3cfg whose parent is userName.
func serviceAccountsOf(s3cfg *iam_pb.S3ApiConfiguration, userName string) []*iam_pb.ServiceAccount {
	var accounts []*iam_pb.ServiceAccount
	for _, sa := range s3cfg.ServiceAccounts {
		if sa.ParentUser == userName {
			accounts = append(accounts, sa)
		}
	}
	return accounts
}

// changeIdentity runs handler, which changes one user of s3cfg, on the user as it is stored by
// now, and writes that user alone. Another server may have changed it since s3cfg was loaded; if
// one does before the write, handler runs again on that.
func changeIdentity(ctx context.Context, cm *credential.CredentialManager, s3cfg *iam_pb.S3ApiConfiguration, userName string, handler func() *IamError) *IamError {
	i := slices.IndexFunc(s3cfg.Identities, func(ident *iam_pb.Identity) bool { return ident.Name == userName })
	if i < 0 {
		return handler() // it says which entity is missing
	}
	var refused *IamError
	err := cm.ChangeUser(ctx, userName, func(stored *iam_pb.Identity) error {
		s3cfg.Identities[i] = stored
		if refused = handler(); refused != nil {
			return refused.Error
		}
		return nil
	})
	return changeError(refused, err)
}

// changeGroup is changeIdentity for a handler that changes one group of s3cfg.
func changeGroup(ctx context.Context, cm *credential.CredentialManager, s3cfg *iam_pb.S3ApiConfiguration, groupName string, handler func() *IamError) *IamError {
	i := slices.IndexFunc(s3cfg.Groups, func(g *iam_pb.Group) bool { return g.Name == groupName })
	if i < 0 {
		return handler()
	}
	var refused *IamError
	err := cm.ChangeGroup(ctx, groupName, func(stored *iam_pb.Group) error {
		s3cfg.Groups[i] = stored
		if refused = handler(); refused != nil {
			return refused.Error
		}
		return nil
	})
	return changeError(refused, err)
}

// changeError returns what a handler refused, or else the error of the store.
func changeError(refused *IamError, err error) *IamError {
	if refused == nil && err != nil {
		return &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err}
	}
	return refused
}

// persistIdentity writes the actions that policies give a user through the credential manager,
// which propagates the user. What else the user has stays as it is stored by now. Without
// policies it takes those that are stored by then, which another server may change too.
func (iama *IamApiServer) persistIdentity(ctx context.Context, cm *credential.CredentialManager, s3cfg *iam_pb.S3ApiConfiguration, userName string, policies *Policies) error {
	return cm.ChangeUser(ctx, userName, func(stored *iam_pb.Identity) error {
		current := policies
		if current == nil {
			current = &Policies{}
			if err := iama.s3ApiConfig.GetPolicies(current); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
				return err
			}
		}
		actions, err := computeAllActionsForUser(iama, userName, current, stored, s3cfg)
		if err != nil {
			return err
		}
		stored.Actions = actions
		return nil
	})
}

// persistActions is persistIdentity for the users of a policy that is not theirs alone.
func (iama *IamApiServer) persistActions(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, userNames []string, policies *Policies) error {
	cm := iama.targetedCredentialManager("")
	if cm == nil {
		return iama.s3ApiConfig.PutS3ApiConfiguration(s3cfg)
	}
	for _, userName := range userNames {
		if cm.IsStaticIdentity(userName) {
			continue
		}
		if err := iama.persistIdentity(ctx, cm, s3cfg, userName, policies); err != nil && !errors.Is(err, credential.ErrUserNotFound) {
			return err
		}
	}
	return nil
}

// republishIdentity propagates a user as it is stored by now, which brings the S3 servers up to
// date, and reloads this one.
func (iama *IamApiServer) republishIdentity(ctx context.Context, cm *credential.CredentialManager, userName string) error {
	if err := cm.ChangeUser(ctx, userName, func(*iam_pb.Identity) error { return nil }); err != nil {
		return err
	}
	if err := iama.iam.LoadS3ApiConfigurationFromCredentialManager(); err != nil {
		glog.Warningf("Failed to reload IAM configuration: %v", err)
	}
	return nil
}

// reloadIfMissing reloads this server when there was nothing to delete: an earlier delete
// may have been stored without the reload after it.
func (iama *IamApiServer) reloadIfMissing(iamErr *IamError) {
	if iama.iam == nil || iamErr.Code != iam.ErrCodeNoSuchEntityException {
		return
	}
	if err := iama.iam.LoadS3ApiConfigurationFromCredentialManager(); err != nil {
		glog.Warningf("Failed to reload IAM configuration: %v", err)
	}
}

// persistRenamedIdentity writes a user renamed from oldName to newName by UpdateUser through the
// credential manager: the identity, the groups that listed the old name and the service accounts
// it parented. UpdateUser under the old name moves the record in stores that treat a changed Name
// as a rename (filer_etc, memory), and the propagating store propagates the new identity and the
// old name's removal; the handler has copied the inline policies to the new name before. A store
// that did not move the record still holds the user under the old name; the caller is told so
// (false) and keeps the full save, which is what renames such a store today.
func persistRenamedIdentity(ctx context.Context, cm *credential.CredentialManager, s3cfg *iam_pb.S3ApiConfiguration, oldName, newName string, groups []*iam_pb.Group, accounts []*iam_pb.ServiceAccount) (bool, error) {
	if findIdentityByName(s3cfg, newName) == nil {
		return false, credential.ErrUserNotFound
	}
	stored, err := cm.GetUser(ctx, oldName)
	if err != nil {
		return false, err
	}
	// What another server has changed since s3cfg was loaded moves along.
	renamed := proto.Clone(stored).(*iam_pb.Identity)
	renamed.Name = newName
	if err := cm.UpdateUser(ctx, oldName, renamed); err != nil {
		return false, err
	}
	if _, err := cm.GetUser(ctx, newName); err != nil {
		return false, nil
	}
	if cm.IsTakenByAnother(ctx, oldName, renamed) {
		return false, credential.ErrUserAlreadyExists
	}
	for _, g := range groups {
		if err := cm.ChangeGroup(ctx, g.Name, func(stored *iam_pb.Group) error {
			if i := slices.Index(stored.Members, oldName); i >= 0 {
				stored.Members[i] = newName
			}
			return nil
		}); err != nil {
			return false, fmt.Errorf("update group %s: %w", g.Name, err)
		}
	}
	for _, sa := range accounts {
		if err := cm.UpdateServiceAccount(ctx, sa.Id, sa); err != nil {
			return false, fmt.Errorf("update service account %s: %w", sa.Id, err)
		}
	}
	return true, nil
}

// persistRenamedGroup moves a group renamed by UpdateGroup to its new name through the credential
// manager. The old group stays complete until the new one is, so a failure does not change what
// members may do.
func persistRenamedGroup(ctx context.Context, cm *credential.CredentialManager, s3cfg *iam_pb.S3ApiConfiguration, oldName, newName string) error {
	policyNames, err := cm.ListGroupInlinePolicies(ctx, oldName)
	if err != nil {
		return fmt.Errorf("list inline policies for group %s: %w", oldName, err)
	}
	var group *iam_pb.Group
	for _, g := range s3cfg.Groups {
		if g.Name == newName {
			group = g
		}
	}
	if err := createEmptyGroup(ctx, cm, newName); err != nil {
		return err
	}
	for _, policyName := range policyNames {
		var doc *policy_engine.PolicyDocument
		if doc, err = cm.GetGroupInlinePolicy(ctx, oldName, policyName); err == nil && doc != nil {
			err = cm.PutGroupInlinePolicy(ctx, newName, policyName, *doc)
		}
		if err != nil {
			err = fmt.Errorf("copy inline policy %s to group %s: %w", policyName, newName, err)
			break
		}
	}
	if err == nil {
		// The group gets its members last, when all of its policies are in place.
		err = cm.UpdateGroup(ctx, group)
	}
	if err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if cleanupErr := removeGroup(cleanupCtx, cm, newName, policyNames); cleanupErr != nil {
			glog.Warningf("remove group %s after a failed rename: %v", newName, cleanupErr)
		}
		return err
	}
	if err := removeGroup(ctx, cm, oldName, policyNames); err != nil {
		glog.Warningf("group %s is renamed to %s but is still stored under its old name; delete group %s to finish: %v", oldName, newName, oldName, err)
		return err
	}
	return nil
}

// createEmptyGroup creates a group that has nothing yet, not even the inline policies that an
// earlier group left under the name.
func createEmptyGroup(ctx context.Context, cm *credential.CredentialManager, groupName string) error {
	if err := cm.CreateGroup(ctx, &iam_pb.Group{Name: groupName}); err != nil {
		return fmt.Errorf("create group %s: %w", groupName, err)
	}
	policyNames, err := cm.ListGroupInlinePolicies(ctx, groupName)
	if err == nil {
		err = deleteGroupInlinePolicies(ctx, cm, groupName, policyNames)
	}
	if err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if cleanupErr := cm.DeleteGroup(cleanupCtx, groupName); cleanupErr != nil {
			glog.Warningf("remove group %s after a failed creation: %v", groupName, cleanupErr)
		}
		return fmt.Errorf("clear the inline policies of an earlier group %s: %w", groupName, err)
	}
	return nil
}

// removeGroup deletes a group's record and then its inline policies, so that a group is never
// left with only some of them. A policy that stays behind goes when the name is used again.
func removeGroup(ctx context.Context, cm *credential.CredentialManager, groupName string, policyNames []string) error {
	if err := cm.DeleteGroup(ctx, groupName); err != nil {
		return fmt.Errorf("delete group %s: %w", groupName, err)
	}
	if err := deleteGroupInlinePolicies(ctx, cm, groupName, policyNames); err != nil {
		glog.Warningf("after deleting group %s: %v", groupName, err)
	}
	return nil
}

func deleteGroupInlinePolicies(ctx context.Context, cm *credential.CredentialManager, groupName string, policyNames []string) error {
	for _, policyName := range policyNames {
		if err := cm.DeleteGroupInlinePolicy(ctx, groupName, policyName); err != nil {
			return fmt.Errorf("remove inline policy %s from group %s: %w", policyName, groupName, err)
		}
	}
	return nil
}

func (iama *IamApiServer) DoActions(w http.ResponseWriter, r *http.Request) {
	// Lock to prevent concurrent read-modify-write race conditions
	policyLock.Lock()
	defer policyLock.Unlock()

	r, reqID := request_id.Ensure(r)

	if err := r.ParseForm(); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	values := r.PostForm
	if iama.iam != nil {
		action := r.Form.Get("Action") // it can be in the URL, too
		switch action {
		case "CreateAccessKey", "DeleteAccessKey", "UpdateAccessKey":
			iama.handleImplicitUsername(r, values)
		}
		if err := s3api.StaticUserError(iama.iam.GetCredentialManager(), action, values); err != nil {
			writeIamErrorResponse(w, r, reqID, &IamError{Code: iam.ErrCodeUnmodifiableEntityException, Error: err})
			return
		}
	}
	s3cfg := &iam_pb.S3ApiConfiguration{}
	if err := iama.s3ApiConfig.GetS3ApiConfiguration(s3cfg); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	if s3api.KeyOwnerChanged(s3cfg, r.Form.Get("Action"), values) {
		writeIamErrorResponse(w, r, reqID, &IamError{Code: iam.ErrCodeConcurrentModificationException, Error: errors.New("the user was renamed meanwhile, try again")})
		return
	}

	glog.V(4).Infof("DoActions: %+v", iamlib.RedactSensitiveFormValues(values))
	var response iamlib.RequestIDSetter
	changed := true
	// persisted is set by the actions that wrote one record through the credential manager
	// instead of SaveConfiguration; the in-memory identity maps are reloaded after them too.
	persisted := false
	// These run a handler that changes one user or one group, and store that record alone. A full
	// save would also write back every other one as it was loaded, and remove those that another
	// server has added since.
	changeUser := func(handler func() *IamError) *IamError {
		userName := values.Get("UserName")
		cm := iama.targetedCredentialManager(userName)
		if cm == nil {
			return handler()
		}
		changed, persisted = false, true
		return changeIdentity(r.Context(), cm, s3cfg, userName, handler)
	}
	changeStoredGroup := func(handler func() *IamError) *IamError {
		cm := iama.targetedCredentialManager("")
		if cm == nil {
			return handler()
		}
		changed, persisted = false, true
		return changeGroup(r.Context(), cm, s3cfg, values.Get("GroupName"), handler)
	}
	// persistRecomputedActions stores the actions that a handler has given to users of s3cfg for
	// a policy that is not theirs alone.
	loadedActions := make(map[string][]string, len(s3cfg.Identities))
	for _, ident := range s3cfg.Identities {
		loadedActions[ident.Name] = ident.Actions
	}
	persistRecomputedActions := func() *IamError {
		cm := iama.targetedCredentialManager("")
		if cm == nil {
			return nil
		}
		var recomputed []string
		for _, ident := range s3cfg.Identities {
			if !slices.Equal(ident.Actions, loadedActions[ident.Name]) {
				recomputed = append(recomputed, ident.Name)
			}
		}
		if len(recomputed) > 0 {
			policies := Policies{}
			if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
				return &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
			}
			if err := iama.persistActions(r.Context(), s3cfg, recomputed, &policies); err != nil {
				return &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err}
			}
		}
		// The S3 servers read the inline policies of a group when they get the group.
		if groupName := values.Get("GroupName"); groupName != "" {
			if err := cm.ChangeGroup(r.Context(), groupName, func(*iam_pb.Group) error { return nil }); err != nil {
				return &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err}
			}
		}
		changed, persisted = false, true
		return nil
	}
	switch r.Form.Get("Action") {
	case "ListUsers":
		response = iama.ListUsers(s3cfg, values)
		changed = false
	case "ListAccessKeys":
		iama.handleImplicitUsername(r, values)
		var err *IamError
		if response, err = iama.ListAccessKeys(s3cfg, values); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "GetAccessKeyLastUsed":
		var err *IamError
		response, err = iama.GetAccessKeyLastUsed(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "CreateUser":
		isNewUser := findIdentityByName(s3cfg, values.Get("UserName")) == nil
		response = iama.CreateUser(s3cfg, values)
		// Use targeted create to avoid rewriting all existing user files via SaveConfiguration.
		// credentialManager.CreateUser writes only the new user's file.
		if iama.iam != nil {
			if cm := iama.iam.GetCredentialManager(); cm != nil {
				userName := values.Get("UserName")
				if cm.IsStaticIdentity(userName) {
					writeIamErrorResponse(w, r, reqID, &IamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("user %s already exists", userName)})
					return
				}
				if err := iama.storeNewUser(r.Context(), cm, &iam_pb.Identity{Name: userName}, isNewUser); err != nil {
					writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
					return
				}
				changed = false
			}
		}
	case "GetUser":
		iama.handleImplicitUsername(r, values)
		userName := values.Get("UserName")
		var err *IamError
		response, err = iama.GetUser(s3cfg, userName)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "UpdateUser":
		userName, newUserName := values.Get("UserName"), values.Get("NewUserName")
		// Taken before the rename: the records the handler changes besides the identity.
		groups := groupsWithMember(s3cfg, userName)
		accounts := serviceAccountsOf(s3cfg, userName)
		var err *IamError
		response, err = iama.UpdateUser(s3cfg, values, func() *IamError {
			// Write the renamed identity, its groups and service accounts through the credential
			// manager instead of rewriting every identity via SaveConfiguration.
			if cm := iama.targetedCredentialManager(userName); cm != nil {
				renamed, err := persistRenamedIdentity(r.Context(), cm, s3cfg, userName, newUserName, groups, accounts)
				if err != nil {
					return &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err}
				}
				if renamed {
					return nil
				}
			}
			if err := iama.s3ApiConfig.PutS3ApiConfiguration(s3cfg); err != nil {
				return &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
			}
			return nil
		})
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed, persisted = false, true
	case "DeleteUser":
		userName := values.Get("UserName")
		var err *IamError
		response, err = iama.DeleteUser(s3cfg, userName)
		cm := iama.targetedCredentialManager(userName)
		if err != nil && (cm == nil || err.Code != iam.ErrCodeNoSuchEntityException) {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		// Targeted delete: one record removed and one removal propagated, plus what belongs to
		// the user, instead of rewriting every remaining identity. A user without a record may
		// be one whose earlier delete failed after that; this finishes it.
		if cm != nil {
			wasGone := err != nil
			err := cm.DeleteUser(r.Context(), userName)
			if err == nil || wasGone && errors.Is(err, credential.ErrUserNotFound) {
				if dropped, dropErr := iama.dropLegacyUserPolicies(r.Context(), userName); dropped || dropErr != nil {
					err = dropErr
				}
			}
			if err != nil {
				writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
				return
			}
			changed, persisted = false, true
		}
	case "CreateAccessKey":
		iama.handleImplicitUsername(r, values)
		userName := values.Get("UserName")
		isNewUser := findIdentityByName(s3cfg, userName) == nil
		resp, err := iama.CreateAccessKey(s3cfg, values)
		if err != nil {
			glog.Errorf("CreateAccessKey: %+v", err.Error)
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		response = resp
		// Targeted write: credentialManager.CreateAccessKey adds the key to the one identity and
		// propagates that identity alone. The handler creates the identity for a user it does
		// not know. A user that is only in the legacy file still needs the full save.
		if cm := iama.targetedCredentialManager(userName); cm != nil {
			if _, known := cm.GetUser(r.Context(), userName); isNewUser && errors.Is(known, credential.ErrUserNotFound) {
				if err := iama.storeNewUser(r.Context(), cm, findIdentityByName(s3cfg, userName), true); err != nil {
					writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
					return
				}
				changed, persisted = false, true
			} else if known == nil {
				cred := &iam_pb.Credential{
					AccessKey: *resp.CreateAccessKeyResult.AccessKey.AccessKeyId,
					SecretKey: *resp.CreateAccessKeyResult.AccessKey.SecretAccessKey,
					Status:    accessKeyStatusActive,
				}
				if err := cm.CreateAccessKey(r.Context(), userName, cred); err != nil {
					writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
					return
				}
				changed, persisted = false, true
			}
		}
	case "DeleteAccessKey":
		iama.handleImplicitUsername(r, values)
		userName, accessKeyId := values.Get("UserName"), values.Get("AccessKeyId")
		var iamErr *IamError
		if response, iamErr = iama.DeleteAccessKey(s3cfg, values); iamErr != nil {
			iama.reloadIfMissing(iamErr)
			writeIamErrorResponse(w, r, reqID, iamErr)
			return
		}
		// Targeted write: credentialManager.DeleteAccessKey removes the key from the one identity
		// and propagates that identity alone. A not-found from the store means that another
		// delete was first.
		if cm := iama.targetedCredentialManager(userName); cm != nil {
			err := cm.DeleteAccessKey(r.Context(), userName, accessKeyId)
			if err != nil && !errors.Is(err, credential.ErrAccessKeyNotFound) && !errors.Is(err, credential.ErrUserNotFound) {
				writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
				return
			}
			changed, persisted = false, true
		}
	case "UpdateAccessKey":
		iama.handleImplicitUsername(r, values)
		if err := changeUser(func() (err *IamError) {
			response, err = iama.UpdateAccessKey(s3cfg, values)
			return err
		}); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "CreatePolicy":
		var err *IamError
		response, err = iama.CreatePolicy(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		// CreatePolicy persists the policy document via iama.s3ApiConfig.PutPolicies().
		// The `changed` flag is false because this does not modify the main s3cfg.Identities configuration.
		changed = false
	case "PutUserPolicy":
		userName := values.Get("UserName")
		var err *IamError
		response, err = iama.PutUserPolicy(s3cfg, values)
		if err != nil {
			glog.Errorf("PutUserPolicy:  %+v", err.Error)
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		// The policy document is already stored through PutPolicies; what remains is the
		// identity's recomputed Actions, written and propagated for that identity alone.
		if cm := iama.targetedCredentialManager(userName); cm != nil {
			if err := iama.persistIdentity(r.Context(), cm, s3cfg, userName, nil); err != nil {
				writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
				return
			}
			changed, persisted = false, true
		}
	case "GetUserPolicy":
		var err *IamError
		response, err = iama.GetUserPolicy(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "DeleteUserPolicy":
		userName := values.Get("UserName")
		var err *IamError
		response, err = iama.DeleteUserPolicy(s3cfg, values)
		if err != nil {
			// An earlier delete that failed in its last write may not have reached every server.
			if cm := iama.targetedCredentialManager(userName); cm != nil && err.Code == iam.ErrCodeNoSuchEntityException {
				if republishErr := iama.republishIdentity(r.Context(), cm, userName); republishErr != nil && !errors.Is(republishErr, credential.ErrUserNotFound) {
					err = &IamError{Code: s3api.CredentialErrToIamErrCode(republishErr), Error: republishErr}
				}
			}
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		if cm := iama.targetedCredentialManager(userName); cm != nil {
			if err := iama.persistIdentity(r.Context(), cm, s3cfg, userName, nil); err != nil {
				writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
				return
			}
			changed, persisted = false, true
		}
	case "ListUserPolicies":
		iama.handleImplicitUsername(r, values)
		var err *IamError
		response, err = iama.ListUserPolicies(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "GetPolicy":
		var err *IamError
		response, err = iama.GetPolicy(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "DeletePolicy":
		var err *IamError
		response, err = iama.DeletePolicy(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "ListPolicies":
		var err *IamError
		response, err = iama.ListPolicies(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "CreatePolicyVersion":
		var err *IamError
		response, err = iama.CreatePolicyVersion(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		if err := persistRecomputedActions(); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "ListPolicyVersions":
		var err *IamError
		response, err = iama.ListPolicyVersions(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "GetPolicyVersion":
		var err *IamError
		response, err = iama.GetPolicyVersion(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "DeletePolicyVersion":
		var err *IamError
		response, err = iama.DeletePolicyVersion(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "AttachUserPolicy":
		if err := changeUser(func() (err *IamError) {
			response, err = iama.AttachUserPolicy(s3cfg, values)
			return err
		}); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "DetachUserPolicy":
		if err := changeUser(func() (err *IamError) {
			response, err = iama.DetachUserPolicy(s3cfg, values)
			return err
		}); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "ListAttachedUserPolicies":
		var err *IamError
		response, err = iama.ListAttachedUserPolicies(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	// Group actions
	case "CreateGroup":
		var err *IamError
		response, err = iama.CreateGroup(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		if iama.iam != nil {
			if cm := iama.iam.GetCredentialManager(); cm != nil {
				if err := createEmptyGroup(r.Context(), cm, values.Get("GroupName")); err != nil {
					writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
					return
				}
				changed, persisted = false, true
			}
		}
	case "DeleteGroup":
		var err *IamError
		response, err = iama.DeleteGroup(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		if cm := iama.targetedCredentialManager(""); cm != nil {
			if err := cm.DeleteGroup(r.Context(), values.Get("GroupName")); err != nil {
				writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
				return
			}
			changed, persisted = false, true
		}
	case "UpdateGroup":
		update := func() (err *IamError) {
			response, err = iama.UpdateGroup(s3cfg, values)
			return err
		}
		groupName, newGroupName := values.Get("GroupName"), values.Get("NewGroupName")
		if newGroupName == "" || newGroupName == groupName {
			if err := changeStoredGroup(update); err != nil {
				writeIamErrorResponse(w, r, reqID, err)
				return
			}
			break
		}
		if err := update(); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		// A rename moves the group's inline policies too, which a full save does not.
		if cm := iama.targetedCredentialManager(""); cm == nil {
			if err := migrateGroupInlinePolicies(iama, groupName, newGroupName); err != nil {
				glog.Warningf("Failed to migrate inline policies for group rename %s -> %s: %v", groupName, newGroupName, err)
			}
		} else {
			if err := persistRenamedGroup(r.Context(), cm, s3cfg, groupName, newGroupName); err != nil {
				writeIamErrorResponse(w, r, reqID, &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err})
				return
			}
			changed, persisted = false, true
		}
	case "GetGroup":
		var err *IamError
		response, err = iama.GetGroup(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "ListGroups":
		response = iama.ListGroups(s3cfg, values)
		changed = false
	case "AddUserToGroup":
		if err := changeStoredGroup(func() (err *IamError) {
			response, err = iama.AddUserToGroup(s3cfg, values)
			return err
		}); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "RemoveUserFromGroup":
		if err := changeStoredGroup(func() (err *IamError) {
			response, err = iama.RemoveUserFromGroup(s3cfg, values)
			return err
		}); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "AttachGroupPolicy":
		if err := changeStoredGroup(func() (err *IamError) {
			response, err = iama.AttachGroupPolicy(s3cfg, values)
			return err
		}); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "DetachGroupPolicy":
		if err := changeStoredGroup(func() (err *IamError) {
			response, err = iama.DetachGroupPolicy(s3cfg, values)
			return err
		}); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "ListAttachedGroupPolicies":
		var err *IamError
		response, err = iama.ListAttachedGroupPolicies(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "PutGroupPolicy":
		var err *IamError
		response, err = iama.PutGroupPolicy(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		if err := persistRecomputedActions(); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "GetGroupPolicy":
		var err *IamError
		response, err = iama.GetGroupPolicy(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "DeleteGroupPolicy":
		var err *IamError
		response, err = iama.DeleteGroupPolicy(s3cfg, values)
		if err != nil {
			iama.reloadIfMissing(err)
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		if err := persistRecomputedActions(); err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
	case "ListGroupPolicies":
		var err *IamError
		response, err = iama.ListGroupPolicies(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	case "ListGroupsForUser":
		var err *IamError
		response, err = iama.ListGroupsForUser(s3cfg, values)
		if err != nil {
			writeIamErrorResponse(w, r, reqID, err)
			return
		}
		changed = false
	default:
		errorResponse := newErrorResponse("InvalidAction", fmt.Sprintf("The action %s is not valid for this endpoint", values.Get("Action")), reqID)
		s3err.WriteXMLResponse(w, r, http.StatusNotFound, errorResponse)
		return
	}
	if changed {
		err := iama.s3ApiConfig.PutS3ApiConfiguration(s3cfg)
		if err != nil {
			var iamError = IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
			writeIamErrorResponse(w, r, reqID, &iamError)
			return
		}
	}
	if changed || persisted {
		// Reload in-memory identity maps so subsequent LookupByAccessKey calls
		// can see newly created or deleted keys immediately
		if iama.iam != nil {
			if err := iama.iam.LoadS3ApiConfigurationFromCredentialManager(); err != nil {
				glog.Warningf("Failed to reload IAM configuration after mutation: %v", err)
				// Don't fail the request since the persistent save succeeded
			}
		}
	}
	response.SetRequestId(reqID)
	s3err.WriteXMLResponse(w, r, http.StatusOK, response)
}
