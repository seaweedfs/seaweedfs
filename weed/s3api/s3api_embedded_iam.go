package s3api

// This file provides IAM API functionality embedded in the S3 server.
// Common IAM types and helpers are imported from the shared weed/iam package.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	iamlib "github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"
	"google.golang.org/protobuf/proto"
)

// EmbeddedIamApi provides IAM API functionality embedded in the S3 server.
// This allows running a single server that handles both S3 and IAM requests.
type EmbeddedIamApi struct {
	credentialManager *credential.CredentialManager
	iam               *IdentityAccessManagement
	policyLock        sync.RWMutex
	// Test hook
	getS3ApiConfigurationFunc func(*iam_pb.S3ApiConfiguration) error
	putS3ApiConfigurationFunc func(*iam_pb.S3ApiConfiguration) error
	reloadConfigurationFunc   func() error
	readOnly                  bool
}

// NewEmbeddedIamApi creates a new embedded IAM API handler.
func NewEmbeddedIamApi(credentialManager *credential.CredentialManager, iam *IdentityAccessManagement, readOnly bool) *EmbeddedIamApi {
	return &EmbeddedIamApi{
		credentialManager: credentialManager,
		iam:               iam,
		readOnly:          readOnly,
	}
}

func (e *EmbeddedIamApi) refreshIAMConfiguration() error {
	if e.reloadConfigurationFunc != nil {
		return e.reloadConfigurationFunc()
	}
	if e.iam == nil {
		return nil
	}
	if err := e.iam.LoadS3ApiConfigurationFromCredentialManager(); err != nil {
		return fmt.Errorf("failed to refresh IAM configuration: %w", err)
	}
	return nil
}

// canPersistIdentity reports whether a change to the named identity can be written through the
// credential manager's single-identity methods instead of SaveConfiguration. It is false when
// there is no credential manager, when the caller asked for no persistent write (skipPersist),
// and for static identities, which live outside the store: those keep the full-save path.
func (e *EmbeddedIamApi) canPersistIdentity(skipPersist bool, userName string) bool {
	return e.credentialManager != nil && !skipPersist && !e.credentialManager.IsStaticIdentity(userName)
}

// StaticUserError returns an error if an IAM action changes a user of the server's configuration
// file, or one of the environment. The server reads such a user from there alone, so a change of
// the store would be answered with success and have no effect: a key that was deleted or
// deactivated went on working, and a new one never did. What the user gets from a group applies.
func StaticUserError(cm *credential.CredentialManager, action string, values url.Values) error {
	userName := ""
	switch action {
	case "CreateAccessKey", "DeleteAccessKey", "UpdateAccessKey", "PutUserPolicy", "AttachUserPolicy",
		"TagUser", "UntagUser", "SetUserStatus", "DeleteUser":
		userName = values.Get("UserName")
	case "CreateServiceAccount":
		userName = values.Get("ParentUser")
	}
	if userName == "" || cm == nil || !cm.IsStaticIdentity(userName) {
		return nil
	}
	return fmt.Errorf("user %s is in the configuration of the server, and is changed there", userName)
}

// errRevokedCaller is for a request whose access key stopped working after it was authenticated.
var errRevokedCaller = errors.New("the access key that signed the request does not work any more")

// errRevokedAction is for a request whose caller has lost the permission for it meanwhile.
var errRevokedAction = errors.New("the caller of the request is not allowed to do this any more")

type iamActionAgainKey struct{}

// RevokedCallerError returns an error if the access key that signed an IAM request does not work
// by s3cfg, or the caller may not do this any more. Requests are carried out one after another: an
// earlier one may have disabled or deleted the caller, and this one must not undo that.
func RevokedCallerError(ctx context.Context, cm *credential.CredentialManager, s3cfg *iam_pb.S3ApiConfiguration) error {
	caller, accessKey := callerAndKey(ctx)
	static := caller != nil && (caller.IsStatic || cm != nil && cm.IsStaticIdentity(caller.Name))
	if accessKey != "" && caller != nil && !static && !slices.ContainsFunc(s3cfg.Identities, func(ident *iam_pb.Identity) bool {
		return keyWorks(ident, s3cfg.ServiceAccounts, accessKey)
	}) {
		return errRevokedCaller
	}
	if again, ok := ctx.Value(iamActionAgainKey{}).(func() s3err.ErrorCode); ok && again() != s3err.ErrNone {
		return errRevokedAction
	}
	return nil
}

// RevokedByChangeError is RevokedCallerError for a change of the caller's own user: the access key
// worked for the user as loaded with s3cfg, and may not for the user as stored by now.
func RevokedByChangeError(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, loaded, stored *iam_pb.Identity) error {
	_, accessKey := callerAndKey(ctx)
	if accessKey == "" || !keyWorks(loaded, s3cfg.ServiceAccounts, accessKey) || keyWorks(stored, s3cfg.ServiceAccounts, accessKey) {
		return nil
	}
	return errRevokedCaller
}

// callerAndKey returns the identity that signed a request and the stored access key it did so
// with. For a session of a user, these are the user and the key it was requested with.
func callerAndKey(ctx context.Context) (*Identity, string) {
	caller, _ := s3_constants.IdentityFromContext(ctx).(*Identity)
	if caller != nil && caller.sessionUser != nil {
		return caller.sessionUser, caller.sessionKey
	}
	return caller, s3_constants.StoredAccessKeyIdFromContext(ctx)
}

// keyWorks reports whether an access key, of the user or of one of its service accounts, can
// sign requests.
func keyWorks(ident *iam_pb.Identity, accounts []*iam_pb.ServiceAccount, accessKey string) bool {
	works := func(cred *iam_pb.Credential) bool {
		return cred.GetAccessKey() == accessKey && cred.Status != iamAccessKeyStatusInactive
	}
	return !ident.Disabled && (slices.ContainsFunc(ident.Credentials, works) ||
		slices.ContainsFunc(accounts, func(sa *iam_pb.ServiceAccount) bool {
			return sa.ParentUser == ident.Name && !sa.Disabled && works(sa.Credential)
		}))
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
func (e *EmbeddedIamApi) changeIdentity(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, userName string, handler func() *iamError) *iamError {
	i := slices.IndexFunc(s3cfg.Identities, func(ident *iam_pb.Identity) bool { return ident.Name == userName })
	if i < 0 {
		return handler() // it says which entity is missing
	}
	loaded := s3cfg.Identities[i]
	var refused *iamError
	err := e.credentialManager.ChangeUser(ctx, userName, func(stored *iam_pb.Identity) error {
		if err := RevokedByChangeError(ctx, s3cfg, loaded, stored); err != nil {
			return err
		}
		s3cfg.Identities[i] = stored
		if refused = handler(); refused != nil {
			return refused.Error
		}
		return nil
	})
	return changeError(refused, err)
}

// changeGroup is changeIdentity for a handler that changes one group of s3cfg.
func (e *EmbeddedIamApi) changeGroup(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, groupName string, handler func() *iamError) *iamError {
	i := slices.IndexFunc(s3cfg.Groups, func(g *iam_pb.Group) bool { return g.Name == groupName })
	if i < 0 {
		return handler()
	}
	var refused *iamError
	err := e.credentialManager.ChangeGroup(ctx, groupName, func(stored *iam_pb.Group) error {
		s3cfg.Groups[i] = stored
		if refused = handler(); refused != nil {
			return refused.Error
		}
		return nil
	})
	return changeError(refused, err)
}

// changeError returns what a handler refused, or else the error of the store.
func changeError(refused *iamError, err error) *iamError {
	if refused == nil && err != nil {
		return &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
	}
	return refused
}

// persistIdentity writes the actions that a handler gave a user of s3cfg for its inline policies
// through the credential manager, which propagates the user. What else the user has stays as it
// is stored by now.
func (e *EmbeddedIamApi) persistIdentity(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, userName string) error {
	ident := findIdentityByName(s3cfg, userName)
	if ident == nil {
		return credential.ErrUserNotFound
	}
	return e.credentialManager.ChangeUser(ctx, userName, func(stored *iam_pb.Identity) error {
		stored.Actions = ident.Actions
		return nil
	})
}

// persistInlineActions writes the actions that the inline policies of a user give by now, or
// otherwise if it has none. Another server may store or delete one until the user is written.
func (e *EmbeddedIamApi) persistInlineActions(ctx context.Context, userName string, otherwise []string) error {
	return e.credentialManager.ChangeUser(ctx, userName, func(stored *iam_pb.Identity) error {
		actions, err := e.recomputeActions(ctx, userName, "")
		if err != nil {
			return err
		}
		if actions == nil {
			actions = otherwise
		}
		stored.Actions = actions
		return nil
	})
}

// republishIdentity propagates a user as it is stored by now, which brings the other S3 servers
// up to date, and reloads this one.
func (e *EmbeddedIamApi) republishIdentity(ctx context.Context, userName string) error {
	if err := e.credentialManager.ChangeUser(ctx, userName, func(*iam_pb.Identity) error { return nil }); err != nil {
		return err
	}
	if err := e.ReloadConfiguration(); err != nil {
		glog.Errorf("Failed to reload IAM configuration: %v", err)
	}
	return nil
}

// reloadIfMissing reloads this server when there was nothing to delete: an earlier delete
// may have been stored without the reload after it.
func (e *EmbeddedIamApi) reloadIfMissing(iamErr *iamError) {
	if iamErr.Code != iam.ErrCodeNoSuchEntityException {
		return
	}
	if err := e.ReloadConfiguration(); err != nil {
		glog.Errorf("Failed to reload IAM configuration: %v", err)
	}
}

// persistRenamedIdentity writes a user renamed from oldName to newName by UpdateUser through the
// credential manager: the identity, the groups that listed the old name and the service accounts
// it parented. Where the store has RenameUser the handler already moved the record and its inline
// policies (moved), and the identity is written under the new name. Otherwise UpdateUser under the
// old name moves the record in stores that treat a changed Name as a rename (filer_etc, memory), the
// propagating store propagates the new identity and the old name's removal, and the inline policy
// copies the handler left under the old name are removed. A store that did neither still holds
// the user under the old name; the caller is told so (false) and keeps the full save, which is
// what renames such a store today.
func (e *EmbeddedIamApi) persistRenamedIdentity(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, oldName, newName string, moved bool, groups []*iam_pb.Group, accounts []*iam_pb.ServiceAccount) (bool, error) {
	if findIdentityByName(s3cfg, newName) == nil {
		return false, credential.ErrUserNotFound
	}
	storedAs := oldName
	if moved {
		storedAs = newName
	}
	stored, err := e.credentialManager.GetUser(ctx, storedAs)
	if err != nil {
		return false, err
	}
	// What another server has changed since s3cfg was loaded moves along.
	renamed := proto.Clone(stored).(*iam_pb.Identity)
	renamed.Name = newName
	if err := e.credentialManager.UpdateUser(ctx, storedAs, renamed); err != nil {
		return false, err
	}
	if storedAs == oldName {
		if _, err := e.credentialManager.GetUser(ctx, newName); err != nil {
			return false, nil
		}
		policyNames, err := e.credentialManager.ListUserInlinePolicies(ctx, oldName)
		if err != nil {
			return false, fmt.Errorf("list inline policies for %s: %w", oldName, err)
		}
		for _, policyName := range policyNames {
			if err := e.credentialManager.DeleteUserInlinePolicy(ctx, oldName, policyName); err != nil {
				return false, fmt.Errorf("remove inline policy %s from %s: %w", policyName, oldName, err)
			}
		}
	}
	for _, g := range groups {
		if err := e.credentialManager.ChangeGroup(ctx, g.Name, func(stored *iam_pb.Group) error {
			if i := slices.Index(stored.Members, oldName); i >= 0 {
				stored.Members[i] = newName
			}
			return nil
		}); err != nil {
			return false, fmt.Errorf("update group %s: %w", g.Name, err)
		}
	}
	for _, sa := range accounts {
		if err := e.credentialManager.UpdateServiceAccount(ctx, sa.Id, sa); err != nil {
			return false, fmt.Errorf("update service account %s: %w", sa.Id, err)
		}
	}
	return true, nil
}

// undoInlinePolicyCopy removes the inline policies that UpdateUser copied to the new name of a user
// that was refused because somebody else has that name by now, and would get them.
func (e *EmbeddedIamApi) undoInlinePolicyCopy(ctx context.Context, newName string, copied map[string]policy_engine.PolicyDocument) {
	for policyName, doc := range copied {
		stored, err := e.credentialManager.GetUserInlinePolicy(ctx, newName, policyName)
		if err == nil && stored != nil && reflect.DeepEqual(*stored, doc) {
			err = e.credentialManager.DeleteUserInlinePolicy(ctx, newName, policyName)
		}
		if err != nil {
			glog.Errorf("remove inline policy %s, copied to %s by a failed rename: %v", policyName, newName, err)
		}
	}
}

// persistRenamedGroup moves a group to its new name through the credential manager. The old
// group stays complete until the new one is, so a failure does not change what members may do.
func (e *EmbeddedIamApi) persistRenamedGroup(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, oldName, newName string) error {
	policyNames, err := e.credentialManager.ListGroupInlinePolicies(ctx, oldName)
	if err != nil {
		return fmt.Errorf("list inline policies for group %s: %w", oldName, err)
	}
	var group *iam_pb.Group
	for _, g := range s3cfg.Groups {
		if g.Name == newName {
			group = g
		}
	}
	if err := e.createEmptyGroup(ctx, newName); err != nil {
		return err
	}
	for _, policyName := range policyNames {
		var doc *policy_engine.PolicyDocument
		if doc, err = e.credentialManager.GetGroupInlinePolicy(ctx, oldName, policyName); err == nil && doc != nil {
			err = e.credentialManager.PutGroupInlinePolicy(ctx, newName, policyName, *doc)
		}
		if err != nil {
			err = fmt.Errorf("copy inline policy %s to group %s: %w", policyName, newName, err)
			break
		}
	}
	if err == nil {
		// The group gets its members last, when all of its policies are in place.
		err = e.credentialManager.UpdateGroup(ctx, group)
	}
	if err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if cleanupErr := e.removeGroup(cleanupCtx, newName, policyNames); cleanupErr != nil {
			glog.Warningf("remove group %s after a failed rename: %v", newName, cleanupErr)
		}
		return err
	}
	if err := e.removeGroup(ctx, oldName, policyNames); err != nil {
		glog.Warningf("group %s is renamed to %s but is still stored under its old name; delete group %s to finish: %v", oldName, newName, oldName, err)
		return err
	}
	return nil
}

// createEmptyGroup creates a group that has nothing yet, not even the inline policies that an
// earlier group left under the name.
func (e *EmbeddedIamApi) createEmptyGroup(ctx context.Context, groupName string) error {
	if err := e.credentialManager.CreateGroup(ctx, &iam_pb.Group{Name: groupName}); err != nil {
		return fmt.Errorf("create group %s: %w", groupName, err)
	}
	policyNames, err := e.credentialManager.ListGroupInlinePolicies(ctx, groupName)
	if err == nil {
		err = e.deleteGroupInlinePolicies(ctx, groupName, policyNames)
	}
	if err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if cleanupErr := e.credentialManager.DeleteGroup(cleanupCtx, groupName); cleanupErr != nil {
			glog.Warningf("remove group %s after a failed creation: %v", groupName, cleanupErr)
		}
		return fmt.Errorf("clear the inline policies of an earlier group %s: %w", groupName, err)
	}
	return nil
}

// removeGroup deletes a group's record and then its inline policies, so that a group is never
// left with only some of them. A policy that stays behind goes when the name is used again.
func (e *EmbeddedIamApi) removeGroup(ctx context.Context, groupName string, policyNames []string) error {
	if err := e.credentialManager.DeleteGroup(ctx, groupName); err != nil {
		return fmt.Errorf("delete group %s: %w", groupName, err)
	}
	if err := e.deleteGroupInlinePolicies(ctx, groupName, policyNames); err != nil {
		glog.Warningf("after deleting group %s: %v", groupName, err)
	}
	return nil
}

func (e *EmbeddedIamApi) deleteGroupInlinePolicies(ctx context.Context, groupName string, policyNames []string) error {
	for _, policyName := range policyNames {
		if err := e.credentialManager.DeleteGroupInlinePolicy(ctx, groupName, policyName); err != nil {
			return fmt.Errorf("remove inline policy %s from group %s: %w", policyName, groupName, err)
		}
	}
	return nil
}

func findServiceAccount(s3cfg *iam_pb.S3ApiConfiguration, id string) *iam_pb.ServiceAccount {
	for _, sa := range s3cfg.ServiceAccounts {
		if sa.Id == id {
			return sa
		}
	}
	return nil
}

// storeNewServiceAccount writes a service account whose ID its user has already.
func (e *EmbeddedIamApi) storeNewServiceAccount(ctx context.Context, sa *iam_pb.ServiceAccount) error {
	err := e.credentialManager.CreateServiceAccount(ctx, sa)
	if err != nil {
		// The ID of an account that is not there would keep the user from being deleted.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if cleanupErr := e.removeServiceAccountId(cleanupCtx, sa); cleanupErr != nil {
			glog.Warningf("remove service account %s of user %s after a failed creation: %v", sa.Id, sa.ParentUser, cleanupErr)
		}
	}
	return err
}

// deleteStoredServiceAccount removes a service account from its user and then the account, so
// that a delete that fails half way finds the account when it is repeated.
func (e *EmbeddedIamApi) deleteStoredServiceAccount(ctx context.Context, sa *iam_pb.ServiceAccount) error {
	if err := e.removeServiceAccountId(ctx, sa); err != nil {
		return err
	}
	// Not found: another server was first.
	if err := e.credentialManager.DeleteServiceAccount(ctx, sa.Id); err != nil && !errors.Is(err, credential.ErrServiceAccountNotFound) {
		return err
	}
	return nil
}

func (e *EmbeddedIamApi) removeServiceAccountId(ctx context.Context, sa *iam_pb.ServiceAccount) error {
	if e.credentialManager.IsStaticIdentity(sa.ParentUser) {
		return nil
	}
	err := e.credentialManager.ChangeUser(ctx, sa.ParentUser, func(stored *iam_pb.Identity) error {
		stored.ServiceAccountIds = slices.DeleteFunc(stored.ServiceAccountIds, func(id string) bool { return id == sa.Id })
		return nil
	})
	if errors.Is(err, credential.ErrUserNotFound) {
		return nil
	}
	return err
}

// reloadsAfterTargetedWrite names the actions that persist through the credential manager
// rather than SaveConfiguration; the in-memory identity maps are refreshed after them the way
// they are after a full save.
func reloadsAfterTargetedWrite(action string) bool {
	switch action {
	case "AttachUserPolicy", "DetachUserPolicy", "CreatePolicy", "CreatePolicyVersion", "DeletePolicy",
		"CreateUser", "UpdateUser", "DeleteUser", "CreateAccessKey", "DeleteAccessKey", "UpdateAccessKey",
		"SetUserStatus", "PutUserPolicy", "DeleteUserPolicy", "TagUser", "UntagUser",
		"CreateServiceAccount", "DeleteServiceAccount", "UpdateServiceAccount",
		"CreateGroup", "UpdateGroup", "DeleteGroup", "PutGroupPolicy", "DeleteGroupPolicy",
		"AddUserToGroup", "RemoveUserFromGroup", "AttachGroupPolicy", "DetachGroupPolicy":
		return true
	}
	return false
}

// Constants for service account identifiers
const (
	ServiceAccountIDLength  = 12 // Length of the service account ID
	AccessKeyLength         = 20 // AWS standard access key length
	SecretKeyLength         = 40 // AWS standard secret key length (base64 encoded)
	ServiceAccountIDPrefix  = "sa"
	ServiceAccountKeyPrefix = "ABIA" // Service account access keys start with ABIA
	UserAccessKeyPrefix     = "AKIA" // User access keys start with AKIA

	// Operational limits (AWS IAM compatible)
	MaxServiceAccountsPerUser = 100  // Maximum service accounts per user
	MaxDescriptionLength      = 1000 // Maximum description length in characters
	MaxManagedPoliciesPerUser = 10   // Maximum managed policies attached to a user
	MaxUserTags               = 50   // Maximum tags per user
	MaxTagsPerRole            = 50   // Maximum tags per role
	MaxTagsPerPolicy          = 50   // Maximum tags per managed policy
	MaxUserTagKeyLength       = 128  // Maximum tag key length
	MaxUserTagValueLength     = 256  // Maximum tag value length
)

// Type aliases for IAM response types from shared package
type (
	iamListUsersResponse                = iamlib.ListUsersResponse
	iamListAccessKeysResponse           = iamlib.ListAccessKeysResponse
	iamGetAccessKeyLastUsedResponse     = iamlib.GetAccessKeyLastUsedResponse
	iamDeleteAccessKeyResponse          = iamlib.DeleteAccessKeyResponse
	iamCreatePolicyResponse             = iamlib.CreatePolicyResponse
	iamDeletePolicyResponse             = iamlib.DeletePolicyResponse
	iamListPoliciesResponse             = iamlib.ListPoliciesResponse
	iamListEntitiesForPolicyResponse    = iamlib.ListEntitiesForPolicyResponse
	iamGetPolicyResponse                = iamlib.GetPolicyResponse
	iamListPolicyVersionsResponse       = iamlib.ListPolicyVersionsResponse
	iamGetPolicyVersionResponse         = iamlib.GetPolicyVersionResponse
	iamCreatePolicyVersionResponse      = iamlib.CreatePolicyVersionResponse
	iamDeletePolicyVersionResponse      = iamlib.DeletePolicyVersionResponse
	iamCreateUserResponse               = iamlib.CreateUserResponse
	iamDeleteUserResponse               = iamlib.DeleteUserResponse
	iamGetUserResponse                  = iamlib.GetUserResponse
	iamUpdateUserResponse               = iamlib.UpdateUserResponse
	iamCreateAccessKeyResponse          = iamlib.CreateAccessKeyResponse
	iamPutUserPolicyResponse            = iamlib.PutUserPolicyResponse
	iamDeleteUserPolicyResponse         = iamlib.DeleteUserPolicyResponse
	iamGetUserPolicyResponse            = iamlib.GetUserPolicyResponse
	iamListUserPoliciesResponse         = iamlib.ListUserPoliciesResponse
	iamAttachUserPolicyResponse         = iamlib.AttachUserPolicyResponse
	iamDetachUserPolicyResponse         = iamlib.DetachUserPolicyResponse
	iamListAttachedUserPoliciesResponse = iamlib.ListAttachedUserPoliciesResponse
	iamSetUserStatusResponse            = iamlib.SetUserStatusResponse
	iamUpdateAccessKeyResponse          = iamlib.UpdateAccessKeyResponse
	iamErrorResponse                    = iamlib.ErrorResponse
	iamError                            = iamlib.Error
	// Service account response types
	iamServiceAccountInfo           = iamlib.ServiceAccountInfo
	iamCreateServiceAccountResponse = iamlib.CreateServiceAccountResponse
	iamDeleteServiceAccountResponse = iamlib.DeleteServiceAccountResponse
	iamListServiceAccountsResponse  = iamlib.ListServiceAccountsResponse
	iamGetServiceAccountResponse    = iamlib.GetServiceAccountResponse
	iamUpdateServiceAccountResponse = iamlib.UpdateServiceAccountResponse
	// Group response types
	iamCreateGroupResponse               = iamlib.CreateGroupResponse
	iamDeleteGroupResponse               = iamlib.DeleteGroupResponse
	iamUpdateGroupResponse               = iamlib.UpdateGroupResponse
	iamGetGroupResponse                  = iamlib.GetGroupResponse
	iamListGroupsResponse                = iamlib.ListGroupsResponse
	iamAddUserToGroupResponse            = iamlib.AddUserToGroupResponse
	iamRemoveUserFromGroupResponse       = iamlib.RemoveUserFromGroupResponse
	iamAttachGroupPolicyResponse         = iamlib.AttachGroupPolicyResponse
	iamDetachGroupPolicyResponse         = iamlib.DetachGroupPolicyResponse
	iamListAttachedGroupPoliciesResponse = iamlib.ListAttachedGroupPoliciesResponse
	iamPutGroupPolicyResponse            = iamlib.PutGroupPolicyResponse
	iamGetGroupPolicyResponse            = iamlib.GetGroupPolicyResponse
	iamDeleteGroupPolicyResponse         = iamlib.DeleteGroupPolicyResponse
	iamListGroupPoliciesResponse         = iamlib.ListGroupPoliciesResponse
	iamListGroupsForUserResponse         = iamlib.ListGroupsForUserResponse
	// User tag response types
	iamTagUserResponse      = iamlib.TagUserResponse
	iamUntagUserResponse    = iamlib.UntagUserResponse
	iamListUserTagsResponse = iamlib.ListUserTagsResponse
	iamTag                  = iamlib.IAMTag
)

// Helper function wrappers using shared package
func iamHash(s *string) string {
	return iamlib.Hash(s)
}

func iamStringWithCharset(length int, charset string) (string, error) {
	return iamlib.GenerateRandomString(length, charset)
}

func iamStringSlicesEqual(a, b []string) bool {
	return iamlib.StringSlicesEqual(a, b)
}

func iamMapToStatementAction(action string) string {
	return iamlib.MapToStatementAction(action)
}

func iamMapToIdentitiesAction(action string) string {
	return iamlib.MapToIdentitiesAction(action)
}

// iamValidateStatus validates that status is either Active or Inactive.
func iamValidateStatus(status string) error {
	switch status {
	case iamAccessKeyStatusActive, iamAccessKeyStatusInactive:
		return nil
	case "":
		return fmt.Errorf("Status parameter is required")
	default:
		return fmt.Errorf("Status must be '%s' or '%s'", iamAccessKeyStatusActive, iamAccessKeyStatusInactive)
	}
}

// Constants from shared package
const (
	iamCharsetUpper            = iamlib.CharsetUpper
	iamCharset                 = iamlib.Charset
	iamPolicyDocumentVersion   = iamlib.PolicyDocumentVersion
	iamUserDoesNotExist        = iamlib.UserDoesNotExist
	iamAccessKeyStatusActive   = iamlib.AccessKeyStatusActive
	iamAccessKeyStatusInactive = iamlib.AccessKeyStatusInactive
)

func newIamErrorResponse(errCode string, errMsg string, requestID string) iamErrorResponse {
	errorResp := iamErrorResponse{}
	errorResp.Error.Type = "Sender"
	errorResp.Error.Code = &errCode
	errorResp.Error.Message = &errMsg
	errorResp.SetRequestId(requestID)
	return errorResp
}

// iamAuthErrorCode maps an S3-side signature failure onto the IAM
// query-protocol code IAM clients expect for the same request.
func iamAuthErrorCode(errCode s3err.ErrorCode) string {
	switch errCode {
	case s3err.ErrInvalidAccessKeyID:
		return "InvalidClientTokenId"
	case s3err.ErrSignatureDoesNotMatch:
		return "SignatureDoesNotMatch"
	case s3err.ErrAccessDenied:
		return "AccessDenied"
	case s3err.ErrExpiredToken:
		return "ExpiredToken"
	case s3err.ErrRequestTimeTooSkewed:
		return "RequestTimeTooSkewed"
	case s3err.ErrInternalError:
		return iam.ErrCodeServiceFailureException
	case s3err.ErrEntityTooLarge:
		return "InvalidInput"
	default:
		return "IncompleteSignature"
	}
}

func writeIamErrorResponse(w http.ResponseWriter, r *http.Request, reqID string, iamErr *iamError) {
	if iamErr == nil {
		glog.Errorf("writeIamErrorResponse called with nil error")
		internalResp := newIamErrorResponse(iam.ErrCodeServiceFailureException, "Internal server error", reqID)
		internalResp.Error.Type = "Receiver"
		s3err.WriteXMLResponse(w, r, http.StatusInternalServerError, internalResp)
		return
	}

	errCode := iamErr.Code
	errMsg := iamErr.Error.Error()
	glog.Errorf("IAM Response %+v", errMsg)

	errorResp := newIamErrorResponse(errCode, errMsg, reqID)
	internalErrorResponse := newIamErrorResponse(iam.ErrCodeServiceFailureException, "Internal server error", reqID)
	internalErrorResponse.Error.Type = "Receiver"

	switch errCode {
	case iam.ErrCodeNoSuchEntityException:
		s3err.WriteXMLResponse(w, r, http.StatusNotFound, errorResp)
	case iam.ErrCodeEntityAlreadyExistsException:
		s3err.WriteXMLResponse(w, r, http.StatusConflict, errorResp)
	case iam.ErrCodeMalformedPolicyDocumentException, iam.ErrCodeInvalidInputException, "ValidationError", "IncompleteSignature", "ExpiredToken":
		s3err.WriteXMLResponse(w, r, http.StatusBadRequest, errorResp)
	case "AccessDenied", "InvalidClientTokenId", "SignatureDoesNotMatch", "RequestTimeTooSkewed":
		s3err.WriteXMLResponse(w, r, http.StatusForbidden, errorResp)
	case iam.ErrCodeLimitExceededException, iam.ErrCodeConcurrentModificationException:
		s3err.WriteXMLResponse(w, r, http.StatusConflict, errorResp)
	case iam.ErrCodeServiceFailureException:
		s3err.WriteXMLResponse(w, r, http.StatusInternalServerError, internalErrorResponse)
	case "NotImplemented":
		s3err.WriteXMLResponse(w, r, http.StatusNotImplemented, errorResp)
	case "InvalidAction":
		s3err.WriteXMLResponse(w, r, http.StatusNotFound, errorResp)
	case iam.ErrCodeDeleteConflictException:
		s3err.WriteXMLResponse(w, r, http.StatusConflict, errorResp)
	case iam.ErrCodeUnmodifiableEntityException:
		s3err.WriteXMLResponse(w, r, http.StatusBadRequest, errorResp)
	default:
		s3err.WriteXMLResponse(w, r, http.StatusInternalServerError, internalErrorResponse)
	}
}

// GetS3ApiConfiguration loads the S3 API configuration from the credential manager.
// The credential manager automatically includes static identities in the result.
func (e *EmbeddedIamApi) GetS3ApiConfiguration(s3cfg *iam_pb.S3ApiConfiguration) error {
	if e.getS3ApiConfigurationFunc != nil {
		return e.getS3ApiConfigurationFunc(s3cfg)
	}
	config, err := e.credentialManager.LoadConfiguration(context.Background())
	if err != nil {
		return fmt.Errorf("failed to load configuration: %w", err)
	}
	proto.Merge(s3cfg, config)
	return nil
}

// PutS3ApiConfiguration saves the S3 API configuration to the credential manager.
// The credential manager automatically filters out static identities before saving.
func (e *EmbeddedIamApi) PutS3ApiConfiguration(s3cfg *iam_pb.S3ApiConfiguration) error {
	if e.putS3ApiConfigurationFunc != nil {
		return e.putS3ApiConfigurationFunc(s3cfg)
	}
	return e.credentialManager.SaveConfiguration(context.Background(), s3cfg)
}

// ReloadConfiguration reloads the IAM configuration from the credential manager.
func (e *EmbeddedIamApi) ReloadConfiguration() error {
	glog.V(4).Infof("IAM: reloading configuration via EmbeddedIamApi")
	if e.reloadConfigurationFunc != nil {
		return e.reloadConfigurationFunc()
	}
	return e.iam.LoadS3ApiConfigurationFromCredentialManager()
}

// ListUsers lists all IAM users.
func (e *EmbeddedIamApi) ListUsers(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) *iamListUsersResponse {
	resp := &iamListUsersResponse{}
	if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
		return resp
	}
	for _, ident := range s3cfg.Identities {
		user := iamlib.NewUser(ident.Name)
		resp.ListUsersResult.Users = append(resp.ListUsersResult.Users, &user)
	}
	return resp
}

// ListAccessKeys lists access keys for a user.
func (e *EmbeddedIamApi) ListAccessKeys(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamListAccessKeysResponse, *iamError) {
	resp := &iamListAccessKeysResponse{}
	userName := values.Get("UserName")
	found := userName == ""
	for _, ident := range s3cfg.Identities {
		if userName != "" && userName != ident.Name {
			continue
		}
		found = true
		for _, cred := range ident.Credentials {
			// Return actual status from credential, default to Active if not set
			status := cred.Status
			if status == "" {
				status = iamAccessKeyStatusActive
			}
			// Capture copies to avoid loop variable pointer aliasing
			identName := ident.Name
			accessKey := cred.AccessKey
			statusCopy := status
			resp.ListAccessKeysResult.AccessKeyMetadata = append(resp.ListAccessKeysResult.AccessKeyMetadata,
				&iam.AccessKeyMetadata{UserName: &identName, AccessKeyId: &accessKey, Status: &statusCopy},
			)
		}
	}
	if !found {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
	}
	return resp, nil
}

// GetAccessKeyLastUsed reports which user owns an access key. Key usage is not tracked,
// so the last-use record always reads as never used.
func (e *EmbeddedIamApi) GetAccessKeyLastUsed(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamGetAccessKeyLastUsedResponse, *iamError) {
	resp := &iamGetAccessKeyLastUsedResponse{}
	accessKeyId := values.Get("AccessKeyId")
	if accessKeyId == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("AccessKeyId is required")}
	}
	owner := iamlib.FindAccessKeyOwner(s3cfg, accessKeyId)
	if owner == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the access key with id %s cannot be found", accessKeyId)}
	}
	userName := owner.UserName()
	resp.GetAccessKeyLastUsedResult.UserName = &userName
	resp.GetAccessKeyLastUsedResult.AccessKeyLastUsed = iamlib.NewAccessKeyNeverUsed()
	return resp, nil
}

// CreateUser creates a new IAM user.
func (e *EmbeddedIamApi) CreateUser(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamCreateUserResponse, *iamError) {
	resp := &iamCreateUserResponse{}
	userName := values.Get("UserName")

	// Validate UserName is not empty
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}

	// Check for duplicate user
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			return resp, &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("user %s already exists", userName)}
		}
	}

	tags, iamErr := parseTagListParams(values)
	if iamErr != nil {
		return resp, iamErr
	}
	if len(tags) > MaxUserTags {
		return resp, &iamError{Code: iam.ErrCodeLimitExceededException, Error: fmt.Errorf("cannot exceed %d tags per user", MaxUserTags)}
	}

	resp.CreateUserResult.User = iamlib.IAMUser{User: iamlib.NewUser(userName), Tags: userTags(tags)}
	s3cfg.Identities = append(s3cfg.Identities, &iam_pb.Identity{Name: userName, Tags: tags}) // Disabled defaults to false (enabled)
	return resp, nil
}

// DeleteUser deletes an IAM user.
func (e *EmbeddedIamApi) DeleteUser(s3cfg *iam_pb.S3ApiConfiguration, userName string) (*iamDeleteUserResponse, *iamError) {
	resp := &iamDeleteUserResponse{}
	for i, ident := range s3cfg.Identities {
		if userName == ident.Name {
			// AWS IAM behavior: prevent deletion if user has dependent resources.
			// This ensures explicit cleanup and prevents orphaned resources.
			if accounts := serviceAccountsOf(s3cfg, userName); len(accounts) > 0 {
				return resp, &iamError{
					Code: iam.ErrCodeDeleteConflictException,
					Error: fmt.Errorf("cannot delete user %s: user has %d service account(s). Delete service accounts first",
						userName, len(accounts)),
				}
			}
			if len(ident.Credentials) > 0 {
				return resp, &iamError{
					Code: iam.ErrCodeDeleteConflictException,
					Error: fmt.Errorf("cannot delete user %s: user has %d access key(s). Delete access keys first",
						userName, len(ident.Credentials)),
				}
			}
			s3cfg.Identities = append(s3cfg.Identities[:i], s3cfg.Identities[i+1:]...)
			// Remove user from all groups
			for _, g := range s3cfg.Groups {
				for j, m := range g.Members {
					if m == userName {
						g.Members = append(g.Members[:j], g.Members[j+1:]...)
						break
					}
				}
			}
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// GetUser gets an IAM user.
func (e *EmbeddedIamApi) GetUser(s3cfg *iam_pb.S3ApiConfiguration, userName string) (*iamGetUserResponse, *iamError) {
	resp := &iamGetUserResponse{}
	for _, ident := range s3cfg.Identities {
		if userName == ident.Name {
			resp.GetUserResult.User = iamlib.IAMUser{User: iamlib.NewUser(ident.Name), Tags: userTags(ident.Tags)}
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// UpdateUser renames an IAM user in s3cfg. It returns the inline policies that it copied to the
// new name in the credential store, or nil if the store moved the user itself.
func (e *EmbeddedIamApi) UpdateUser(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (resp *iamUpdateUserResponse, copied map[string]policy_engine.PolicyDocument, iamErr *iamError) {
	resp = &iamUpdateUserResponse{}
	userName := values.Get("UserName")
	newUserName := values.Get("NewUserName")
	if newUserName == "" {
		return resp, copied, nil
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
		return resp, copied, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
	}

	// No-op if renaming to the same name
	if newUserName == userName {
		return resp, copied, nil
	}
	if err := credential.ValidateUserOrGroupName(newUserName); err != nil {
		return resp, copied, &iamError{Code: "ValidationError", Error: err}
	}
	if e.credentialManager != nil && e.credentialManager.IsStaticIdentity(userName) {
		return resp, copied, &iamError{Code: iam.ErrCodeUnmodifiableEntityException, Error: fmt.Errorf("user %s is in the configuration of the server, and is renamed there", userName)}
	}

	// Check for name collision before renaming
	for _, ident := range s3cfg.Identities {
		if ident.Name == newUserName {
			return resp, copied, &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("user %s already exists", newUserName)}
		}
	}
	// A user with the name of an account would be taken for it: for everyone if it
	// is "anonymous", or for the owner of the account's table buckets.
	if e.iam != nil && e.iam.IsAccountInUse(newUserName) {
		return resp, copied, &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("%s is the name of an account", newUserName)}
	}

	var userPolicies map[string]policy_engine.PolicyDocument
	if e.credentialManager != nil {
		if err := e.credentialManager.ClearUserLeftovers(ctx, newUserName); err != nil {
			return resp, copied, &iamError{Code: CredentialErrToIamErrCode(err), Error: fmt.Errorf("rename user %s -> %s: %w", userName, newUserName, err)}
		}
		var err error
		if userPolicies, err = e.userInlinePolicies(ctx, userName); err != nil {
			return resp, copied, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		existing, err := e.userInlinePolicies(ctx, newUserName)
		if err != nil {
			return resp, copied, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		if !LeftByRename(existing, userPolicies) {
			return resp, copied, &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("inline policies already exist for user %s", newUserName)}
		}
	}

	// Migrate the credential store's view of this user before the rename
	// takes effect. Stores with referential integrity (Postgres) MUST
	// implement UserRenamer: per-row Put / Get / Delete migration would
	// violate the FK on user_inline_policies(username) at statement time
	// because the new users row does not exist yet. UserRenamer does the
	// rename, credential re-pointing and inline-policy re-pointing inside
	// a single transaction.
	//
	// For stores that don't have FK enforcement (memory, filer_etc) the
	// renamer is also implemented as a plain rebinding so the regression
	// test exercises the same code path.
	if e.credentialManager != nil {
		switch supported, err := e.credentialManager.RenameUser(ctx, userName, newUserName); {
		case err != nil:
			return resp, copied, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("rename user %s -> %s: %w", userName, newUserName, err)}
		case !supported && e.credentialManager.GetStoreName() == string(credential.StoreTypePostgres):
			// Behind the propagating store. UpdateUser moves the inline policies with the user.
			copied = map[string]policy_engine.PolicyDocument{}
		case !supported:
			// Fallback: copy the inline policies under the new name and
			// let the subsequent SaveConfiguration prune CASCADE the old
			// rows. Only safe for stores without FK enforcement.
			copied = userPolicies
			for policyName, doc := range userPolicies {
				if err := e.credentialManager.PutUserInlinePolicy(ctx, newUserName, policyName, doc); err != nil {
					return resp, copied, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("copy inline policy %s to %s: %w", policyName, newUserName, err)}
				}
			}
		}
	}

	sourceIdent.Name = newUserName
	// Update group membership references
	for _, g := range s3cfg.Groups {
		for j, m := range g.Members {
			if m == userName {
				g.Members[j] = newUserName
				break
			}
		}
	}
	// Update service account parent references
	for _, sa := range s3cfg.ServiceAccounts {
		if sa.ParentUser == userName {
			sa.ParentUser = newUserName
		}
	}
	return resp, copied, nil
}

// LeftByRename reports whether the inline policies stored under the new name of a user can be
// copies that an earlier rename left when it failed: each is one of the user's own. Others
// would be given to the user by the rename.
func LeftByRename(existing, own map[string]policy_engine.PolicyDocument) bool {
	for policyName, doc := range existing {
		if ownDoc, found := own[policyName]; !found || !reflect.DeepEqual(doc, ownDoc) {
			return false
		}
	}
	return true
}

func (e *EmbeddedIamApi) userInlinePolicies(ctx context.Context, userName string) (map[string]policy_engine.PolicyDocument, error) {
	policyNames, err := e.credentialManager.ListUserInlinePolicies(ctx, userName)
	if err != nil {
		return nil, fmt.Errorf("list inline policies for %s: %w", userName, err)
	}
	policies := make(map[string]policy_engine.PolicyDocument, len(policyNames))
	for _, policyName := range policyNames {
		doc, err := e.credentialManager.GetUserInlinePolicy(ctx, userName, policyName)
		if err != nil {
			return nil, fmt.Errorf("read inline policy %s for %s: %w", policyName, userName, err)
		}
		if doc != nil {
			policies[policyName] = *doc
		}
	}
	return policies, nil
}

// CreateAccessKey creates an access key for a user.
func (e *EmbeddedIamApi) CreateAccessKey(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamCreateAccessKeyResponse, *iamError) {
	resp := &iamCreateAccessKeyResponse{}
	userName := values.Get("UserName")
	status := iam.StatusTypeActive

	accessKeyId := values.Get("AccessKeyId")
	secretAccessKey := values.Get("SecretAccessKey")
	if accessKeyId != "" {
		if err := iamlib.ValidateCallerSuppliedAccessKeyId(accessKeyId); err != nil {
			return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
		}
	}
	if secretAccessKey != "" {
		if err := iamlib.ValidateCallerSuppliedSecretAccessKey(secretAccessKey); err != nil {
			return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
		}
	}
	if (accessKeyId != "") != (secretAccessKey != "") {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("AccessKeyId and SecretAccessKey must be supplied together")}
	}

	// Find the target user before touching the RNG or scanning for collisions,
	// so a missing user fails fast without consuming entropy.
	var target *iam_pb.Identity
	for _, ident := range s3cfg.Identities {
		if userName == ident.Name {
			target = ident
			break
		}
	}
	if target == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
	}

	if owner := iamlib.FindAccessKeyOwner(s3cfg, accessKeyId); owner != nil {
		glog.V(4).Infof("CreateAccessKey: supplied AccessKeyId already in use by %s %s", owner.Type, owner.Name)
		return resp, &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("AccessKeyId is already in use")}
	}
	if accessKeyId == "" {
		randomPart, err := iamStringWithCharset(AccessKeyLength-len(UserAccessKeyPrefix), iamCharsetUpper)
		if err != nil {
			return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to generate access key: %w", err)}
		}
		accessKeyId = UserAccessKeyPrefix + randomPart
	}
	if secretAccessKey == "" {
		var err error
		secretAccessKey, err = iamStringWithCharset(SecretKeyLength, iamCharset)
		if err != nil {
			return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to generate secret key: %w", err)}
		}
	}
	resp.CreateAccessKeyResult.AccessKey.AccessKeyId = &accessKeyId
	resp.CreateAccessKeyResult.AccessKey.SecretAccessKey = &secretAccessKey
	resp.CreateAccessKeyResult.AccessKey.UserName = &userName
	resp.CreateAccessKeyResult.AccessKey.Status = &status

	target.Credentials = append(target.Credentials,
		&iam_pb.Credential{AccessKey: accessKeyId, SecretKey: secretAccessKey, Status: iamAccessKeyStatusActive})
	return resp, nil
}

// DeleteAccessKey deletes an access key for a user.
func (e *EmbeddedIamApi) DeleteAccessKey(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamDeleteAccessKeyResponse, *iamError) {
	resp := &iamDeleteAccessKeyResponse{}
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
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the access key with id %s for user %s cannot be found", accessKeyId, userName)}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// GetPolicyDocument parses a policy document string.
func (e *EmbeddedIamApi) GetPolicyDocument(policy *string) (policy_engine.PolicyDocument, error) {
	var submitted policy_engine.SubmittedPolicy
	if err := json.Unmarshal([]byte(*policy), &submitted); err != nil {
		return policy_engine.PolicyDocument{}, err
	}
	if err := policy_engine.ValidatePolicy(&submitted.PolicyDocument); err != nil {
		return policy_engine.PolicyDocument{}, err
	}
	return submitted.PolicyDocument, nil
}

// CreatePolicy validates and creates a new IAM managed policy.
func (e *EmbeddedIamApi) CreatePolicy(ctx context.Context, values url.Values) (*iamCreatePolicyResponse, *iamError) {
	resp := &iamCreatePolicyResponse{}
	policyName := values.Get("PolicyName")
	policyDocumentString := values.Get("PolicyDocument")
	if policyName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("PolicyName is required")}
	}
	if policyDocumentString == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("PolicyDocument is required")}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	policyDocument, err := e.GetPolicyDocument(&policyDocumentString)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}
	existing, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	// A config-file policy is served beside the store, not from it.
	if existing != nil || e.iam != nil && e.iam.isStaticPolicy(policyName) {
		return resp, &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("policy %s already exists", policyName)}
	}
	details, iamErr := newPolicyDetails(policyName, values)
	if iamErr != nil {
		return resp, iamErr
	}
	if err := e.credentialManager.CreatePolicyWithDetails(ctx, policyName, policyDocument, details); err != nil {
		return resp, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
	}

	policyId := iamHash(&policyName)
	arn := iamPolicyArn(policyName)
	resp.CreatePolicyResult.Policy.PolicyName = &policyName
	resp.CreatePolicyResult.Policy.Arn = &arn
	resp.CreatePolicyResult.Policy.PolicyId = &policyId
	path := "/"
	defaultVersionId := "v1"
	isAttachable := true
	resp.CreatePolicyResult.Policy.Path = &path
	resp.CreatePolicyResult.Policy.DefaultVersionId = &defaultVersionId
	resp.CreatePolicyResult.Policy.IsAttachable = &isAttachable
	resp.CreatePolicyResult.Policy.Tags = userTags(details.Tags)
	return resp, nil
}

// DeletePolicy deletes a managed policy by ARN.
func (e *EmbeddedIamApi) DeletePolicy(ctx context.Context, values url.Values) (*iamDeletePolicyResponse, *iamError) {
	resp := &iamDeletePolicyResponse{}
	policyArn := values.Get("PolicyArn")
	policyName, err := iamPolicyNameFromArn(policyArn)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	policy, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if policy == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}
	users, err := e.credentialManager.ListUsers(ctx)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	for _, user := range users {
		attachedPolicies, err := e.credentialManager.ListAttachedUserPolicies(ctx, user)
		if err != nil {
			return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		for _, attached := range attachedPolicies {
			if attached == policyName {
				return resp, &iamError{
					Code:  iam.ErrCodeDeleteConflictException,
					Error: fmt.Errorf("policy %s is attached to user %s", policyName, user),
				}
			}
		}
	}
	// Check if policy is attached to any group
	groupNames, err := e.credentialManager.ListGroups(ctx)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	for _, gn := range groupNames {
		g, err := e.credentialManager.GetGroup(ctx, gn)
		if err != nil {
			if errors.Is(err, credential.ErrGroupNotFound) {
				continue
			}
			return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to get group %s: %w", gn, err)}
		}
		for _, pn := range g.PolicyNames {
			if pn == policyName {
				return resp, &iamError{
					Code:  iam.ErrCodeDeleteConflictException,
					Error: fmt.Errorf("policy %s is attached to group %s", policyName, gn),
				}
			}
		}
	}
	// Roles attach policies by name too; see integration.RolesAttachingPolicy,
	// including why a role only in a peer's IAM config file is not seen here.
	if mgr := e.oidcIAMManager(); mgr != nil && mgr.GetRoleStore() != nil {
		roles, err := integration.RolesAttachingPolicy(ctx, mgr.GetRoleStore(), policyName)
		if err != nil {
			return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		// A config-file role that attaches a config-file policy does not use the stored one.
		if e.iam != nil && e.iam.isStaticPolicy(policyName) {
			roles = slices.DeleteFunc(roles, func(name string) bool {
				role, err := mgr.GetRole(ctx, name)
				return err == nil && role != nil && role.Source == integration.RoleSourceStaticConfig
			})
		}
		if len(roles) > 0 {
			return resp, &iamError{
				Code:  iam.ErrCodeDeleteConflictException,
				Error: fmt.Errorf("policy %s is attached to role %s", policyName, roles[0]),
			}
		}
	}
	if err := e.credentialManager.DeletePolicy(ctx, policyName); err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	return resp, nil
}

// ListEntitiesForPolicy lists the users, groups and roles a managed policy is attached to.
func (e *EmbeddedIamApi) ListEntitiesForPolicy(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamListEntitiesForPolicyResponse, *iamError) {
	resp := &iamListEntitiesForPolicyResponse{}
	policyName, err := iamPolicyNameFromArn(values.Get("PolicyArn"))
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	filter, usage := values.Get("EntityFilter"), values.Get("PolicyUsageFilter")
	if filter != "" && !slices.Contains(iam.EntityType_Values(), filter) {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("invalid EntityFilter %q", filter)}
	}
	if usage != "" && !slices.Contains(iam.PolicyUsageType_Values(), usage) {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("invalid PolicyUsageFilter %q", usage)}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	policy, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if policy == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}
	// Nothing is used as a permissions boundary.
	if usage == iam.PolicyUsageTypePermissionsBoundary || !iamlib.ListsRootPath(values.Get("PathPrefix")) {
		return resp, nil
	}

	result := &resp.ListEntitiesForPolicyResult
	if filter == "" || filter == iam.EntityTypeUser {
		for _, ident := range s3cfg.Identities {
			if slices.Contains(ident.PolicyNames, policyName) {
				result.PolicyUsers = append(result.PolicyUsers, &iam.PolicyUser{UserName: &ident.Name})
			}
		}
	}
	if filter == "" || filter == iam.EntityTypeGroup {
		for _, group := range s3cfg.Groups {
			if slices.Contains(group.PolicyNames, policyName) {
				result.PolicyGroups = append(result.PolicyGroups, &iam.PolicyGroup{GroupName: &group.Name})
			}
		}
	}
	if mgr := e.oidcIAMManager(); (filter == "" || filter == iam.EntityTypeRole) && mgr != nil && mgr.GetRoleStore() != nil {
		roles, err := integration.RolesAttachingPolicy(ctx, mgr.GetRoleStore(), policyName)
		if err != nil {
			return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		for _, name := range roles {
			result.PolicyRoles = append(result.PolicyRoles, &iam.PolicyRole{RoleName: &name})
		}
	}
	return resp, nil
}

// ListPolicies lists managed policies.
func (e *EmbeddedIamApi) ListPolicies(ctx context.Context, values url.Values) (*iamListPoliciesResponse, *iamError) {
	resp := &iamListPoliciesResponse{}
	maxItems := 0
	if maxItemsStr := values.Get("MaxItems"); maxItemsStr != "" {
		parsedMaxItems, err := strconv.Atoi(maxItemsStr)
		if err != nil || parsedMaxItems <= 0 {
			return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("MaxItems must be a positive integer")}
		}
		maxItems = parsedMaxItems
	}
	marker := values.Get("Marker")

	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}

	if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
		return resp, nil
	}

	policyNames, err := e.credentialManager.ListPolicyNames(ctx)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	sort.Strings(policyNames)

	if marker != "" {
		i := sort.SearchStrings(policyNames, marker)
		if i < len(policyNames) && policyNames[i] == marker {
			policyNames = policyNames[i+1:]
		} else if i < len(policyNames) {
			policyNames = policyNames[i:]
		} else {
			policyNames = nil
		}
	}

	for _, name := range policyNames {
		policyNameCopy := name
		policyArnCopy := iamPolicyArn(name)
		policyId := iamHash(&policyNameCopy)
		path := "/"
		defaultVersionId := "v1"
		isAttachable := true
		resp.ListPoliciesResult.Policies = append(resp.ListPoliciesResult.Policies, &iam.Policy{
			PolicyName:       &policyNameCopy,
			Arn:              &policyArnCopy,
			PolicyId:         &policyId,
			Path:             &path,
			DefaultVersionId: &defaultVersionId,
			IsAttachable:     &isAttachable,
		})
	}

	if maxItems > 0 && len(resp.ListPoliciesResult.Policies) > maxItems {
		resp.ListPoliciesResult.Policies = resp.ListPoliciesResult.Policies[:maxItems]
		resp.ListPoliciesResult.IsTruncated = true
		if name := resp.ListPoliciesResult.Policies[maxItems-1].PolicyName; name != nil {
			resp.ListPoliciesResult.Marker = *name
		}
		return resp, nil
	}

	resp.ListPoliciesResult.IsTruncated = false
	return resp, nil
}

// GetPolicy returns metadata for a managed policy.
func (e *EmbeddedIamApi) GetPolicy(ctx context.Context, values url.Values) (*iamGetPolicyResponse, *iamError) {
	resp := &iamGetPolicyResponse{}
	policyArn := values.Get("PolicyArn")
	policyName, err := iamPolicyNameFromArn(policyArn)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	policy, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if policy == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}

	details, err := e.credentialManager.GetPolicyDetails(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: policyErrCode(err), Error: err}
	}

	policyNameCopy := policyName
	policyArnCopy := iamPolicyArn(policyName)
	policyId := iamHash(&policyNameCopy)
	path := "/"
	defaultVersionId := "v1"
	isAttachable := true
	resp.GetPolicyResult.Policy.Policy = iam.Policy{
		PolicyName:       &policyNameCopy,
		Arn:              &policyArnCopy,
		PolicyId:         &policyId,
		Path:             &path,
		DefaultVersionId: &defaultVersionId,
		IsAttachable:     &isAttachable,
	}
	if details.Description != "" {
		resp.GetPolicyResult.Policy.Description = &details.Description
	}
	resp.GetPolicyResult.Policy.Tags = userTags(details.Tags)
	return resp, nil
}

// ListPolicyVersions lists versions for a managed policy.
// Current SeaweedFS implementation stores one version per policy (v1).
func (e *EmbeddedIamApi) ListPolicyVersions(ctx context.Context, values url.Values) (*iamListPolicyVersionsResponse, *iamError) {
	resp := &iamListPolicyVersionsResponse{}
	policyArn := values.Get("PolicyArn")
	policyName, err := iamPolicyNameFromArn(policyArn)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	policy, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if policy == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}

	versionID := "v1"
	isDefaultVersion := true
	resp.ListPolicyVersionsResult.Versions = []*iam.PolicyVersion{{
		VersionId:        &versionID,
		IsDefaultVersion: &isDefaultVersion,
	}}
	resp.ListPolicyVersionsResult.IsTruncated = false
	return resp, nil
}

// GetPolicyVersion returns the document for a specific policy version.
// Current SeaweedFS implementation stores one version per policy (v1).
func (e *EmbeddedIamApi) GetPolicyVersion(ctx context.Context, values url.Values) (*iamGetPolicyVersionResponse, *iamError) {
	resp := &iamGetPolicyVersionResponse{}
	policyArn := values.Get("PolicyArn")
	versionID := values.Get("VersionId")
	if versionID == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("VersionId is required")}
	}

	policyName, err := iamPolicyNameFromArn(policyArn)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	policy, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if policy == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}
	if versionID != "v1" {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy version %s not found", versionID)}
	}
	policyDocumentJSON, err := json.Marshal(policy)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	isDefaultVersion := true
	document := iamlib.PolicyDocumentText(policyDocumentJSON)
	resp.GetPolicyVersionResult.PolicyVersion = iam.PolicyVersion{
		VersionId:        &versionID,
		IsDefaultVersion: &isDefaultVersion,
		Document:         &document,
	}
	return resp, nil
}

// CreatePolicyVersion replaces a managed policy's document with a new version.
// SeaweedFS keeps a single current document per managed policy (no version
// history), so the new document always becomes version "v1" / the default. This
// is what the AWS Terraform provider calls to update an aws_iam_policy in place.
func (e *EmbeddedIamApi) CreatePolicyVersion(ctx context.Context, values url.Values) (*iamCreatePolicyVersionResponse, *iamError) {
	resp := &iamCreatePolicyVersionResponse{}
	policyName, err := iamPolicyNameFromArn(values.Get("PolicyArn"))
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	policyDocumentString := values.Get("PolicyDocument")
	if policyDocumentString == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("PolicyDocument is required")}
	}
	// SeaweedFS stores a single, always-default managed policy version. On AWS,
	// SetAsDefault=false stages a non-default version without activating it; we
	// can't honor that, so reject it rather than silently changing permissions.
	if !strings.EqualFold(values.Get("SetAsDefault"), "true") {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("SetAsDefault must be true: SeaweedFS stores a single managed policy version")}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	policyDocument, err := e.GetPolicyDocument(&policyDocumentString)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}
	if e.iam != nil && e.iam.isStaticPolicy(policyName) {
		return resp, &iamError{Code: iam.ErrCodeUnmodifiableEntityException, Error: fmt.Errorf("policy %s is defined in a config file; change it there", policyName)}
	}
	existing, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if existing == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}
	if err := e.credentialManager.UpdatePolicy(ctx, policyName, policyDocument); err != nil {
		return resp, &iamError{Code: policyErrCode(err), Error: err}
	}

	versionID := "v1"
	isDefaultVersion := true
	document := policyDocumentString
	resp.CreatePolicyVersionResult.PolicyVersion = iam.PolicyVersion{
		VersionId:        &versionID,
		IsDefaultVersion: &isDefaultVersion,
		Document:         &document,
	}
	return resp, nil
}

// DeletePolicyVersion is accepted for API completeness. With a single stored
// version that is always the default, the only valid responses are NoSuchEntity
// (unknown version) and the AWS "cannot delete the default version" conflict.
func (e *EmbeddedIamApi) DeletePolicyVersion(ctx context.Context, values url.Values) (*iamDeletePolicyVersionResponse, *iamError) {
	resp := &iamDeletePolicyVersionResponse{}
	policyName, err := iamPolicyNameFromArn(values.Get("PolicyArn"))
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	versionID := values.Get("VersionId")
	if versionID == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("VersionId is required")}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	policy, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if policy == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}
	if versionID == "v1" {
		return resp, &iamError{Code: iam.ErrCodeDeleteConflictException, Error: fmt.Errorf("cannot delete the default version of policy %s", policyName)}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy version %s not found", versionID)}
}

func iamPolicyNameFromArn(policyArn string) (string, error) {
	const policyPathDelimiter = ":policy/"
	idx := strings.Index(policyArn, policyPathDelimiter)
	if idx < 0 {
		return "", fmt.Errorf("invalid policy arn: %s", policyArn)
	}

	policyPath := strings.Trim(policyArn[idx+len(policyPathDelimiter):], "/")
	if policyPath == "" {
		return "", fmt.Errorf("invalid policy arn: %s", policyArn)
	}

	parts := strings.Split(policyPath, "/")
	policyName := parts[len(parts)-1]
	if policyName == "" {
		return "", fmt.Errorf("invalid policy arn: %s", policyArn)
	}

	return policyName, nil
}

func iamPolicyArn(policyName string) string {
	return fmt.Sprintf("arn:aws:iam:::policy/%s", policyName)
}

// getActions returns the actions, like those that s3.configure gives to users, that stand
// for an inline policy, and whether they stand for all of it. Requests are decided by the
// policy itself where the store keeps it. No action stands for a Deny, so a policy with
// one has none: they would allow what it denies.
// S3 ARN format: arn:aws:s3:::bucket or arn:aws:s3:::bucket/path/*
// res[5] contains the bucket and optional path after :::
func (e *EmbeddedIamApi) getActions(policy *policy_engine.PolicyDocument) (actions []string, complete bool) {
	complete = true
	for _, statement := range policy.Statement {
		if statement.Effect != policy_engine.PolicyEffectAllow {
			return nil, false
		}
		if len(statement.NotResource.Strings()) > 0 {
			complete = false
			continue
		}
		for _, resource := range statement.Resource.Strings() {
			resourcePath, ok := s3ResourcePath(resource)
			if !ok {
				complete = false
				continue
			}
			for _, action := range statement.Action.Strings() {
				// No action stands for "*", for other services, or for many
				// of S3, such as s3:CreateBucket.
				s3Action, _ := strings.CutPrefix(action, "s3:")
				statementAction := iamMapToStatementAction(s3Action)
				if s3Action == action || statementAction == "" {
					complete = false
					continue
				}

				if resourcePath == "*" {
					// Wildcard - applies to all buckets
					actions = append(actions, statementAction)
					continue
				}

				// Parse bucket and optional object path
				// Examples: "mybucket", "mybucket/*", "mybucket/prefix/*"
				bucket, objectPath, hasSep := strings.Cut(resourcePath, "/")
				if bucket == "" {
					continue // Invalid: empty bucket name
				}

				if !hasSep || objectPath == "" || objectPath == "*" {
					// Bucket-level or bucket/* - use just bucket name
					actions = append(actions, fmt.Sprintf("%s:%s", statementAction, bucket))
				} else {
					// Path-specific: preserve the object path, including any
					// trailing wildcard, so CanDo can match objects under the
					// prefix. Stripping the wildcard yielded a non-wildcard
					// action that only matched at bucket level.
					actions = append(actions, fmt.Sprintf("%s:%s/%s", statementAction, bucket, objectPath))
				}
			}
		}
	}
	return actions, complete
}

// s3ResourcePath returns the bucket and path an S3 ARN names. AWS IAM treats a
// bare "*" as "any resource", so that is every bucket too.
func s3ResourcePath(resource string) (path string, ok bool) {
	if resource == "*" {
		return "*", true
	}
	// the path may hold colons itself, as in ${aws:username}
	res := strings.SplitN(resource, ":", 6)
	if len(res) != 6 || res[0] != "arn" || res[1] != "aws" || res[2] != "s3" {
		return "", false
	}
	return res[5], true
}

// adminFromPolicies reports whether the Admin action of a user may be what
// getActions or `weed iam` made of a policy with s3:* on every bucket, and
// whether all such statements have a condition, which the action has lost.
func adminFromPolicies(userName string, policyNames []string, policies map[string]*iam_pb.Policy) (found, conditional bool) {
	inlinePrefix := inlinePolicyRuntimeName(userName, "")
	for _, name := range policyNames {
		stored := policies[name]
		if stored == nil {
			continue
		}
		var doc policy_engine.PolicyDocument
		if err := json.Unmarshal([]byte(stored.Content), &doc); err != nil {
			continue
		}
		inline := strings.HasPrefix(name, inlinePrefix)
		for _, statement := range doc.Statement {
			if statement.Effect != policy_engine.PolicyEffectAllow || !slices.Contains(statement.Action.Strings(), "s3:*") ||
				!slices.ContainsFunc(statement.Resource.Strings(), func(resource string) bool {
					path, _ := s3ResourcePath(resource)
					// `weed iam` makes no action of a bare "*"
					return path == "*" && (inline || resource != "*")
				}) {
				continue
			}
			if len(statement.Condition) == 0 {
				return true, false
			}
			found = true
		}
	}
	return found, found
}

// adminFromPolicy reports whether the identity's Admin action stands for an
// attached policy. The policy covers S3 only, so what else such an identity
// may do is up to its policies.
func (iam *IdentityAccessManagement) adminFromPolicy(identity *Identity) bool {
	if identity.IsStatic {
		return false
	}
	iam.m.RLock()
	defer iam.m.RUnlock()
	found, _ := adminFromPolicies(identity.Name, iam.attachedPolicyNamesLocked(identity), iam.policies)
	return found
}

// recomputeActions aggregates ident.Actions from all stored inline policies
// for a user. Returns (nil, nil) when the credential manager is unavailable
// (caller should keep existing actions). Returns a non-nil error on store
// failures so callers can abort the mutation. deletedPolicy, if not empty, is
// left out: it is about to be deleted.
func (e *EmbeddedIamApi) recomputeActions(ctx context.Context, userName, deletedPolicy string) ([]string, error) {
	if e.credentialManager == nil {
		return nil, nil
	}
	policyNames, err := e.credentialManager.ListUserInlinePolicies(ctx, userName)
	if err != nil {
		return nil, fmt.Errorf("list inline policies for user %s: %w", userName, err)
	}
	if len(policyNames) == 0 {
		return nil, nil
	}
	actionSet := make(map[string]bool)
	var aggregated []string
	for _, name := range policyNames {
		if name == deletedPolicy {
			continue
		}
		doc, err := e.credentialManager.GetUserInlinePolicy(ctx, userName, name)
		if err != nil {
			return nil, fmt.Errorf("read inline policy %q for user %s: %w", name, userName, err)
		}
		if doc == nil {
			continue
		}
		actions, _ := e.getActions(doc)
		for _, a := range actions {
			if !actionSet[a] {
				actionSet[a] = true
				aggregated = append(aggregated, a)
			}
		}
	}
	return aggregated, nil
}

// inlinePolicyErrCode is the code for an inline policy that was not stored.
func inlinePolicyErrCode(err error) string {
	if errors.Is(err, credential.ErrPolicyNotKept) || errors.Is(err, credential.ErrGroupPolicyNotKept) {
		return iam.ErrCodeInvalidInputException
	}
	return iam.ErrCodeServiceFailureException
}

// PutUserPolicy attaches a policy to a user. persist writes the identity. It runs before
// the policy is stored if the user has the Admin action of the policy that is replaced:
// without that policy, the action is not bound to S3 and to a condition any more.
func (e *EmbeddedIamApi) PutUserPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values, persist func() error) (*iamPutUserPolicyResponse, *iamError) {
	resp := &iamPutUserPolicyResponse{}
	userName := values.Get("UserName")
	policyName := values.Get("PolicyName")
	if policyName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("PolicyName is required")}
	}
	policyDocumentString := values.Get("PolicyDocument")
	policyDocument, err := e.GetPolicyDocument(&policyDocumentString)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}
	actions, complete := e.getActions(&policyDocument)
	if !complete && (e.credentialManager == nil || !e.credentialManager.KeepsInlinePolicies()) {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: credential.ErrPolicyNotKept}
	}
	glog.V(3).Infof("PutUserPolicy: actions=%v", actions)
	for _, ident := range s3cfg.Identities {
		if userName != ident.Name {
			continue
		}

		ctx := context.Background()
		if slices.Contains(ident.Actions, s3_constants.ACTION_ADMIN) && !slices.Contains(actions, s3_constants.ACTION_ADMIN) {
			others, recomputeErr := e.recomputeActions(ctx, userName, policyName)
			if recomputeErr != nil {
				return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: recomputeErr}
			}
			if !slices.Contains(others, s3_constants.ACTION_ADMIN) {
				if e.credentialManager != nil {
					if err := e.credentialManager.CheckInlinePolicy(policyDocument); err != nil {
						return resp, &iamError{Code: inlinePolicyErrCode(err), Error: err}
					}
				}
				ident.Actions = append(others, actions...)
				if err := persist(); err != nil {
					return resp, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
				}
			}
		}

		// Persist the original policy document for lossless round-trip via GetUserPolicy.
		// This must succeed before updating ident.Actions to keep both in sync.
		if e.credentialManager != nil {
			if storeErr := e.credentialManager.PutUserInlinePolicy(ctx, userName, policyName, policyDocument); storeErr != nil {
				return resp, &iamError{Code: inlinePolicyErrCode(storeErr), Error: storeErr}
			}
		}

		// Recompute ident.Actions from ALL stored inline policies so that
		// multiple policies are properly aggregated for enforcement.
		aggregated, recomputeErr := e.recomputeActions(ctx, userName, "")
		if recomputeErr != nil {
			return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: recomputeErr}
		}
		if aggregated != nil {
			ident.Actions = aggregated
		} else {
			ident.Actions = actions
		}
		return resp, nil
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the user with name %s cannot be found", userName)}
}

// GetUserPolicy gets the policy attached to a user.
func (e *EmbeddedIamApi) GetUserPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamGetUserPolicyResponse, *iamError) {
	resp := &iamGetUserPolicyResponse{}
	userName := values.Get("UserName")
	policyName := values.Get("PolicyName")
	for _, ident := range s3cfg.Identities {
		if userName != ident.Name {
			continue
		}

		resp.GetUserPolicyResult.UserName = userName
		resp.GetUserPolicyResult.PolicyName = policyName

		// Try to retrieve the stored inline policy document for a lossless round-trip
		if e.credentialManager != nil {
			ctx := context.Background()
			storedDoc, storeErr := e.credentialManager.GetUserInlinePolicy(ctx, userName, policyName)
			if storeErr != nil {
				return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("get inline policy %s for %s: %w", policyName, userName, storeErr)}
			}
			if storedDoc != nil {
				policyDocumentJSON, err := json.Marshal(storedDoc)
				if err != nil {
					return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
				}
				resp.GetUserPolicyResult.PolicyDocument = iamlib.PolicyDocumentText(policyDocumentJSON)
				return resp, nil
			}
			// The user has stored inline policies, but none by this name
			policyNames, err := e.credentialManager.ListUserInlinePolicies(ctx, userName)
			if err != nil {
				return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("list inline policies for %s: %w", userName, err)}
			}
			if len(policyNames) > 0 {
				return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the user policy with name %s cannot be found", policyName)}
			}
		}

		// Fallback: reconstruct from ident.Actions (lossy - fine-grained actions
		// collapse to wildcards like s3:Get*, s3:Put*, s3:List*)
		if len(ident.Actions) == 0 {
			return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: errors.New("no actions found")}
		}

		policyDocument := policy_engine.PolicyDocument{Version: iamPolicyDocumentVersion}
		statements := make(map[string][]string)
		seenAction := make(map[string]map[string]bool)
		for _, action := range ident.Actions {
			// Action format: "ActionType" (global) or "ActionType:bucket" or "ActionType:bucket/path"
			// Use SplitN so the path component (which may contain ':') is preserved intact.
			act := strings.SplitN(action, ":", 2)

			resource := "*"
			if len(act) == 2 {
				// Preserve the stored path verbatim so bucket-level and
				// object-level resources remain distinguishable.
				resource = fmt.Sprintf("arn:aws:s3:::%s", act[1])
			}
			s3Action := fmt.Sprintf("s3:%s", iamMapToIdentitiesAction(act[0]))
			if iamMapToIdentitiesAction(act[0]) == "" {
				s3Action = fmt.Sprintf("s3:%s", act[0])
			}
			// Dedupe actions per resource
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
				if iamStringSlicesEqual(statement.Action.Strings(), actions) {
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
			return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		resp.GetUserPolicyResult.PolicyDocument = iamlib.PolicyDocumentText(policyDocumentJSON)
		return resp, nil
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// DeleteUserPolicy removes the inline policy from a user. persist writes the identity
// without the actions of the policy. It runs before the policy is deleted, so that a
// delete that fails half way still finds the policy when it is repeated.
func (e *EmbeddedIamApi) DeleteUserPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values, persist func() error) (*iamDeleteUserPolicyResponse, *iamError) {
	resp := &iamDeleteUserPolicyResponse{}
	userName := values.Get("UserName")
	policyName := values.Get("PolicyName")
	if policyName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("PolicyName is required")}
	}
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			ctx := context.Background()
			// Without this policy there is nothing to delete, and the user keeps its
			// actions, which can be from elsewhere.
			policyNames, err := e.userPolicyNames(ctx, ident)
			if err != nil {
				return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
			}
			if !slices.Contains(policyNames, policyName) {
				return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the user policy with name %s cannot be found", policyName)}
			}

			// Recompute ident.Actions from remaining inline policies
			aggregated, recomputeErr := e.recomputeActions(ctx, userName, policyName)
			if recomputeErr != nil {
				return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: recomputeErr}
			}
			ident.Actions = aggregated
			if err := persist(); err != nil {
				return resp, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}

			if e.credentialManager != nil {
				if err := e.credentialManager.DeleteUserInlinePolicy(ctx, userName, policyName); err != nil {
					return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
				}
			}
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// userPolicyNames returns the names of the inline policies of a user. One with
// actions but no policy, from s3.configure or from a server that did not keep the
// documents, has them as a policy whose name is made from that of the user.
func (e *EmbeddedIamApi) userPolicyNames(ctx context.Context, ident *iam_pb.Identity) ([]string, error) {
	if e.credentialManager != nil {
		names, err := e.credentialManager.ListUserInlinePolicies(ctx, ident.Name)
		if err != nil {
			return nil, fmt.Errorf("list inline policies for %s: %w", ident.Name, err)
		}
		if len(names) > 0 {
			return names, nil
		}
	}
	if len(ident.Actions) > 0 {
		return []string{ident.Name + "_policy"}, nil
	}
	return nil, nil
}

// ListUserPolicies lists the names of inline policies attached to a user.
// https://docs.aws.amazon.com/IAM/latest/APIReference/API_ListUserPolicies.html
func (e *EmbeddedIamApi) ListUserPolicies(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamListUserPoliciesResponse, *iamError) {
	resp := &iamListUserPoliciesResponse{}
	userName := values.Get("UserName")
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			policyNames, err := e.userPolicyNames(context.Background(), ident)
			if err != nil {
				return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
			}
			resp.ListUserPoliciesResult.PolicyNames = policyNames
			resp.ListUserPoliciesResult.IsTruncated = false
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// parseTagListParams reads AWS query-encoded "Tags.member.N.Key" / "Tags.member.N.Value"
// pairs from form values, returning them in numeric order.
func parseTagListParams(values url.Values) ([]*iam_pb.UserTag, *iamError) {
	type indexed struct {
		idx   int
		key   string
		value string
	}
	indexes := make(map[int]*indexed)
	for name, vs := range values {
		if len(vs) == 0 || !strings.HasPrefix(name, "Tags.member.") {
			continue
		}
		rest := strings.TrimPrefix(name, "Tags.member.")
		dot := strings.Index(rest, ".")
		if dot < 0 {
			continue
		}
		n, err := strconv.Atoi(rest[:dot])
		if err != nil || n < 1 || strconv.Itoa(n) != rest[:dot] {
			continue
		}
		entry, ok := indexes[n]
		if !ok {
			entry = &indexed{idx: n}
			indexes[n] = entry
		}
		switch rest[dot+1:] {
		case "Key":
			entry.key = vs[0]
		case "Value":
			entry.value = vs[0]
		}
	}
	keys := make([]int, 0, len(indexes))
	for k := range indexes {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	tags := make([]*iam_pb.UserTag, 0, len(keys))
	seen := make(map[string]bool, len(keys))
	for _, k := range keys {
		t := indexes[k]
		if t.key == "" {
			return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("tag key cannot be empty")}
		}
		if utf8.RuneCountInString(t.key) > MaxUserTagKeyLength {
			return nil, &iamError{Code: "ValidationError", Error: fmt.Errorf("tag key %q exceeds %d characters", t.key, MaxUserTagKeyLength)}
		}
		if utf8.RuneCountInString(t.value) > MaxUserTagValueLength {
			return nil, &iamError{Code: "ValidationError", Error: fmt.Errorf("tag value for key %q exceeds %d characters", t.key, MaxUserTagValueLength)}
		}
		// AWS refuses a request that names a tag key twice.
		if seen[t.key] {
			return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("duplicate tag key %q", t.key)}
		}
		seen[t.key] = true
		tags = append(tags, &iam_pb.UserTag{Key: t.key, Value: t.value})
	}
	return tags, nil
}

// parseTagKeysParams reads AWS query-encoded "TagKeys.member.N" entries and
// validates each entry is a non-empty key within MaxUserTagKeyLength.
func parseTagKeysParams(values url.Values) ([]string, *iamError) {
	entries := make(map[int]string)
	for name, vs := range values {
		if len(vs) == 0 || !strings.HasPrefix(name, "TagKeys.member.") {
			continue
		}
		rest := strings.TrimPrefix(name, "TagKeys.member.")
		n, err := strconv.Atoi(rest)
		if err != nil || n < 1 || strconv.Itoa(n) != rest {
			continue
		}
		entries[n] = vs[0]
	}
	keys := make([]int, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	result := make([]string, 0, len(keys))
	for _, k := range keys {
		key := entries[k]
		if key == "" {
			return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("tag key cannot be empty")}
		}
		if utf8.RuneCountInString(key) > MaxUserTagKeyLength {
			return nil, &iamError{Code: "ValidationError", Error: fmt.Errorf("tag key %q exceeds %d characters", key, MaxUserTagKeyLength)}
		}
		result = append(result, key)
	}
	return result, nil
}

// mergeUserTags overwrites existing tags with matching keys and appends new ones,
// preserving original order for stable iteration.
func mergeUserTags(existing []*iam_pb.UserTag, incoming []*iam_pb.UserTag) []*iam_pb.UserTag {
	index := make(map[string]int, len(existing))
	merged := make([]*iam_pb.UserTag, 0, len(existing)+len(incoming))
	for _, t := range existing {
		merged = append(merged, &iam_pb.UserTag{Key: t.Key, Value: t.Value})
		index[t.Key] = len(merged) - 1
	}
	for _, t := range incoming {
		if i, ok := index[t.Key]; ok {
			merged[i].Value = t.Value
			continue
		}
		index[t.Key] = len(merged)
		merged = append(merged, &iam_pb.UserTag{Key: t.Key, Value: t.Value})
	}
	return merged
}

// TagUser adds or updates tags on an IAM user.
// https://docs.aws.amazon.com/IAM/latest/APIReference/API_TagUser.html
func (e *EmbeddedIamApi) TagUser(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamTagUserResponse, *iamError) {
	resp := &iamTagUserResponse{}
	userName := values.Get("UserName")
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}
	incoming, iamErr := parseTagListParams(values)
	if iamErr != nil {
		return resp, iamErr
	}
	if len(incoming) == 0 {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("at least one tag is required")}
	}
	for _, ident := range s3cfg.Identities {
		if ident.Name != userName {
			continue
		}
		merged := mergeUserTags(ident.Tags, incoming)
		if len(merged) > MaxUserTags {
			return resp, &iamError{Code: iam.ErrCodeLimitExceededException, Error: fmt.Errorf("cannot exceed %d tags per user", MaxUserTags)}
		}
		ident.Tags = merged
		return resp, nil
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// UntagUser removes the named tags from an IAM user. Unknown keys are silently ignored.
// https://docs.aws.amazon.com/IAM/latest/APIReference/API_UntagUser.html
func (e *EmbeddedIamApi) UntagUser(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamUntagUserResponse, *iamError) {
	resp := &iamUntagUserResponse{}
	userName := values.Get("UserName")
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}
	keys, iamErr := parseTagKeysParams(values)
	if iamErr != nil {
		return resp, iamErr
	}
	if len(keys) == 0 {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("at least one TagKeys entry is required")}
	}
	for _, ident := range s3cfg.Identities {
		if ident.Name != userName {
			continue
		}
		if len(ident.Tags) == 0 {
			return resp, nil
		}
		toRemove := make(map[string]bool, len(keys))
		for _, k := range keys {
			toRemove[k] = true
		}
		filtered := make([]*iam_pb.UserTag, 0, len(ident.Tags))
		for _, t := range ident.Tags {
			if toRemove[t.Key] {
				continue
			}
			filtered = append(filtered, t)
		}
		ident.Tags = filtered
		return resp, nil
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// userTags converts stored tags to the element of a response.
func userTags(stored []*iam_pb.UserTag) []*iamTag {
	tags := make([]*iamTag, 0, len(stored))
	for _, t := range stored {
		tags = append(tags, &iamTag{Key: t.Key, Value: t.Value})
	}
	return tags
}

// sortedTags is userTags for the actions that list tags, which AWS documents as sorted
// by key. GetUser and GetRole return them as they were added.
func sortedTags(stored []*iam_pb.UserTag) []*iamTag {
	tags := userTags(stored)
	slices.SortFunc(tags, func(a, b *iamTag) int { return strings.Compare(a.Key, b.Key) })
	return tags
}

// ListUserTags returns the tags attached to an IAM user.
// https://docs.aws.amazon.com/IAM/latest/APIReference/API_ListUserTags.html
// Pagination is not implemented: tag counts are bounded by MaxUserTags so the
// full set always fits in a single response.
func (e *EmbeddedIamApi) ListUserTags(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamListUserTagsResponse, *iamError) {
	resp := &iamListUserTagsResponse{}
	userName := values.Get("UserName")
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}
	for _, ident := range s3cfg.Identities {
		if ident.Name != userName {
			continue
		}
		resp.ListUserTagsResult.Tags = sortedTags(ident.Tags)
		resp.ListUserTagsResult.IsTruncated = false
		return resp, nil
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// AttachUserPolicy attaches a managed policy to a user.
func (e *EmbeddedIamApi) AttachUserPolicy(ctx context.Context, values url.Values) (*iamAttachUserPolicyResponse, *iamError) {
	resp := &iamAttachUserPolicyResponse{}

	userName := values.Get("UserName")
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}

	policyArn := values.Get("PolicyArn")
	policyName, err := iamPolicyNameFromArn(policyArn)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}

	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}

	policy, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if policy == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}

	attachedPolicies, err := e.credentialManager.ListAttachedUserPolicies(ctx, userName)
	if err != nil {
		if errors.Is(err, credential.ErrUserNotFound) {
			return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
		}
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	for _, attached := range attachedPolicies {
		if attached == policyName {
			return resp, nil
		}
	}
	if len(attachedPolicies) >= MaxManagedPoliciesPerUser {
		return resp, &iamError{
			Code:  iam.ErrCodeLimitExceededException,
			Error: fmt.Errorf("cannot attach more than %d managed policies to user %s", MaxManagedPoliciesPerUser, userName),
		}
	}

	if err := e.credentialManager.AttachUserPolicy(ctx, userName, policyName); err != nil {
		if errors.Is(err, credential.ErrUserNotFound) {
			return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
		}
		if errors.Is(err, credential.ErrPolicyNotFound) {
			return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
		}
		if errors.Is(err, credential.ErrPolicyAlreadyAttached) {
			// AWS IAM is idempotent for AttachUserPolicy
			return resp, nil
		}
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	// Best-effort refresh: log any failures but don't fail the API call since the mutation succeeded
	if err := e.refreshIAMConfiguration(); err != nil {
		glog.Warningf("Failed to refresh IAM configuration after attaching policy %s to user %s: %v", policyName, userName, err)
	}

	return resp, nil
}

// DetachUserPolicy detaches a managed policy from a user.
func (e *EmbeddedIamApi) DetachUserPolicy(ctx context.Context, values url.Values) (*iamDetachUserPolicyResponse, *iamError) {
	resp := &iamDetachUserPolicyResponse{}

	userName := values.Get("UserName")
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}

	policyArn := values.Get("PolicyArn")
	policyName, err := iamPolicyNameFromArn(policyArn)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}

	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}

	policy, err := e.credentialManager.GetPolicy(ctx, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if policy == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}

	if err := e.credentialManager.DetachUserPolicy(ctx, userName, policyName); err != nil {
		if errors.Is(err, credential.ErrUserNotFound) {
			return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
		}
		if errors.Is(err, credential.ErrPolicyNotAttached) {
			return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not attached to user %s", policyName, userName)}
		}
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	// Best-effort refresh: log any failures but don't fail the API call since the mutation succeeded
	if err := e.refreshIAMConfiguration(); err != nil {
		glog.Warningf("Failed to refresh IAM configuration after detaching policy %s from user %s: %v", policyName, userName, err)
	}

	return resp, nil
}

// ListAttachedUserPolicies lists managed policies attached to a user.
func (e *EmbeddedIamApi) ListAttachedUserPolicies(ctx context.Context, values url.Values) (*iamListAttachedUserPoliciesResponse, *iamError) {
	resp := &iamListAttachedUserPoliciesResponse{}

	userName := values.Get("UserName")
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}

	maxItems := 0
	if maxItemsStr := values.Get("MaxItems"); maxItemsStr != "" {
		parsedMaxItems, err := strconv.Atoi(maxItemsStr)
		if err != nil || parsedMaxItems <= 0 {
			return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("MaxItems must be a positive integer")}
		}
		maxItems = parsedMaxItems
	}
	marker := values.Get("Marker")

	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}

	policyNames, err := e.credentialManager.ListAttachedUserPolicies(ctx, userName)
	if err != nil {
		if errors.Is(err, credential.ErrUserNotFound) {
			return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
		}
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}

	if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
		return resp, nil
	}

	var attachedPolicies []*iam.AttachedPolicy
	for _, attachedPolicyName := range policyNames {
		policyNameCopy := attachedPolicyName
		policyArn := iamPolicyArn(attachedPolicyName)
		policyArnCopy := policyArn
		attachedPolicies = append(attachedPolicies, &iam.AttachedPolicy{
			PolicyName: &policyNameCopy,
			PolicyArn:  &policyArnCopy,
		})
	}

	start := 0
	markerFound := false
	if marker != "" {
		for i, p := range attachedPolicies {
			if p.PolicyName != nil && *p.PolicyName == marker {
				start = i + 1
				markerFound = true
				break
			}
		}
		if !markerFound && len(attachedPolicies) > 0 {
			return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("marker %s not found", marker)}
		}
	}
	if start > 0 && start < len(attachedPolicies) {
		attachedPolicies = attachedPolicies[start:]
	} else if start >= len(attachedPolicies) {
		attachedPolicies = nil
	}

	if maxItems > 0 && len(attachedPolicies) > maxItems {
		resp.ListAttachedUserPoliciesResult.AttachedPolicies = attachedPolicies[:maxItems]
		resp.ListAttachedUserPoliciesResult.IsTruncated = true
		if name := resp.ListAttachedUserPoliciesResult.AttachedPolicies[maxItems-1].PolicyName; name != nil {
			resp.ListAttachedUserPoliciesResult.Marker = *name
		}
		return resp, nil
	}

	resp.ListAttachedUserPoliciesResult.AttachedPolicies = attachedPolicies
	resp.ListAttachedUserPoliciesResult.IsTruncated = false
	return resp, nil
}

// SetUserStatus enables or disables a user without deleting them.
// This is a SeaweedFS extension for temporary user suspension, offboarding, etc.
// When a user is disabled, all API requests using their credentials will return AccessDenied.
func (e *EmbeddedIamApi) SetUserStatus(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamSetUserStatusResponse, *iamError) {
	resp := &iamSetUserStatusResponse{}
	userName := values.Get("UserName")
	status := values.Get("Status")

	// Validate UserName
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}

	// Validate Status - must be "Active" or "Inactive"
	if err := iamValidateStatus(status); err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}

	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			// Set disabled based on status: Active = not disabled, Inactive = disabled
			ident.Disabled = (status == iamAccessKeyStatusInactive)
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// UpdateAccessKey updates the status of an access key (Active or Inactive).
// This allows key rotation workflows where old keys are deactivated before deletion.
func (e *EmbeddedIamApi) UpdateAccessKey(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamUpdateAccessKeyResponse, *iamError) {
	resp := &iamUpdateAccessKeyResponse{}
	userName := values.Get("UserName")
	accessKeyId := values.Get("AccessKeyId")
	status := values.Get("Status")

	// Validate required parameters
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}
	if accessKeyId == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("AccessKeyId is required")}
	}
	if err := iamValidateStatus(status); err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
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
		// User found but access key not found
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("the access key with id %s for user %s cannot be found", accessKeyId, userName)}
	}

	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, userName)}
}

// findIdentityByName is a helper function to find an identity by name.
// Returns the identity or nil if not found.
func findIdentityByName(s3cfg *iam_pb.S3ApiConfiguration, name string) *iam_pb.Identity {
	for _, ident := range s3cfg.Identities {
		if ident.Name == name {
			return ident
		}
	}
	return nil
}

// CreateServiceAccount creates a new service account for a user.
func (e *EmbeddedIamApi) CreateServiceAccount(s3cfg *iam_pb.S3ApiConfiguration, values url.Values, createdBy string) (*iamCreateServiceAccountResponse, *iamError) {
	resp := &iamCreateServiceAccountResponse{}
	parentUser := values.Get("ParentUser")
	description := values.Get("Description")
	expirationStr := values.Get("Expiration") // Unix timestamp as string

	if parentUser == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("ParentUser is required")}
	}

	// Validate description length
	if len(description) > MaxDescriptionLength {
		return resp, &iamError{
			Code:  iam.ErrCodeInvalidInputException,
			Error: fmt.Errorf("description exceeds maximum length of %d characters", MaxDescriptionLength),
		}
	}

	// Verify parent user exists
	parentIdent := findIdentityByName(s3cfg, parentUser)
	if parentIdent == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf(iamUserDoesNotExist, parentUser)}
	}

	// Check service account limit per user
	if len(parentIdent.ServiceAccountIds) >= MaxServiceAccountsPerUser {
		return resp, &iamError{
			Code: iam.ErrCodeLimitExceededException,
			Error: fmt.Errorf("user %s has reached the maximum limit of %d service accounts",
				parentUser, MaxServiceAccountsPerUser),
		}
	}

	// Generate a unique service account ID in the format required by
	// credential.ValidateServiceAccountId: sa:<parent>:<uuid>. 16 bytes of
	// randomness (hex-encoded) matches the shell command's generator.
	var idBytes [16]byte
	if _, err := rand.Read(idBytes[:]); err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to generate ID: %w", err)}
	}
	saId := fmt.Sprintf("%s:%s:%s", ServiceAccountIDPrefix, parentUser, hex.EncodeToString(idBytes[:]))

	// Fail closed if the generated ID wouldn't pass the persistence-layer
	// validator — better a 400 here than an opaque 500 at save time. This
	// guards against parent-user values that slipped past earlier
	// validation (e.g., containing `:` or whitespace).
	if err := credential.ValidateServiceAccountId(saId); err != nil {
		return resp, &iamError{
			Code:  iam.ErrCodeInvalidInputException,
			Error: fmt.Errorf("generated invalid service account ID %q: %w", saId, err),
		}
	}

	// Generate access key ID with correct length (20 chars total including prefix)
	// AWS access keys are always 20 characters: 4-char prefix (ABIA) + 16 random chars
	accessKeyId, err := iamStringWithCharset(AccessKeyLength-len(ServiceAccountKeyPrefix), iamCharsetUpper)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to generate access key: %w", err)}
	}
	accessKeyId = ServiceAccountKeyPrefix + accessKeyId

	secretAccessKey, err := iamStringWithCharset(SecretKeyLength, iamCharset)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to generate secret key: %w", err)}
	}

	// Parse expiration if provided
	var expiration int64
	if expirationStr != "" {
		var err error
		expiration, err = strconv.ParseInt(expirationStr, 10, 64)
		if err != nil {
			return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("invalid expiration format: %w", err)}
		}
		if expiration > 0 && expiration < time.Now().Unix() {
			return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("expiration must be in the future")}
		}
	}

	now := time.Now()

	// Without actions of its own, the key may do what its parent may.
	sa := &iam_pb.ServiceAccount{
		Id:          saId,
		ParentUser:  parentUser,
		Description: description,
		Credential: &iam_pb.Credential{
			AccessKey: accessKeyId,
			SecretKey: secretAccessKey,
			Status:    iamAccessKeyStatusActive,
		},
		Expiration: expiration,
		Disabled:   false,
		CreatedAt:  now.Unix(),
		CreatedBy:  createdBy,
	}

	s3cfg.ServiceAccounts = append(s3cfg.ServiceAccounts, sa)
	parentIdent.ServiceAccountIds = append(parentIdent.ServiceAccountIds, saId)

	// Build response
	resp.CreateServiceAccountResult.ServiceAccount = iamServiceAccountInfo{
		ServiceAccountId: saId,
		ParentUser:       parentUser,
		Description:      description,
		AccessKeyId:      accessKeyId,
		SecretAccessKey:  &secretAccessKey,
		Status:           iamAccessKeyStatusActive,
		CreateDate:       now.Format(time.RFC3339),
	}
	if expiration > 0 {
		expStr := time.Unix(expiration, 0).Format(time.RFC3339)
		resp.CreateServiceAccountResult.ServiceAccount.Expiration = &expStr
	}

	return resp, nil
}

// DeleteServiceAccount deletes a service account.
func (e *EmbeddedIamApi) DeleteServiceAccount(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamDeleteServiceAccountResponse, *iamError) {
	resp := &iamDeleteServiceAccountResponse{}
	saId := values.Get("ServiceAccountId")

	if saId == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("ServiceAccountId is required")}
	}

	// Find and remove the service account
	for i, sa := range s3cfg.ServiceAccounts {
		if sa.Id == saId {
			// Remove from parent's list
			if parentIdent := findIdentityByName(s3cfg, sa.ParentUser); parentIdent != nil {
				// Remove service account ID from parent's list using filter pattern
				// This avoids mutating the slice during iteration
				filtered := parentIdent.ServiceAccountIds[:0]
				for _, id := range parentIdent.ServiceAccountIds {
					if id != saId {
						filtered = append(filtered, id)
					}
				}
				parentIdent.ServiceAccountIds = filtered
			}
			// Remove service account
			s3cfg.ServiceAccounts = append(s3cfg.ServiceAccounts[:i], s3cfg.ServiceAccounts[i+1:]...)
			return resp, nil
		}
	}

	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("service account %s not found", saId)}
}

// ListServiceAccounts lists service accounts, optionally filtered by parent user.
func (e *EmbeddedIamApi) ListServiceAccounts(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) *iamListServiceAccountsResponse {
	resp := &iamListServiceAccountsResponse{}
	parentUser := values.Get("ParentUser") // Optional filter

	for _, sa := range s3cfg.ServiceAccounts {
		if parentUser != "" && sa.ParentUser != parentUser {
			continue
		}
		if sa.Credential == nil {
			glog.Warningf("Service account %s has nil credential, skipping", sa.Id)
			continue
		}
		status := iamAccessKeyStatusActive
		if sa.Disabled {
			status = iamAccessKeyStatusInactive
		}
		info := &iamServiceAccountInfo{
			ServiceAccountId: sa.Id,
			ParentUser:       sa.ParentUser,
			Description:      sa.Description,
			AccessKeyId:      sa.Credential.AccessKey,
			Status:           status,
			CreateDate:       time.Unix(sa.CreatedAt, 0).Format(time.RFC3339),
		}
		if sa.Expiration > 0 {
			expStr := time.Unix(sa.Expiration, 0).Format(time.RFC3339)
			info.Expiration = &expStr
		}
		resp.ListServiceAccountsResult.ServiceAccounts = append(resp.ListServiceAccountsResult.ServiceAccounts, info)
	}

	return resp
}

// GetServiceAccount retrieves a service account by ID.
func (e *EmbeddedIamApi) GetServiceAccount(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamGetServiceAccountResponse, *iamError) {
	resp := &iamGetServiceAccountResponse{}
	saId := values.Get("ServiceAccountId")

	if saId == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("ServiceAccountId is required")}
	}

	for _, sa := range s3cfg.ServiceAccounts {
		if sa.Id == saId {
			if sa.Credential == nil {
				return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("service account %s has no credentials", saId)}
			}
			status := iamAccessKeyStatusActive
			if sa.Disabled {
				status = iamAccessKeyStatusInactive
			}
			resp.GetServiceAccountResult.ServiceAccount = iamServiceAccountInfo{
				ServiceAccountId: sa.Id,
				ParentUser:       sa.ParentUser,
				Description:      sa.Description,
				AccessKeyId:      sa.Credential.AccessKey,
				Status:           status,
				CreateDate:       time.Unix(sa.CreatedAt, 0).Format(time.RFC3339),
			}
			if sa.Expiration > 0 {
				expStr := time.Unix(sa.Expiration, 0).Format(time.RFC3339)
				resp.GetServiceAccountResult.ServiceAccount.Expiration = &expStr
			}
			return resp, nil
		}
	}

	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("service account %s not found", saId)}
}

// UpdateServiceAccount updates a service account's status, description, or expiration.
func (e *EmbeddedIamApi) UpdateServiceAccount(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamUpdateServiceAccountResponse, *iamError) {
	resp := &iamUpdateServiceAccountResponse{}
	saId := values.Get("ServiceAccountId")
	newStatus := values.Get("Status")
	newDescription := values.Get("Description")
	newExpirationStr := values.Get("Expiration")

	if saId == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("ServiceAccountId is required")}
	}

	for _, sa := range s3cfg.ServiceAccounts {
		if sa.Id == saId {
			// Update status if provided
			if newStatus != "" {
				if err := iamValidateStatus(newStatus); err != nil {
					return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
				}
				sa.Disabled = (newStatus == iamAccessKeyStatusInactive)
			}
			// Update description if provided (check for key existence to allow clearing)
			if _, hasDescription := values["Description"]; hasDescription {
				if len(newDescription) > MaxDescriptionLength {
					return resp, &iamError{
						Code:  iam.ErrCodeInvalidInputException,
						Error: fmt.Errorf("description exceeds maximum length of %d characters", MaxDescriptionLength),
					}
				}
				sa.Description = newDescription
			}
			// Update expiration if provided (check for key existence to allow clearing to 0)
			if _, hasExpiration := values["Expiration"]; hasExpiration {
				if newExpirationStr != "" {
					newExpiration, err := strconv.ParseInt(newExpirationStr, 10, 64)
					if err != nil {
						return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("invalid expiration format: %w", err)}
					}
					// Validate expiration value
					if newExpiration < 0 {
						return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("expiration must not be negative")}
					}
					if newExpiration > 0 && newExpiration < time.Now().Unix() {
						return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("expiration must be in the future")}
					}
					// 0 is explicitly allowed to clear expiration
					sa.Expiration = newExpiration
				} else {
					// Empty string means clear expiration (set to 0 = no expiration)
					sa.Expiration = 0
				}
			}
			return resp, nil
		}
	}

	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("service account %s not found", saId)}
}

// Group Management Handlers

func (e *EmbeddedIamApi) CreateGroup(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamCreateGroupResponse, *iamError) {
	resp := &iamCreateGroupResponse{}
	groupName := values.Get("GroupName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	for _, g := range s3cfg.Groups {
		if g.Name == groupName {
			return resp, &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("group %s already exists", groupName)}
		}
	}
	s3cfg.Groups = append(s3cfg.Groups, &iam_pb.Group{Name: groupName})
	resp.CreateGroupResult.Group = iamlib.NewGroup(groupName)
	return resp, nil
}

func (e *EmbeddedIamApi) DeleteGroup(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamDeleteGroupResponse, *iamError) {
	resp := &iamDeleteGroupResponse{}
	groupName := values.Get("GroupName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	for i, g := range s3cfg.Groups {
		if g.Name == groupName {
			if len(g.Members) > 0 {
				return resp, &iamError{Code: iam.ErrCodeDeleteConflictException, Error: fmt.Errorf("cannot delete group %s: group has %d member(s). Remove all members first", groupName, len(g.Members))}
			}
			if len(g.PolicyNames) > 0 {
				return resp, &iamError{Code: iam.ErrCodeDeleteConflictException, Error: fmt.Errorf("cannot delete group %s: group has %d attached policy(ies). Detach all policies first", groupName, len(g.PolicyNames))}
			}
			if e.credentialManager != nil {
				inline, err := e.credentialManager.ListGroupInlinePolicies(context.Background(), groupName)
				if err != nil {
					return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
				}
				if len(inline) > 0 {
					return resp, &iamError{Code: iam.ErrCodeDeleteConflictException, Error: fmt.Errorf("cannot delete group %s: group has %d inline policy(ies). Delete all inline policies first", groupName, len(inline))}
				}
			}
			s3cfg.Groups = append(s3cfg.Groups[:i], s3cfg.Groups[i+1:]...)
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
}

func (e *EmbeddedIamApi) UpdateGroup(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamUpdateGroupResponse, *iamError) {
	resp := &iamUpdateGroupResponse{}
	groupName := values.Get("GroupName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	for _, g := range s3cfg.Groups {
		if g.Name == groupName {
			disabled := values.Get("Disabled")
			if disabled != "" && disabled != "true" && disabled != "false" {
				return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("Disabled must be 'true' or 'false'")}
			}
			newName := values.Get("NewGroupName")
			rename := newName != "" && newName != g.Name
			if rename {
				if err := credential.ValidateUserOrGroupName(newName); err != nil {
					return resp, &iamError{Code: "ValidationError", Error: err}
				}
				for _, other := range s3cfg.Groups {
					if other.Name == newName {
						return resp, &iamError{Code: iam.ErrCodeEntityAlreadyExistsException, Error: fmt.Errorf("group %s already exists", newName)}
					}
				}
			}
			if disabled != "" {
				g.Disabled = disabled == "true"
			}
			if rename {
				g.Name = newName
			}
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
}

func (e *EmbeddedIamApi) GetGroup(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamGetGroupResponse, *iamError) {
	resp := &iamGetGroupResponse{}
	groupName := values.Get("GroupName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	for _, g := range s3cfg.Groups {
		if g.Name == groupName {
			resp.GetGroupResult.Group = iamlib.NewGroup(g.Name)
			for _, member := range g.Members {
				user := iamlib.NewUser(member)
				resp.GetGroupResult.Users = append(resp.GetGroupResult.Users, &user)
			}
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
}

func (e *EmbeddedIamApi) ListGroups(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) *iamListGroupsResponse {
	resp := &iamListGroupsResponse{}
	if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
		return resp
	}
	for _, g := range s3cfg.Groups {
		group := iamlib.NewGroup(g.Name)
		resp.ListGroupsResult.Groups = append(resp.ListGroupsResult.Groups, &group)
	}
	return resp
}

func (e *EmbeddedIamApi) AddUserToGroup(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamAddUserToGroupResponse, *iamError) {
	resp := &iamAddUserToGroupResponse{}
	groupName := values.Get("GroupName")
	userName := values.Get("UserName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}
	// Verify user exists
	userFound := false
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			userFound = true
			break
		}
	}
	if !userFound {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("user %s does not exist", userName)}
	}
	for _, g := range s3cfg.Groups {
		if g.Name == groupName {
			// Check if already a member (idempotent)
			for _, m := range g.Members {
				if m == userName {
					return resp, nil
				}
			}
			g.Members = append(g.Members, userName)
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
}

func (e *EmbeddedIamApi) RemoveUserFromGroup(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamRemoveUserFromGroupResponse, *iamError) {
	resp := &iamRemoveUserFromGroupResponse{}
	groupName := values.Get("GroupName")
	userName := values.Get("UserName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}
	for _, g := range s3cfg.Groups {
		if g.Name == groupName {
			for i, m := range g.Members {
				if m == userName {
					g.Members = append(g.Members[:i], g.Members[i+1:]...)
					return resp, nil
				}
			}
			return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("user %s is not a member of group %s", userName, groupName)}
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
}

func (e *EmbeddedIamApi) AttachGroupPolicy(ctx context.Context, s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamAttachGroupPolicyResponse, *iamError) {
	resp := &iamAttachGroupPolicyResponse{}
	groupName := values.Get("GroupName")
	policyArn := values.Get("PolicyArn")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	policyName, err := iamPolicyNameFromArn(policyArn)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	// Verify policy exists via credential manager
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not available to validate policy %s", policyName)}
	}
	policy, pErr := e.credentialManager.GetPolicy(ctx, policyName)
	if pErr != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("failed to look up policy %s: %w", policyName, pErr)}
	}
	if policy == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found", policyName)}
	}
	for _, g := range s3cfg.Groups {
		if g.Name == groupName {
			// Check if already attached (idempotent)
			for _, p := range g.PolicyNames {
				if p == policyName {
					return resp, nil
				}
			}
			g.PolicyNames = append(g.PolicyNames, policyName)
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
}

func (e *EmbeddedIamApi) DetachGroupPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamDetachGroupPolicyResponse, *iamError) {
	resp := &iamDetachGroupPolicyResponse{}
	groupName := values.Get("GroupName")
	policyArn := values.Get("PolicyArn")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	policyName, err := iamPolicyNameFromArn(policyArn)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	for _, g := range s3cfg.Groups {
		if g.Name == groupName {
			for i, p := range g.PolicyNames {
				if p == policyName {
					g.PolicyNames = append(g.PolicyNames[:i], g.PolicyNames[i+1:]...)
					return resp, nil
				}
			}
			return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s is not attached to group %s", policyName, groupName)}
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
}

func (e *EmbeddedIamApi) ListAttachedGroupPolicies(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamListAttachedGroupPoliciesResponse, *iamError) {
	resp := &iamListAttachedGroupPoliciesResponse{}
	groupName := values.Get("GroupName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	for _, g := range s3cfg.Groups {
		if g.Name == groupName {
			if !iamlib.ListsRootPath(values.Get("PathPrefix")) {
				return resp, nil
			}
			for _, policyName := range g.PolicyNames {
				pn := policyName
				policyArn := fmt.Sprintf("arn:aws:iam:::policy/%s", policyName)
				resp.ListAttachedGroupPoliciesResult.AttachedPolicies = append(resp.ListAttachedGroupPoliciesResult.AttachedPolicies, &iam.AttachedPolicy{
					PolicyName: &pn,
					PolicyArn:  &policyArn,
				})
			}
			return resp, nil
		}
	}
	return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
}

func (e *EmbeddedIamApi) ListGroupsForUser(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamListGroupsForUserResponse, *iamError) {
	resp := &iamListGroupsForUserResponse{}
	userName := values.Get("UserName")
	if userName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("UserName is required")}
	}
	// Verify user exists
	userFound := false
	for _, ident := range s3cfg.Identities {
		if ident.Name == userName {
			userFound = true
			break
		}
	}
	if !userFound {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("user %s does not exist", userName)}
	}
	// Build from s3cfg.Groups for consistency with freshly loaded config
	for _, g := range s3cfg.Groups {
		for _, m := range g.Members {
			if m == userName {
				group := iamlib.NewGroup(g.Name)
				resp.ListGroupsForUserResult.Groups = append(resp.ListGroupsForUserResult.Groups, &group)
				break
			}
		}
	}
	return resp, nil
}

// groupExists returns true if a group of the given name is present in the
// supplied S3 IAM configuration.
func groupExists(s3cfg *iam_pb.S3ApiConfiguration, groupName string) bool {
	for _, g := range s3cfg.Groups {
		if g.Name == groupName {
			return true
		}
	}
	return false
}

// PutGroupPolicy attaches an inline policy to a group. The document (including
// any Condition block) is persisted via the credential store and registered
// in the IAM policy engine via hydrateRuntimePolicies on the next reload.
func (e *EmbeddedIamApi) PutGroupPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamPutGroupPolicyResponse, *iamError) {
	resp := &iamPutGroupPolicyResponse{}
	groupName := values.Get("GroupName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	policyName := values.Get("PolicyName")
	if policyName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("PolicyName is required")}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	policyDocumentString := values.Get("PolicyDocument")
	policyDocument, err := e.GetPolicyDocument(&policyDocumentString)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeMalformedPolicyDocumentException, Error: err}
	}
	if !groupExists(s3cfg, groupName) {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
	}
	if err := e.credentialManager.PutGroupInlinePolicy(context.Background(), groupName, policyName, policyDocument); err != nil {
		return resp, &iamError{Code: inlinePolicyErrCode(err), Error: err}
	}
	// DoActions reloads the IAM configuration for PutGroupPolicy, so the
	// engine registration via hydrateRuntimePolicies happens there. No
	// internal refresh is needed.
	return resp, nil
}

// GetGroupPolicy returns the JSON document for an inline policy on a group.
func (e *EmbeddedIamApi) GetGroupPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamGetGroupPolicyResponse, *iamError) {
	resp := &iamGetGroupPolicyResponse{}
	groupName := values.Get("GroupName")
	policyName := values.Get("PolicyName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	if policyName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("PolicyName is required")}
	}
	if !groupExists(s3cfg, groupName) {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	doc, err := e.credentialManager.GetGroupInlinePolicy(context.Background(), groupName, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if doc == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found on group %s", policyName, groupName)}
	}
	docJSON, err := json.Marshal(doc)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	resp.GetGroupPolicyResult.GroupName = groupName
	resp.GetGroupPolicyResult.PolicyName = policyName
	resp.GetGroupPolicyResult.PolicyDocument = iamlib.PolicyDocumentText(docJSON)
	return resp, nil
}

// DeleteGroupPolicy removes an inline policy from a group.
func (e *EmbeddedIamApi) DeleteGroupPolicy(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamDeleteGroupPolicyResponse, *iamError) {
	resp := &iamDeleteGroupPolicyResponse{}
	groupName := values.Get("GroupName")
	policyName := values.Get("PolicyName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	if policyName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("PolicyName is required")}
	}
	if !groupExists(s3cfg, groupName) {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	doc, err := e.credentialManager.GetGroupInlinePolicy(context.Background(), groupName, policyName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	if doc == nil {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("policy %s not found on group %s", policyName, groupName)}
	}
	if err := e.credentialManager.DeleteGroupInlinePolicy(context.Background(), groupName, policyName); err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	// DoActions reloads the IAM configuration for DeleteGroupPolicy, so the
	// engine deregistration via hydrateRuntimePolicies happens there. No
	// internal refresh is needed.
	return resp, nil
}

// ListGroupPolicies returns the names of inline policies attached to a group.
func (e *EmbeddedIamApi) ListGroupPolicies(s3cfg *iam_pb.S3ApiConfiguration, values url.Values) (*iamListGroupPoliciesResponse, *iamError) {
	resp := &iamListGroupPoliciesResponse{}
	groupName := values.Get("GroupName")
	if groupName == "" {
		return resp, &iamError{Code: iam.ErrCodeInvalidInputException, Error: fmt.Errorf("GroupName is required")}
	}
	if !groupExists(s3cfg, groupName) {
		return resp, &iamError{Code: iam.ErrCodeNoSuchEntityException, Error: fmt.Errorf("group %s does not exist", groupName)}
	}
	if e.credentialManager == nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: fmt.Errorf("credential manager not configured")}
	}
	names, err := e.credentialManager.ListGroupInlinePolicies(context.Background(), groupName)
	if err != nil {
		return resp, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	resp.ListGroupPoliciesResult.PolicyNames = names
	resp.ListGroupPoliciesResult.IsTruncated = false
	return resp, nil
}

// handleImplicitUsername adds the name of the authenticated caller to values
// when 'UserName' is not specified, per AWS: "If you do not specify a user name,
// IAM determines the user name implicitly based on the Amazon Web Services
// access key ID signing the request." The name comes from the identity the
// authentication middleware verified, which the request context carries; the
// Authorization header itself is attacker-controlled and is never re-parsed.
func (e *EmbeddedIamApi) handleImplicitUsername(r *http.Request, values url.Values) {
	if values.Get("UserName") != "" {
		return
	}
	if name := s3_constants.GetIdentityNameFromContext(r); name != "" {
		values.Set("UserName", name)
	}
}

// iamSelfServiceActions are actions that users can perform on their own resources without admin rights,
// unless selfServiceRequiresGrant is set, in which case they need an iam:<Action> grant like any other.
var iamSelfServiceActions = map[string]bool{
	"CreateAccessKey": true,
	"DeleteAccessKey": true,
	"ListAccessKeys":  true,
	"GetUser":         true,
	"UpdateAccessKey": true,
}

// iamRequiresAdminForOthers returns true if the action requires admin rights when operating on other users.
func iamRequiresAdminForOthers(action string) bool {
	return iamSelfServiceActions[action]
}

// iamExtendsKeys returns true if the action makes an access key or a service account of a
// user, or can make one work again or for longer.
func iamExtendsKeys(action string) bool {
	switch action {
	case "CreateAccessKey", "UpdateAccessKey", "CreateServiceAccount", "UpdateServiceAccount":
		return true
	}
	return false
}

// iamActsOnCaller returns true if the action is about the caller when it names no user.
func iamActsOnCaller(action string) bool {
	return iamSelfServiceActions[action] || action == "ListUserPolicies"
}

// iamActsOnKeyOwner returns true if the action names an access key or a service
// account, and no user.
func iamActsOnKeyOwner(action string) bool {
	switch action {
	case "GetAccessKeyLastUsed", "GetServiceAccount", "UpdateServiceAccount", "DeleteServiceAccount":
		return true
	}
	return false
}

// iamKeyOwner returns the user that has the access key or the service account the
// request names, "" if there is none. The id of a service account does not tell: it
// keeps the name its parent had.
func iamKeyOwner(s3cfg *iam_pb.S3ApiConfiguration, action string, form url.Values) string {
	if action == "GetAccessKeyLastUsed" {
		if owner := iamlib.FindAccessKeyOwner(s3cfg, form.Get("AccessKeyId")); owner != nil {
			return owner.UserName()
		}
		return ""
	}
	for _, sa := range s3cfg.ServiceAccounts {
		if sa.Id == form.Get("ServiceAccountId") {
			return sa.ParentUser
		}
	}
	return ""
}

// iamAuthorizedOwner is the form field in which AuthorizeIamAction leaves the user
// that it authorized an action on a key for.
const iamAuthorizedOwner = "AuthorizedOwner"

// KeyOwnerChanged returns true if the access key or the service account the request
// names has another user in s3cfg than the one it was authorized for, as after a rename.
func KeyOwnerChanged(s3cfg *iam_pb.S3ApiConfiguration, action string, form url.Values) bool {
	if !iamActsOnKeyOwner(action) || !form.Has(iamAuthorizedOwner) {
		return false
	}
	owner := iamKeyOwner(s3cfg, action, form)
	return owner != "" && owner != form.Get(iamAuthorizedOwner)
}

// iamActionResources are the ARNs an action is authorized against, all of them: the
// user, group, role or policy it names, as in AWS, so that a policy can say which ones a
// grant or a denial is for (arn:aws:iam:::user/team-parent), and the name a rename
// gives. The account segment stays empty so existing arn:aws:iam:::* wildcard
// grants keep matching. An action that names none of them is authorized against the
// wildcard.
func iamActionResources(action, targetUserName string, form url.Values) []string {
	var kind string
	var names []string
	switch action {
	case "CreateUser", "GetUser", "UpdateUser", "DeleteUser", "SetUserStatus",
		"TagUser", "UntagUser", "ListUserTags",
		"CreateAccessKey", "UpdateAccessKey", "DeleteAccessKey", "ListAccessKeys",
		"PutUserPolicy", "GetUserPolicy", "DeleteUserPolicy", "ListUserPolicies",
		"AttachUserPolicy", "DetachUserPolicy", "ListAttachedUserPolicies",
		"ListGroupsForUser", "CreateServiceAccount", "ListServiceAccounts",
		"GetAccessKeyLastUsed", "GetServiceAccount", "UpdateServiceAccount", "DeleteServiceAccount":
		kind, names = "user/", []string{targetUserName}
		if action == "UpdateUser" {
			names = append(names, form.Get("NewUserName"))
		}
	case "CreateGroup", "GetGroup", "UpdateGroup", "DeleteGroup",
		"AddUserToGroup", "RemoveUserFromGroup",
		"PutGroupPolicy", "GetGroupPolicy", "DeleteGroupPolicy", "ListGroupPolicies",
		"AttachGroupPolicy", "DetachGroupPolicy", "ListAttachedGroupPolicies":
		kind, names = "group/", []string{form.Get("GroupName")}
		if action == "UpdateGroup" {
			names = append(names, form.Get("NewGroupName"))
		}
	case actionCreateRole, actionGetRole, actionDeleteRole, actionUpdateAssumeRolePolicy,
		actionUpdateRole, actionUpdateRoleDescription,
		actionAttachRolePolicy, actionDetachRolePolicy, actionListAttachedRolePolicies,
		actionPutRolePolicy, actionGetRolePolicy, actionDeleteRolePolicy, actionListRolePolicies,
		actionTagRole, actionUntagRole, actionListRoleTags, actionListInstanceProfilesForRole:
		kind, names = "role/", []string{strings.TrimSpace(form.Get("RoleName"))} // as requireRole takes it
	case "CreatePolicy":
		kind, names = "policy/", []string{form.Get("PolicyName")}
	case "GetPolicy", "DeletePolicy", "ListEntitiesForPolicy",
		"CreatePolicyVersion", "GetPolicyVersion", "DeletePolicyVersion", "ListPolicyVersions",
		"TagPolicy", "UntagPolicy", "ListPolicyTags":
		// weed iam goes by the whole name after policy/, the S3 gateway leaves
		// out a path before it
		_, name, _ := strings.Cut(form.Get("PolicyArn"), ":policy/")
		withoutPath, _ := iamPolicyNameFromArn(form.Get("PolicyArn"))
		kind, names = "policy/", []string{name, withoutPath}
	}
	var resources []string
	for _, name := range names {
		if name != "" {
			resources = append(resources, "arn:aws:iam:::"+kind+name)
		}
	}
	if len(resources) == 0 {
		return []string{"arn:aws:iam:::*"}
	}
	return slices.Compact(resources)
}

func iamRequestNamesTags(values url.Values) bool {
	for name := range values {
		if strings.HasPrefix(name, "Tags.member.") {
			return true
		}
	}
	return false
}

// withIamRequestTagConditions evaluates a request with the aws:RequestTag/<key>
// and aws:TagKeys condition values of the tags its action writes or removes.
func withIamRequestTagConditions(r *http.Request, action string) *http.Request {
	var tags []*iam_pb.UserTag
	var tagKeys []string
	switch action {
	case "CreateUser", "TagUser", actionCreateRole, actionTagRole, "CreatePolicy", "TagPolicy":
		tags, _ = parseTagListParams(r.PostForm)
	case "UntagUser", actionUntagRole, "UntagPolicy":
		tagKeys, _ = parseTagKeysParams(r.PostForm)
	}
	if len(tags) == 0 && len(tagKeys) == 0 {
		return r
	}
	conditions := make(map[string][]string, len(tags)+1)
	for _, tag := range tags {
		conditions["aws:RequestTag/"+tag.Key] = []string{tag.Value}
		tagKeys = append(tagKeys, tag.Key)
	}
	conditions["aws:TagKeys"] = tagKeys
	return r.WithContext(context.WithValue(r.Context(), vectorIAMConditionsKey{}, conditions))
}

// iamTargetUserName returns the request's target identity for authorization.
// Most IAM actions target UserName; CreateServiceAccount and ListServiceAccounts
// target ParentUser.
// Both IAM dispatch surfaces (AuthIamManagement and UnifiedPostHandler) use
// this so the authorized target and the acted-on target cannot differ.
func iamTargetUserName(action string, r *http.Request) string {
	if action == "CreateServiceAccount" || action == "ListServiceAccounts" {
		return r.PostForm.Get("ParentUser")
	}
	return r.PostForm.Get("UserName")
}

// AuthorizeIamAction authorizes an IAM management action for identity, with
// targetUserName taken from the request's target parameter (UserName, or
// ParentUser for CreateServiceAccount and ListServiceAccounts). An action on an
// access key or a service account is for the user that has it.
//
// IAM management is not part of the S3 data plane, so the grant is checked as
// iam:<Action>. A coarse S3 action would instead be matched by an ordinary
// data-plane policy, which says nothing about administering the credential
// store.
//
// By default users signing with their own keys may run self-service actions
// against their own identity without any IAM grant, unless a policy explicitly
// denies it. With selfServiceRequiresGrant set they need the
// iam:<Action> grant as AWS requires, authorized against the target user's
// ARN (the caller's own when UserName is empty), so a policy can confine it
// to the caller's own keys. Session callers always need that grant.
//
// A form in a body that the signature does not cover is refused, as STS does.
func (iam *IdentityAccessManagement) AuthorizeIamAction(r *http.Request, identity *Identity, action, targetUserName string) s3err.ErrorCode {
	// The anonymous identity has no user of its own, so every self-service
	// action it names would run against someone else's.
	if identity == nil || identity.Disabled || identity.Name == s3_constants.AccountAnonymousId {
		return s3err.ErrAccessDenied
	}
	if len(r.PostForm) > 0 && s3_constants.IsBodyUnsigned(r.Context()) {
		glog.V(2).Infof("reject IAM %s of %s: the signature does not cover the request body", action, identity.Name)
		return s3err.ErrAccessDenied
	}
	r = withIamRequestTagConditions(r, action)
	// AWS also requires iam:TagUser to create a user with tags, iam:TagRole for a role, and
	// iam:TagPolicy for a policy.
	if tagAction := map[string]string{"CreateUser": "TagUser", actionCreateRole: actionTagRole, "CreatePolicy": "TagPolicy"}[action]; tagAction != "" && iamRequestNamesTags(r.PostForm) {
		tagging := r
		if action == "CreatePolicy" {
			// The tags are for the new policy, whatever else the request names.
			tagging = r.Clone(r.Context())
			tagging.PostForm.Set("PolicyArn", iamPolicyArn(r.PostForm.Get("PolicyName")))
		}
		if errCode := iam.AuthorizeIamAction(tagging, identity, tagAction, targetUserName); errCode != s3err.ErrNone {
			return errCode
		}
	}
	if targetUserName == "" && iamActsOnCaller(action) {
		targetUserName = identity.Name
	}
	if iamActsOnKeyOwner(action) {
		targetUserName = ""
		if iam.credentialManager != nil {
			s3cfg, err := iam.credentialManager.LoadConfiguration(r.Context())
			if err != nil {
				glog.Errorf("%s: find the user: %v", action, err)
				return s3err.ErrInternalError
			}
			targetUserName = iamKeyOwner(s3cfg, action, r.PostForm)
			r.PostForm.Set(iamAuthorizedOwner, targetUserName)
		}
	}
	for _, resource := range iamActionResources(action, targetUserName, r.PostForm) {
		if errCode := iam.authorizeIamActionOn(r, identity, action, targetUserName, resource); errCode != s3err.ErrNone {
			return errCode
		}
	}
	return s3err.ErrNone
}

// authorizeIamRequest is AuthorizeIamAction for the caller and the action of r, whose form is
// parsed. If access changes before the action is carried out, RevokedCallerError decides again.
func (iam *IdentityAccessManagement) authorizeIamRequest(r *http.Request) (*http.Request, s3err.ErrorCode) {
	since := iam.inFlightGeneration()
	action := r.Form.Get("Action")
	// UserName comes from the body only, the same place the handlers read it
	// from, so the authorized target and the acted-on target cannot differ.
	target := iamTargetUserName(action, r)
	authorize := func() s3err.ErrorCode {
		r := r.WithContext(s3_constants.WithOneIdentity(r.Context()))
		identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
		return iam.AuthorizeIamAction(r, identity, action, target)
	}
	if errCode := authorize(); errCode != s3err.ErrNone {
		return r, errCode
	}
	// The action can be a change to the caller itself.
	if !iam.untrackInFlight(r) {
		return r, s3err.ErrAccessDenied
	}
	ctx := context.WithValue(r.Context(), iamActionAgainKey{}, func() s3err.ErrorCode {
		if iam.inFlightGeneration() == since {
			return s3err.ErrNone
		}
		return authorize()
	})
	// No look-up from here on: the action holds locks of the credential store.
	return r.WithContext(s3_constants.SetIdentityInContext(ctx, s3_constants.GetIdentityFromContext(r))), s3err.ErrNone
}

// authorizeIamActionOn is AuthorizeIamAction for one resource.
func (iam *IdentityAccessManagement) authorizeIamActionOn(r *http.Request, identity *Identity, action, targetUserName, resource string) s3err.ErrorCode {
	if !identity.allowsPermissionBoundary(r, Action("iam:"+action), resource, "") {
		return s3err.ErrAccessDenied
	}
	// The key of a service account can expire, and the keys of its user do not: it
	// makes or extends one for its user only if it may for every user.
	ofServiceAccount := targetUserName != "" && targetUserName == iam.serviceAccountUser(identity)
	if ofServiceAccount && iamExtendsKeys(action) {
		if errCode := iam.verifyActionBeyondS3(r, identity, Action("iam:"+action), "arn:aws:iam:::user/*"); errCode != s3err.ErrNone {
			return errCode
		}
	}
	// A session caller's name is a federated subject or session id, not the
	// local user of the same name. A service account only reads without a grant.
	if !iam.selfServiceRequiresGrant && iamRequiresAdminForOthers(action) &&
		(!ofServiceAccount || action == "GetUser" || action == "ListAccessKeys") &&
		!hasSessionToken(r) && targetUserName == identity.Name {
		return iam.explicitDenyByApplicablePolicies(r, identity, Action("iam:"+action), fmt.Sprintf("arn:aws:iam:::user/%s", identity.Name), "")
	}
	return iam.verifyActionBeyondS3(r, identity, Action("iam:"+action), resource)
}

// verifyActionBeyondS3 is VerifyActionPermission for an action of IAM or STS. An
// Admin action that stands for a policy with s3:* does not cover those.
func (iam *IdentityAccessManagement) verifyActionBeyondS3(r *http.Request, identity *Identity, action Action, resource string) s3err.ErrorCode {
	administers := func(admin *Identity) bool {
		return admin.isAdmin() && !iam.adminFromPolicy(admin) || iam.evaluateIAMPolicies(r, admin, action, resource, "")
	}
	if identity.isAdmin() {
		if administers(identity) {
			return s3err.ErrNone
		}
		return s3err.ErrAccessDenied
	}
	// A session an administrator assumed for itself administers no more than
	// that user does by now.
	if selfAssumed, _ := identity.Claims["is_admin"].(bool); selfAssumed {
		name, _ := identity.Claims["aws:username"].(string)
		if user := iam.lookupByIdentityName(name); user == nil || user.Disabled || !administers(user) {
			return s3err.ErrAccessDenied
		}
	}
	return iam.VerifyActionPermission(r, identity, action, resource, "")
}

// AuthIamManagement authenticates an IAM management request and authorizes the
// action it carries. It is the entry point for both IAM API surfaces — the
// embedded one on the S3 port and the standalone `weed iam` server — so the two
// cannot drift apart.
func (iam *IdentityAccessManagement) AuthIamManagement(f http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// If auth is not enabled, allow all
		if !iam.isEnabled() {
			f(w, r)
			return
		}

		// Authenticate BEFORE parsing form.
		// ParseForm() reads and consumes the request body, but signature verification
		// needs to hash the body for IAM requests (service != "s3").
		// The streamHashRequestBody function in auth_signature_v4.go preserves the body
		// after reading it, so ParseForm() will work correctly after authentication.
		r, reqID := request_id.Ensure(r)
		r = s3_constants.EnsureIdentityHolder(r) // for the access key
		since := iam.inFlightGeneration()
		identity, errCode := iam.AuthSignatureOnly(r)
		if errCode != s3err.ErrNone {
			writeIamErrorResponse(w, r, reqID, &iamError{
				Code:  iamAuthErrorCode(errCode),
				Error: errors.New(s3err.GetAPIError(errCode).Description),
			})
			return
		}

		iam.abortWhenIdentityGone(func(w http.ResponseWriter, r *http.Request) {
			// Now parse form to get Action and UserName (body was preserved by auth)
			if err := r.ParseForm(); err != nil {
				writeIamErrorResponse(w, r, reqID, &iamError{Code: "InvalidInput", Error: err})
				return
			}

			r, errCode := iam.authorizeIamRequest(r)
			if errCode != s3err.ErrNone {
				writeIamErrorResponse(w, r, reqID, &iamError{
					Code:  iamAuthErrorCode(errCode),
					Error: errors.New(s3err.GetAPIError(errCode).Description),
				})
				return
			}

			f(w, r)
		}, identity, since)(w, r.WithContext(recordIdentityInContext(r, identity)))
	}
}

// AuthIam provides IAM-specific authentication that allows self-service operations.
// Users can manage their own access keys without admin rights, but need admin for operations on other users.
// The action parameter is accepted for interface compatibility with cb.Limit but is not used
// since IAM permission checking is done based on the IAM Action parameter in the request.
func (e *EmbeddedIamApi) AuthIam(f http.HandlerFunc, _ Action) http.HandlerFunc {
	return e.iam.AuthIamManagement(f)
}

// ExecuteAction executes an IAM action with the given values.
// If skipPersist is true, the changed S3ApiConfiguration is not saved to the
// persistent store. OIDC provider and role actions do not change that
// configuration: they write to the IAM manager's own stores, whichever the
// server was configured with, and skipPersist does not apply to them.
// reqID is set on the response; if empty, a new request ID is generated.
func (e *EmbeddedIamApi) ExecuteAction(ctx context.Context, values url.Values, skipPersist bool, reqID string) (iamlib.RequestIDSetter, *iamError) {
	if reqID == "" {
		reqID = request_id.New()
	}
	// Lock to prevent concurrent read-modify-write race conditions
	e.policyLock.Lock()
	defer e.policyLock.Unlock()
	// A change takes several writes. It is completed also when the client is gone.
	ctx = context.WithoutCancel(ctx)

	action := values.Get("Action")
	if e.readOnly {
		switch action {
		case "ListUsers", "ListAccessKeys", "GetAccessKeyLastUsed", "GetUser", "GetUserPolicy", "ListUserPolicies", "ListAttachedUserPolicies", "ListPolicies", "GetPolicy", "ListEntitiesForPolicy", "ListPolicyVersions", "GetPolicyVersion", "ListServiceAccounts", "GetServiceAccount",
			"GetGroup", "ListGroups", "ListAttachedGroupPolicies", "GetGroupPolicy", "ListGroupPolicies", "ListGroupsForUser",
			"ListUserTags", "ListPolicyTags",
			actionListOpenIDConnectProviders, actionGetOpenIDConnectProvider,
			actionGetRole, actionListRoles, actionListAttachedRolePolicies, actionListRolePolicies, actionGetRolePolicy, actionListRoleTags, actionListInstanceProfilesForRole:
			// Allowed read-only actions
		default:
			return nil, &iamError{Code: s3err.GetAPIError(s3err.ErrAccessDenied).Code, Error: fmt.Errorf("IAM write operations are disabled on this server")}
		}
	}

	if err := StaticUserError(e.credentialManager, action, values); err != nil {
		return nil, &iamError{Code: iam.ErrCodeUnmodifiableEntityException, Error: err}
	}

	s3cfg := &iam_pb.S3ApiConfiguration{}
	if err := e.GetS3ApiConfiguration(s3cfg); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, &iamError{Code: s3err.GetAPIError(s3err.ErrInternalError).Code, Error: fmt.Errorf("failed to get s3 api configuration: %v", err)}
	}

	if err := RevokedCallerError(ctx, e.credentialManager, s3cfg); err != nil {
		return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
	}

	// OIDC provider actions don't operate on S3ApiConfiguration; dispatch
	// before the unrelated reload churn.
	if response, iamErr, ok := e.dispatchOIDCProviderAction(ctx, values); ok {
		if iamErr != nil {
			return nil, iamErr
		}
		response.SetRequestId(reqID)
		return response, nil
	}

	// Role actions operate on the IAM manager's role store, likewise.
	if response, iamErr, ok := e.dispatchRoleAction(ctx, values); ok {
		if iamErr != nil {
			return nil, iamErr
		}
		response.SetRequestId(reqID)
		return response, nil
	}

	if KeyOwnerChanged(s3cfg, action, values) {
		return nil, &iamError{Code: iam.ErrCodeConcurrentModificationException, Error: errors.New("the user was renamed meanwhile, try again")}
	}

	glog.V(4).Infof("IAM ExecuteAction: %+v", iamlib.RedactSensitiveFormValues(values))
	var response iamlib.RequestIDSetter
	changed := true
	// These run a handler that changes one user or one group, and store that record alone. A full
	// save would also write back every other one as it was loaded, and remove those that another
	// server has added since.
	changeUser := func(userName string, handler func() *iamError) *iamError {
		if !e.canPersistIdentity(skipPersist, userName) {
			return handler()
		}
		changed = false
		return e.changeIdentity(ctx, s3cfg, userName, handler)
	}
	changeGroup := func(handler func() *iamError) *iamError {
		if e.credentialManager == nil || skipPersist {
			return handler()
		}
		changed = false
		return e.changeGroup(ctx, s3cfg, values.Get("GroupName"), handler)
	}
	switch values.Get("Action") {
	case "ListUsers":
		response = e.ListUsers(s3cfg, values)
		changed = false
	case "ListAccessKeys":
		// Note: handleImplicitUsername requires request context which we don't have here for gRPC
		// gRPC callers must provide UserName explicitly
		var iamErr *iamError
		if response, iamErr = e.ListAccessKeys(s3cfg, values); iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "GetAccessKeyLastUsed":
		var iamErr *iamError
		response, iamErr = e.GetAccessKeyLastUsed(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "CreateUser":
		var iamErr *iamError
		response, iamErr = e.CreateUser(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		// Use targeted create to avoid rewriting all existing user files via SaveConfiguration.
		// credentialManager.CreateUser writes only the new user's file.
		// Skip when skipPersist is set: the contract is no persistent write, so leave
		// changed=true and let the tail's `if changed { if !skipPersist { ... } }` block
		// suppress persistence the same way it does for every other action.
		if e.credentialManager != nil && !skipPersist {
			userName := values.Get("UserName")
			if err := e.credentialManager.CreateUser(ctx, findIdentityByName(s3cfg, userName)); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
			changed = false
		}
	case "GetUser":
		userName := values.Get("UserName")
		var iamErr *iamError
		response, iamErr = e.GetUser(s3cfg, userName)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "UpdateUser":
		userName, newUserName := values.Get("UserName"), values.Get("NewUserName")
		// Taken before the rename: the records the handler changes besides the identity.
		groups := groupsWithMember(s3cfg, userName)
		accounts := serviceAccountsOf(s3cfg, userName)
		var copied map[string]policy_engine.PolicyDocument
		var iamErr *iamError
		response, copied, iamErr = e.UpdateUser(ctx, s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		// Write the renamed identity, its groups and service accounts through the credential
		// manager instead of rewriting every identity via SaveConfiguration. A request that
		// renames nothing changed nothing, so there is nothing to write either way.
		if e.canPersistIdentity(skipPersist, userName) {
			renamed := true
			if newUserName != "" && newUserName != userName {
				var err error
				renamed, err = e.persistRenamedIdentity(ctx, s3cfg, userName, newUserName, copied == nil, groups, accounts)
				if err != nil {
					if errors.Is(err, credential.ErrUserAlreadyExists) {
						e.undoInlinePolicyCopy(context.WithoutCancel(ctx), newUserName, copied)
					}
					return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
				}
			}
			changed = !renamed
		}
	case "DeleteUser":
		userName := values.Get("UserName")
		var iamErr *iamError
		response, iamErr = e.DeleteUser(s3cfg, userName)
		targeted := e.canPersistIdentity(skipPersist, userName)
		if iamErr != nil && (!targeted || iamErr.Code != iam.ErrCodeNoSuchEntityException) {
			return nil, iamErr
		}
		// Targeted delete: one record removed and one removal propagated, plus what belongs to
		// the user, instead of rewriting every remaining identity. A user without a record may
		// be one whose earlier delete failed after that; this finishes it.
		if targeted {
			if err := e.credentialManager.DeleteUser(ctx, userName); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
			changed = false
		}
	case "CreateAccessKey":
		if iamErr := changeUser(values.Get("UserName"), func() (iamErr *iamError) {
			response, iamErr = e.CreateAccessKey(s3cfg, values)
			return iamErr
		}); iamErr != nil {
			glog.Errorf("CreateAccessKey: %+v", iamErr.Error)
			return nil, iamErr
		}
	case "DeleteAccessKey":
		userName, accessKeyId := values.Get("UserName"), values.Get("AccessKeyId")
		var iamErr *iamError
		if response, iamErr = e.DeleteAccessKey(s3cfg, values); iamErr != nil {
			e.reloadIfMissing(iamErr)
			return nil, iamErr
		}
		// Targeted write: credentialManager.DeleteAccessKey removes the key from the one identity
		// and propagates that identity alone. A not-found from the store means that another
		// delete was first.
		if e.canPersistIdentity(skipPersist, userName) {
			err := e.credentialManager.DeleteAccessKey(ctx, userName, accessKeyId)
			if err != nil && !errors.Is(err, credential.ErrAccessKeyNotFound) && !errors.Is(err, credential.ErrUserNotFound) {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
			changed = false
		}
	case "CreatePolicy":
		var iamErr *iamError
		response, iamErr = e.CreatePolicy(ctx, values)
		if iamErr != nil {
			glog.Errorf("CreatePolicy: %+v", iamErr.Error)
			return nil, iamErr
		}
		changed = false
	case "DeletePolicy":
		var iamErr *iamError
		response, iamErr = e.DeletePolicy(ctx, values)
		if iamErr != nil {
			glog.Errorf("DeletePolicy: %+v", iamErr.Error)
			return nil, iamErr
		}
		changed = false
	case "PutUserPolicy":
		userName := values.Get("UserName")
		persist := func() error { return nil }
		if e.canPersistIdentity(skipPersist, userName) {
			persist, changed = func() error { return e.persistIdentity(ctx, s3cfg, userName) }, false
		}
		var iamErr *iamError
		response, iamErr = e.PutUserPolicy(s3cfg, values, persist)
		if iamErr != nil {
			glog.Errorf("PutUserPolicy: %+v", iamErr.Error)
			return nil, iamErr
		}
		// The policy document is already stored; what remains is the identity's recomputed
		// Actions, written and propagated for that identity alone.
		if e.canPersistIdentity(skipPersist, userName) {
			if err := e.persistInlineActions(ctx, userName, findIdentityByName(s3cfg, userName).Actions); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
		}
	case "GetUserPolicy":
		var iamErr *iamError
		response, iamErr = e.GetUserPolicy(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "DeleteUserPolicy":
		userName := values.Get("UserName")
		persist := func() error { return nil }
		if e.canPersistIdentity(skipPersist, userName) {
			persist, changed = func() error { return e.persistIdentity(ctx, s3cfg, userName) }, false
		}
		var iamErr *iamError
		response, iamErr = e.DeleteUserPolicy(s3cfg, values, persist)
		if iamErr != nil {
			// An earlier delete that failed in its last write may not have reached every S3 server.
			if iamErr.Code == iam.ErrCodeNoSuchEntityException && e.canPersistIdentity(skipPersist, userName) {
				if err := e.republishIdentity(ctx, userName); err != nil && !errors.Is(err, credential.ErrUserNotFound) {
					return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
				}
			}
			return nil, iamErr
		}
		// Again, now for the other S3 servers: they read the policies when they get the identity.
		if e.canPersistIdentity(skipPersist, userName) {
			if err := e.persistInlineActions(ctx, userName, nil); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
		}
	case "ListUserPolicies":
		var iamErr *iamError
		response, iamErr = e.ListUserPolicies(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "TagUser":
		if iamErr := changeUser(values.Get("UserName"), func() (iamErr *iamError) {
			response, iamErr = e.TagUser(s3cfg, values)
			return iamErr
		}); iamErr != nil {
			return nil, iamErr
		}
	case "UntagUser":
		if iamErr := changeUser(values.Get("UserName"), func() (iamErr *iamError) {
			response, iamErr = e.UntagUser(s3cfg, values)
			return iamErr
		}); iamErr != nil {
			return nil, iamErr
		}
	case "ListUserTags":
		var iamErr *iamError
		response, iamErr = e.ListUserTags(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "AttachUserPolicy":
		var iamErr *iamError
		response, iamErr = e.AttachUserPolicy(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "DetachUserPolicy":
		var iamErr *iamError
		response, iamErr = e.DetachUserPolicy(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "ListAttachedUserPolicies":
		var iamErr *iamError
		response, iamErr = e.ListAttachedUserPolicies(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "ListPolicies":
		var iamErr *iamError
		response, iamErr = e.ListPolicies(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "GetPolicy":
		var iamErr *iamError
		response, iamErr = e.GetPolicy(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "TagPolicy":
		var iamErr *iamError
		response, iamErr = e.TagPolicy(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "UntagPolicy":
		var iamErr *iamError
		response, iamErr = e.UntagPolicy(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "ListPolicyTags":
		var iamErr *iamError
		response, iamErr = e.ListPolicyTags(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "ListEntitiesForPolicy":
		var iamErr *iamError
		response, iamErr = e.ListEntitiesForPolicy(ctx, s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "ListPolicyVersions":
		var iamErr *iamError
		response, iamErr = e.ListPolicyVersions(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "GetPolicyVersion":
		var iamErr *iamError
		response, iamErr = e.GetPolicyVersion(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "CreatePolicyVersion":
		var iamErr *iamError
		response, iamErr = e.CreatePolicyVersion(ctx, values)
		if iamErr != nil {
			glog.Errorf("CreatePolicyVersion: %+v", iamErr.Error)
			return nil, iamErr
		}
		changed = false
	case "DeletePolicyVersion":
		var iamErr *iamError
		response, iamErr = e.DeletePolicyVersion(ctx, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "SetUserStatus":
		if iamErr := changeUser(values.Get("UserName"), func() (iamErr *iamError) {
			response, iamErr = e.SetUserStatus(s3cfg, values)
			return iamErr
		}); iamErr != nil {
			return nil, iamErr
		}
	case "UpdateAccessKey":
		if iamErr := changeUser(values.Get("UserName"), func() (iamErr *iamError) {
			response, iamErr = e.UpdateAccessKey(s3cfg, values)
			return iamErr
		}); iamErr != nil {
			return nil, iamErr
		}
	// Service Account actions
	case "CreateServiceAccount":
		if iamErr := changeUser(values.Get("ParentUser"), func() (iamErr *iamError) {
			response, iamErr = e.CreateServiceAccount(s3cfg, values, values.Get("CreatedBy"))
			return iamErr
		}); iamErr != nil {
			return nil, iamErr
		}
		if e.credentialManager != nil && !skipPersist {
			if err := e.storeNewServiceAccount(ctx, s3cfg.ServiceAccounts[len(s3cfg.ServiceAccounts)-1]); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
			changed = false
		}
	case "DeleteServiceAccount":
		saId := values.Get("ServiceAccountId")
		account := findServiceAccount(s3cfg, saId)
		var iamErr *iamError
		response, iamErr = e.DeleteServiceAccount(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		if e.credentialManager != nil && !skipPersist {
			if err := e.deleteStoredServiceAccount(ctx, account); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
			changed = false
		}
	case "ListServiceAccounts":
		response = e.ListServiceAccounts(s3cfg, values)
		changed = false
	case "GetServiceAccount":
		var iamErr *iamError
		response, iamErr = e.GetServiceAccount(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "UpdateServiceAccount":
		var iamErr *iamError
		response, iamErr = e.UpdateServiceAccount(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		if e.credentialManager != nil && !skipPersist {
			account := findServiceAccount(s3cfg, values.Get("ServiceAccountId"))
			if err := e.credentialManager.UpdateServiceAccount(ctx, account.Id, account); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
			changed = false
		}
	// Group actions
	case "CreateGroup":
		var iamErr *iamError
		response, iamErr = e.CreateGroup(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		if e.credentialManager != nil && !skipPersist {
			if err := e.createEmptyGroup(ctx, values.Get("GroupName")); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
			changed = false
		}
	case "DeleteGroup":
		var iamErr *iamError
		response, iamErr = e.DeleteGroup(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		if e.credentialManager != nil && !skipPersist {
			if err := e.credentialManager.DeleteGroup(ctx, values.Get("GroupName")); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
			changed = false
		}
	case "UpdateGroup":
		update := func() (iamErr *iamError) {
			response, iamErr = e.UpdateGroup(s3cfg, values)
			return iamErr
		}
		groupName, newGroupName := values.Get("GroupName"), values.Get("NewGroupName")
		if newGroupName == "" || newGroupName == groupName {
			if iamErr := changeGroup(update); iamErr != nil {
				return nil, iamErr
			}
			break
		}
		if iamErr := update(); iamErr != nil {
			return nil, iamErr
		}
		// A rename moves the group's inline policies too, which a full save does not.
		if e.credentialManager != nil && !skipPersist {
			if err := e.persistRenamedGroup(ctx, s3cfg, groupName, newGroupName); err != nil {
				return nil, &iamError{Code: CredentialErrToIamErrCode(err), Error: err}
			}
			changed = false
		}
	case "GetGroup":
		var iamErr *iamError
		response, iamErr = e.GetGroup(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "ListGroups":
		response = e.ListGroups(s3cfg, values)
		changed = false
	case "AddUserToGroup":
		if iamErr := changeGroup(func() (iamErr *iamError) {
			response, iamErr = e.AddUserToGroup(s3cfg, values)
			return iamErr
		}); iamErr != nil {
			return nil, iamErr
		}
	case "RemoveUserFromGroup":
		if iamErr := changeGroup(func() (iamErr *iamError) {
			response, iamErr = e.RemoveUserFromGroup(s3cfg, values)
			return iamErr
		}); iamErr != nil {
			return nil, iamErr
		}
	case "AttachGroupPolicy":
		if iamErr := changeGroup(func() (iamErr *iamError) {
			response, iamErr = e.AttachGroupPolicy(ctx, s3cfg, values)
			return iamErr
		}); iamErr != nil {
			return nil, iamErr
		}
	case "DetachGroupPolicy":
		if iamErr := changeGroup(func() (iamErr *iamError) {
			response, iamErr = e.DetachGroupPolicy(s3cfg, values)
			return iamErr
		}); iamErr != nil {
			return nil, iamErr
		}
	case "ListAttachedGroupPolicies":
		var iamErr *iamError
		response, iamErr = e.ListAttachedGroupPolicies(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "PutGroupPolicy":
		var iamErr *iamError
		response, iamErr = e.PutGroupPolicy(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "GetGroupPolicy":
		var iamErr *iamError
		response, iamErr = e.GetGroupPolicy(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "DeleteGroupPolicy":
		var iamErr *iamError
		response, iamErr = e.DeleteGroupPolicy(s3cfg, values)
		if iamErr != nil {
			e.reloadIfMissing(iamErr)
			return nil, iamErr
		}
		changed = false
	case "ListGroupPolicies":
		var iamErr *iamError
		response, iamErr = e.ListGroupPolicies(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	case "ListGroupsForUser":
		var iamErr *iamError
		response, iamErr = e.ListGroupsForUser(s3cfg, values)
		if iamErr != nil {
			return nil, iamErr
		}
		changed = false
	default:
		return nil, &iamError{Code: "InvalidAction", Error: fmt.Errorf("The action %s is not valid for this endpoint", values.Get("Action"))}
	}
	if changed {
		if !skipPersist {
			if err := e.PutS3ApiConfiguration(s3cfg); err != nil {
				return nil, &iamError{Code: iam.ErrCodeServiceFailureException, Error: err}
			}
		}
		// Reload in-memory identity maps so subsequent LookupByAccessKey calls
		// can see newly created or deleted keys immediately
		if err := e.ReloadConfiguration(); err != nil {
			glog.Errorf("Failed to reload IAM configuration after mutation: %v", err)
			// Don't fail the request since the persistent save succeeded
		}
	} else if reloadsAfterTargetedWrite(action) {
		// Even if changed=false (persisted via credentialManager), we should still reload
		// if we are utilizing the local in-memory cache for speed
		if err := e.ReloadConfiguration(); err != nil {
			glog.Errorf("Failed to reload IAM configuration after mutation: %v", err)
		}
	}
	response.SetRequestId(reqID)
	return response, nil
}

// DoActions handles IAM API actions.
func (e *EmbeddedIamApi) DoActions(w http.ResponseWriter, r *http.Request) {
	r, reqID := request_id.Ensure(r)
	if err := r.ParseForm(); err != nil {
		writeIamErrorResponse(w, r, reqID, &iamError{Code: iam.ErrCodeInvalidInputException, Error: err})
		return
	}
	values := r.PostForm

	// Handle implicit username for HTTP requests
	switch action := r.Form.Get("Action"); {
	case iamActsOnCaller(action):
		e.handleImplicitUsername(r, values)
	case action == "CreateServiceAccount":
		createdBy := s3_constants.GetIdentityNameFromContext(r)
		values.Set("CreatedBy", createdBy)
	}

	response, iamErr := e.ExecuteAction(r.Context(), values, false, reqID)
	if iamErr != nil {
		writeIamErrorResponse(w, r, reqID, iamErr)
		return
	}

	s3err.WriteXMLResponse(w, r, http.StatusOK, response)
}
