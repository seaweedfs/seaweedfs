package credential

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// FilerAddressSetter is an interface for credential stores that need a dynamic filer address
type FilerAddressSetter interface {
	SetFilerAddressFunc(getFiler func() pb.ServerAddress, grpcDialOption grpc.DialOption)
}

// perManagerStore is a store that keeps the filer it was given. Each manager gets
// one of its own, since another in the process may use a different filer group.
type perManagerStore interface {
	NewStore() CredentialStore
}

// CredentialManager manages user credentials using a configurable store
type CredentialManager struct {
	Store CredentialStore
	// staticMu protects staticIdentities and staticNames, which are written
	// by SetStaticIdentities (startup + config reload) and read concurrently
	// by LoadConfiguration, SaveConfiguration, GetStaticUsernames, and IsStaticIdentity.
	staticMu sync.RWMutex
	// staticIdentities holds identities loaded from a static config file (-s3.config).
	// These are included in LoadConfiguration so that listing operations
	// return all configured identities, not just dynamic ones from the store.
	staticIdentities []*iam_pb.Identity
	// staticAccessKeys holds the access key ids in that file, also those of its service accounts.
	staticAccessKeys map[string]bool
	staticNames      map[string]bool
}

// NewCredentialManager creates a new credential manager with the specified store
func NewCredentialManager(storeName CredentialStoreTypeName, configuration util.Configuration, prefix string) (*CredentialManager, error) {
	var store CredentialStore

	// Find the requested store implementation
	for _, s := range Stores {
		if s.GetName() == storeName {
			store = s
			break
		}
	}

	if store == nil {
		return nil, fmt.Errorf("credential store '%s' not found. Available stores: %s",
			storeName, getAvailableStores())
	}

	if s, ok := store.(perManagerStore); ok {
		store = s.NewStore()
	}

	// Initialize the store
	if err := store.Initialize(configuration, prefix); err != nil {
		return nil, fmt.Errorf("failed to initialize credential store '%s': %v", storeName, err)
	}

	return &CredentialManager{
		Store: store,
	}, nil
}

func (cm *CredentialManager) SetMasterClient(masterClient *wdclient.MasterClient, grpcDialOption grpc.DialOption) {
	cm.Store = NewPropagatingCredentialStore(cm.Store, masterClient, grpcDialOption)
}

// SetFilerAddressFunc sets the function to get the current filer address
func (cm *CredentialManager) SetFilerAddressFunc(getFiler func() pb.ServerAddress, grpcDialOption grpc.DialOption) {
	if s, ok := cm.Store.(FilerAddressSetter); ok {
		s.SetFilerAddressFunc(getFiler, grpcDialOption)
	}
}

// GetStore returns the underlying credential store
func (cm *CredentialManager) GetStore() CredentialStore {
	return cm.Store
}

// GetStoreName returns the name of the underlying credential store
func (cm *CredentialManager) GetStoreName() string {
	if cm.Store != nil {
		return string(cm.Store.GetName())
	}
	return ""
}

// SetStaticIdentities registers identities loaded from a static config file.
// These identities are included in LoadConfiguration and ListUsers results
// but are never persisted to the dynamic store.
func (cm *CredentialManager) SetStaticIdentities(identities []*iam_pb.Identity) {
	filtered := make([]*iam_pb.Identity, 0, len(identities))
	names := make(map[string]bool, len(identities))
	for _, ident := range identities {
		if ident != nil {
			filtered = append(filtered, ident)
			names[ident.Name] = true
		}
	}
	cm.staticMu.Lock()
	cm.staticIdentities = filtered
	cm.staticNames = names
	cm.staticMu.Unlock()
}

// IsStaticIdentity returns true if the named identity was loaded from static config.
func (cm *CredentialManager) IsStaticIdentity(name string) bool {
	cm.staticMu.RLock()
	defer cm.staticMu.RUnlock()
	return cm.staticNames[name]
}

// GetStaticIdentity returns the protobuf identity for a static user, or nil.
func (cm *CredentialManager) GetStaticIdentity(name string) *iam_pb.Identity {
	cm.staticMu.RLock()
	defer cm.staticMu.RUnlock()
	for _, ident := range cm.staticIdentities {
		if ident.Name == name {
			return ident
		}
	}
	return nil
}

// GetStaticUsernames returns the names of all static identities.
func (cm *CredentialManager) GetStaticUsernames() []string {
	cm.staticMu.RLock()
	defer cm.staticMu.RUnlock()
	names := make([]string, 0, len(cm.staticIdentities))
	for _, ident := range cm.staticIdentities {
		names = append(names, ident.Name)
	}
	return names
}

// LoadConfiguration loads the S3 API configuration from the store and merges
// in any static identities so that listing operations show all users.
func (cm *CredentialManager) LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error) {
	config, err := cm.Store.LoadConfiguration(ctx)
	var unreadable *UnreadableIdentitiesError
	if err != nil && !errors.As(err, &unreadable) {
		return config, err
	}
	// Merge static identities that are not already in the dynamic config
	cm.staticMu.RLock()
	staticIdents := cm.staticIdentities
	cm.staticMu.RUnlock()
	if len(staticIdents) > 0 {
		dynamicNames := make(map[string]bool, len(config.Identities))
		for _, ident := range config.Identities {
			dynamicNames[ident.Name] = true
		}
		for _, si := range staticIdents {
			if !dynamicNames[si.Name] {
				config.Identities = append(config.Identities, si)
			}
		}
	}
	return config, err
}

// SaveConfiguration saves the S3 API configuration.
// Static identities are filtered out before saving to the store.
// The caller's config is not mutated.
func (cm *CredentialManager) SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error {
	cm.staticMu.RLock()
	staticNames := cm.staticNames
	cm.staticMu.RUnlock()
	if len(staticNames) > 0 {
		configCopy := proto.Clone(config).(*iam_pb.S3ApiConfiguration)
		dynamicOnly := configCopy.Identities[:0]
		for _, ident := range configCopy.Identities {
			if !staticNames[ident.Name] {
				dynamicOnly = append(dynamicOnly, ident)
			}
		}
		clear(configCopy.Identities[len(dynamicOnly):])
		configCopy.Identities = dynamicOnly
		config = configCopy
	}
	if err := cm.checkSavedAccessKeys(ctx, config); err != nil {
		return err
	}
	return cm.Store.SaveConfiguration(ctx, config)
}

// CreateUser creates a new user, which gets nothing that an earlier user of the name left.
func (cm *CredentialManager) CreateUser(ctx context.Context, identity *iam_pb.Identity) error {
	if cm.IsStaticIdentity(identity.GetName()) {
		return ErrUserAlreadyExists // a stored user of that name has no effect
	}
	if err := cm.checkNewAccessKeys(ctx, nil, identity.GetCredentials()...); err != nil {
		if _, getErr := cm.Store.GetUser(ctx, identity.GetName()); getErr != nil {
			return err
		}
		// The store says that the user exists.
	}
	if err := ValidateUserOrGroupName(identity.GetName()); err != nil {
		return err
	}
	if !cm.filerKeepsReferences() {
		if err := cm.ClearUserLeftovers(ctx, identity.Name); err != nil {
			return err
		}
	}
	return cm.Store.CreateUser(ctx, identity)
}

// GetUser retrieves a user by username
func (cm *CredentialManager) GetUser(ctx context.Context, username string) (*iam_pb.Identity, error) {
	return cm.Store.GetUser(ctx, username)
}

// UpdateUser updates an existing user
func (cm *CredentialManager) UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	if identity != nil && identity.Name == "" {
		identity = proto.Clone(identity).(*iam_pb.Identity)
		identity.Name = username
	}
	if identity.GetName() != username {
		if err := ValidateUserOrGroupName(identity.GetName()); err != nil {
			return err
		}
	}
	if stored, err := cm.Store.GetUser(ctx, username); err == nil {
		if err := cm.checkNewAccessKeys(ctx, stored.Credentials, identity.GetCredentials()...); err != nil {
			return err
		}
	}
	return cm.Store.UpdateUser(ctx, username, identity)
}

// ChangeUser saves what change makes of a user as it is stored. Unlike UpdateUser it does not
// undo what another server has changed since the caller read the user. change may run more than
// once, and must not rename the user.
func (cm *CredentialManager) ChangeUser(ctx context.Context, username string, change func(identity *iam_pb.Identity) error) error {
	return changeUser(ctx, cm.Store, username, func(identity *iam_pb.Identity) error {
		stored := proto.Clone(identity).(*iam_pb.Identity)
		if err := change(identity); err != nil {
			return err
		}
		return cm.checkNewAccessKeys(ctx, stored.Credentials, identity.Credentials...)
	})
}

// ChangeUserActions saves the actions that actionsOf makes of the policies of a user. The policies
// are not part of the user, so another server can change them before the user is saved. It starts
// over then. If it gives up, the server that made the last change still saves the actions.
func (cm *CredentialManager) ChangeUserActions(ctx context.Context, username string, actionsOf func(identity *iam_pb.Identity) ([]string, error)) error {
	for range maxChangeAttempts {
		var saved *iam_pb.Identity
		if err := cm.ChangeUser(ctx, username, func(identity *iam_pb.Identity) (err error) {
			saved = identity
			identity.Actions, err = actionsOf(identity)
			return err
		}); err != nil {
			return err
		}
		actions, err := actionsOf(saved)
		if err != nil || sameActions(actions, saved.Actions) {
			return err
		}
	}
	return fmt.Errorf("gave up after %d attempts, the policies of user %s keep changing", maxChangeAttempts, username)
}

// sameActions compares actions in any order: those of several policies come in a random one.
func sameActions(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

// DeleteUser removes a user, then its group memberships and inline policies. These are stored
// apart from the user record, and a new user with the same name would inherit them. It refuses
// a user with service accounts, which would work again for that user.
// The record goes first: a user that lost its policies but not its record would also have lost
// their Deny statements. If the cleanup fails, a retry finds no record and finishes the cleanup.
// A static identity stays active under its name, so it keeps them.
func (cm *CredentialManager) DeleteUser(ctx context.Context, username string) error {
	if cm.filerKeepsReferences() {
		return cm.Store.DeleteUser(ctx, username)
	}
	if username == "" {
		return ErrUserNotFound
	}
	accounts, err := cm.serviceAccountsOf(ctx, username)
	if err != nil {
		return err
	}
	if len(accounts) > 0 {
		return fmt.Errorf("%w (%d). Delete service accounts first: %s", ErrUserHasServiceAccounts, len(accounts), strings.Join(accounts, ", "))
	}
	deleteErr := cm.Store.DeleteUser(ctx, username)
	if deleteErr != nil && !errors.Is(deleteErr, ErrUserNotFound) {
		return deleteErr
	}
	if cm.IsStaticIdentity(username) {
		return deleteErr
	}
	if deleteErr != nil {
		if exists, err := cm.HasUser(ctx, username); err != nil {
			return err
		} else if exists {
			return deleteErr
		}
	}
	refs, err := cm.findUserReferences(ctx, username)
	if err == nil {
		err = cm.removeUserReferences(ctx, username, refs)
	}
	if err != nil {
		return fmt.Errorf("user %s has no record any more, delete it again to finish the cleanup: %w", username, err)
	}
	if !refs.empty() {
		return nil
	}
	return deleteErr
}

// ListUsers returns usernames from the dynamic store via cm.Store.ListUsers.
// On store error the error is returned directly without merging static entries.
// Static identities (cm.staticIdentities) are NOT included here because
// internal callers (e.g. DeletePolicy) look up each user in the store and
// would fail on non-existent static entries. External callers that need the
// full list should merge GetStaticUsernames separately.
func (cm *CredentialManager) ListUsers(ctx context.Context) ([]string, error) {
	return cm.Store.ListUsers(ctx)
}

// GetUserByAccessKey retrieves a user by access key
func (cm *CredentialManager) GetUserByAccessKey(ctx context.Context, accessKey string) (*iam_pb.Identity, error) {
	return cm.Store.GetUserByAccessKey(ctx, accessKey)
}

// CreateAccessKey creates a new access key for a user
func (cm *CredentialManager) CreateAccessKey(ctx context.Context, username string, credential *iam_pb.Credential) error {
	if err := cm.checkNewAccessKeys(ctx, nil, credential); err != nil {
		return err
	}
	return cm.Store.CreateAccessKey(ctx, username, credential)
}

// DeleteAccessKey removes an access key for a user
func (cm *CredentialManager) DeleteAccessKey(ctx context.Context, username string, accessKey string) error {
	return cm.Store.DeleteAccessKey(ctx, username, accessKey)
}

// GetPolicies returns all policies
func (cm *CredentialManager) GetPolicies(ctx context.Context) (map[string]policy_engine.PolicyDocument, error) {
	return cm.Store.GetPolicies(ctx)
}

// PutPolicy creates or updates a policy
func (cm *CredentialManager) PutPolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	return cm.Store.PutPolicy(ctx, name, document)
}

// DeletePolicy removes a policy
func (cm *CredentialManager) DeletePolicy(ctx context.Context, name string) error {
	return cm.Store.DeletePolicy(ctx, name)
}

// PolicyAttachments returns the users and the groups that have the managed policy attached.
func (cm *CredentialManager) PolicyAttachments(ctx context.Context, name string) (users, groups []string, err error) {
	usernames, err := cm.ListUsers(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list users: %w", err)
	}
	for _, username := range usernames {
		policies, err := cm.ListAttachedUserPolicies(ctx, username)
		if errors.Is(err, ErrUserNotFound) {
			continue
		}
		if err != nil {
			return nil, nil, fmt.Errorf("failed to list policies for user %s: %w", username, err)
		}
		if slices.Contains(policies, name) {
			users = append(users, username)
		}
	}
	groupNames, err := cm.ListGroups(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to list groups: %w", err)
	}
	for _, groupName := range groupNames {
		group, err := cm.GetGroup(ctx, groupName)
		if errors.Is(err, ErrGroupNotFound) {
			continue
		}
		if err != nil {
			return nil, nil, fmt.Errorf("failed to get group %s: %w", groupName, err)
		}
		if slices.Contains(group.PolicyNames, name) {
			groups = append(groups, groupName)
		}
	}
	return users, groups, nil
}

// GetPolicy retrieves a policy by name
func (cm *CredentialManager) GetPolicy(ctx context.Context, name string) (*policy_engine.PolicyDocument, error) {
	return cm.Store.GetPolicy(ctx, name)
}

// ListPolicyNames returns the names of all policies
func (cm *CredentialManager) ListPolicyNames(ctx context.Context) ([]string, error) {
	return cm.Store.ListPolicyNames(ctx)
}

// CreatePolicy creates a new policy (if supported by the store)
func (cm *CredentialManager) CreatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	// Check if the store implements PolicyManager interface with CreatePolicy
	if policyStore, ok := cm.Store.(PolicyManager); ok {
		return policyStore.CreatePolicy(ctx, name, document)
	}
	// Fallback to PutPolicy for stores that only implement CredentialStore
	return cm.Store.PutPolicy(ctx, name, document)
}

// CreatePolicyWithDetails creates a policy that has a description or tags. A store that does not
// keep these creates it without them.
func (cm *CredentialManager) CreatePolicyWithDetails(ctx context.Context, name string, document policy_engine.PolicyDocument, details PolicyDetails) error {
	if store, ok := cm.Store.(PolicyDetailsStore); ok {
		return store.CreatePolicyWithDetails(ctx, name, document, details)
	}
	return cm.CreatePolicy(ctx, name, document)
}

// GetPolicyDetails returns the description and the tags of a policy, none if the store does not
// keep them.
func (cm *CredentialManager) GetPolicyDetails(ctx context.Context, name string) (PolicyDetails, error) {
	return getPolicyDetails(ctx, cm.Store, name)
}

// ChangePolicyDetails saves what change makes of the description and the tags of a policy.
func (cm *CredentialManager) ChangePolicyDetails(ctx context.Context, name string, change func(details *PolicyDetails) error) error {
	return changePolicyDetails(ctx, cm.Store, name, change)
}

// UpdatePolicy updates an existing policy (if supported by the store)
func (cm *CredentialManager) UpdatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	// Check if the store implements PolicyManager interface with UpdatePolicy
	if policyStore, ok := cm.Store.(PolicyManager); ok {
		return policyStore.UpdatePolicy(ctx, name, document)
	}
	// Fallback to PutPolicy for stores that only implement CredentialStore
	return cm.Store.PutPolicy(ctx, name, document)
}

// CheckInlinePolicy answers ErrPolicyNotKept for a document that the store
// would keep without its Condition or Deny, so a caller can refuse it before
// writing anything.
func (cm *CredentialManager) CheckInlinePolicy(document policy_engine.PolicyDocument) error {
	if cm.KeepsInlinePolicies() {
		return nil
	}
	return unkeptPolicyError(document)
}

// KeepsInlinePolicies reports whether the store keeps the documents of inline
// policies. Without them, the actions of the identity are all there is of a policy.
func (cm *CredentialManager) KeepsInlinePolicies() bool {
	store := cm.Store
	if propagating, ok := store.(*PropagatingCredentialStore); ok {
		store = propagating.CredentialStore
	}
	_, ok := store.(InlinePolicyStore)
	return ok
}

// PutUserInlinePolicy stores a per-user inline policy document.
// Returns nil without error if the underlying store does not support inline policies.
func (cm *CredentialManager) PutUserInlinePolicy(ctx context.Context, userName, policyName string, document policy_engine.PolicyDocument) error {
	if store, ok := cm.Store.(InlinePolicyStore); ok {
		return store.PutUserInlinePolicy(ctx, userName, policyName, document)
	}
	return unkeptPolicyError(document)
}

// GetUserInlinePolicy retrieves a per-user inline policy document.
// Returns nil without error if the underlying store does not support inline policies.
func (cm *CredentialManager) GetUserInlinePolicy(ctx context.Context, userName, policyName string) (*policy_engine.PolicyDocument, error) {
	if store, ok := cm.Store.(InlinePolicyStore); ok {
		return store.GetUserInlinePolicy(ctx, userName, policyName)
	}
	return nil, nil
}

// DeleteUserInlinePolicy removes a per-user inline policy document.
func (cm *CredentialManager) DeleteUserInlinePolicy(ctx context.Context, userName, policyName string) error {
	if store, ok := cm.Store.(InlinePolicyStore); ok {
		return store.DeleteUserInlinePolicy(ctx, userName, policyName)
	}
	return nil
}

// ListUserInlinePolicies returns the names of all inline policies for a user.
func (cm *CredentialManager) ListUserInlinePolicies(ctx context.Context, userName string) ([]string, error) {
	if store, ok := cm.Store.(InlinePolicyStore); ok {
		return store.ListUserInlinePolicies(ctx, userName)
	}
	return nil, nil
}

// LoadAllInlinePolicies returns every user inline policy in a single map
// keyed by username then policy name. Returns nil, nil if the underlying
// store does not implement bulk loading.
func (cm *CredentialManager) LoadAllInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error) {
	if loader, ok := cm.Store.(InlinePoliciesLoader); ok {
		return loader.LoadInlinePolicies(ctx)
	}
	return nil, nil
}

// CheckGroupInlinePolicies answers ErrGroupPolicyNotKept if the store keeps no
// inline policies of groups. Unlike those of a user, no actions stand in for them.
func (cm *CredentialManager) CheckGroupInlinePolicies() error {
	store := cm.Store
	if propagating, ok := store.(*PropagatingCredentialStore); ok {
		store = propagating.CredentialStore
	}
	if _, ok := store.(GroupInlinePolicyStore); !ok {
		return ErrGroupPolicyNotKept
	}
	return nil
}

// PutGroupInlinePolicy stores a per-group inline policy document.
func (cm *CredentialManager) PutGroupInlinePolicy(ctx context.Context, groupName, policyName string, document policy_engine.PolicyDocument) error {
	if err := cm.CheckGroupInlinePolicies(); err != nil {
		return err
	}
	return cm.Store.(GroupInlinePolicyStore).PutGroupInlinePolicy(ctx, groupName, policyName, document)
}

// GetGroupInlinePolicy retrieves a per-group inline policy document.
func (cm *CredentialManager) GetGroupInlinePolicy(ctx context.Context, groupName, policyName string) (*policy_engine.PolicyDocument, error) {
	if store, ok := cm.Store.(GroupInlinePolicyStore); ok {
		return store.GetGroupInlinePolicy(ctx, groupName, policyName)
	}
	return nil, nil
}

// DeleteGroupInlinePolicy removes a per-group inline policy document.
func (cm *CredentialManager) DeleteGroupInlinePolicy(ctx context.Context, groupName, policyName string) error {
	if store, ok := cm.Store.(GroupInlinePolicyStore); ok {
		return store.DeleteGroupInlinePolicy(ctx, groupName, policyName)
	}
	return nil
}

// ListGroupInlinePolicies returns the names of all inline policies for a group.
func (cm *CredentialManager) ListGroupInlinePolicies(ctx context.Context, groupName string) ([]string, error) {
	if store, ok := cm.Store.(GroupInlinePolicyStore); ok {
		return store.ListGroupInlinePolicies(ctx, groupName)
	}
	return nil, nil
}

// LoadAllGroupInlinePolicies returns every group inline policy in a single
// map keyed by group name then policy name. Returns nil, nil if the
// underlying store does not implement bulk loading.
func (cm *CredentialManager) LoadAllGroupInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error) {
	if loader, ok := cm.Store.(GroupInlinePoliciesLoader); ok {
		return loader.LoadGroupInlinePolicies(ctx)
	}
	return nil, nil
}

// RenameUser atomically renames a user along with all FK-backed
// dependents (credentials, inline policies, ...) when the underlying
// store implements UserRenamer. Returns false if the store does not
// support an atomic rename, in which case the caller is expected to
// fall back to its own best-effort path. A returned non-nil error
// always means the rename was attempted and failed.
func (cm *CredentialManager) RenameUser(ctx context.Context, oldName, newName string) (bool, error) {
	store, ok := cm.Store.(UserRenamer)
	if !ok {
		return false, nil
	}
	if err := ValidateUserOrGroupName(newName); err != nil {
		return true, err
	}
	return true, store.RenameUser(ctx, oldName, newName)
}

// LoadS3ConfigFile reads a static S3 identity config file and registers
// the identities so they appear in LoadConfiguration and listing results.
func (cm *CredentialManager) LoadS3ConfigFile(path string) error {
	content, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	config := &iam_pb.S3ApiConfiguration{}
	if err := filer.ParseS3ConfigurationFromBytes(content, config); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	for _, ident := range config.Identities {
		ident.IsStatic = true
	}
	cm.SetStaticIdentities(config.Identities)
	cm.setStaticAccessKeys(config)
	glog.V(1).Infof("Loaded %d static identities from %s", len(config.Identities), path)
	return nil
}

// Shutdown performs cleanup
func (cm *CredentialManager) Shutdown() {
	if cm.Store != nil {
		cm.Store.Shutdown()
	}
}

// getAvailableStores returns a comma-separated list of available store names
func getAvailableStores() string {
	var storeNames []string
	for _, store := range Stores {
		storeNames = append(storeNames, string(store.GetName()))
	}
	return strings.Join(storeNames, ", ")
}

// GetAvailableStores returns a list of available credential store names
func GetAvailableStores() []CredentialStoreTypeName {
	var storeNames []CredentialStoreTypeName
	for _, store := range Stores {
		storeNames = append(storeNames, store.GetName())
	}
	if storeNames == nil {
		return []CredentialStoreTypeName{}
	}
	return storeNames
}

// CreateServiceAccount creates a new service account
func (cm *CredentialManager) CreateServiceAccount(ctx context.Context, sa *iam_pb.ServiceAccount) error {
	if err := cm.checkNewAccessKeys(ctx, nil, sa.GetCredential()); err != nil {
		return err
	}
	return cm.Store.CreateServiceAccount(ctx, sa)
}

// UpdateServiceAccount updates an existing service account
func (cm *CredentialManager) UpdateServiceAccount(ctx context.Context, id string, sa *iam_pb.ServiceAccount) error {
	if stored, err := cm.Store.GetServiceAccount(ctx, id); err == nil {
		if err := cm.checkNewAccessKeys(ctx, []*iam_pb.Credential{stored.GetCredential()}, sa.GetCredential()); err != nil {
			return err
		}
	}
	return cm.Store.UpdateServiceAccount(ctx, id, sa)
}

// DeleteServiceAccount removes a service account
func (cm *CredentialManager) DeleteServiceAccount(ctx context.Context, id string) error {
	return cm.Store.DeleteServiceAccount(ctx, id)
}

// GetServiceAccount retrieves a service account by ID
func (cm *CredentialManager) GetServiceAccount(ctx context.Context, id string) (*iam_pb.ServiceAccount, error) {
	return cm.Store.GetServiceAccount(ctx, id)
}

// ListServiceAccounts returns all service accounts
func (cm *CredentialManager) ListServiceAccounts(ctx context.Context) ([]*iam_pb.ServiceAccount, error) {
	return cm.Store.ListServiceAccounts(ctx)
}

// AttachUserPolicy attaches a managed policy to a user
func (cm *CredentialManager) AttachUserPolicy(ctx context.Context, username string, policyName string) error {
	return cm.Store.AttachUserPolicy(ctx, username, policyName)
}

// DetachUserPolicy detaches a managed policy from a user
func (cm *CredentialManager) DetachUserPolicy(ctx context.Context, username string, policyName string) error {
	return cm.Store.DetachUserPolicy(ctx, username, policyName)
}

// ListAttachedUserPolicies returns the list of policy names attached to a user
func (cm *CredentialManager) ListAttachedUserPolicies(ctx context.Context, username string) ([]string, error) {
	return cm.Store.ListAttachedUserPolicies(ctx, username)
}

// Group Management

func (cm *CredentialManager) CreateGroup(ctx context.Context, group *iam_pb.Group) error {
	if err := ValidateUserOrGroupName(group.GetName()); err != nil {
		return err
	}
	return cm.Store.CreateGroup(ctx, group)
}

func (cm *CredentialManager) GetGroup(ctx context.Context, groupName string) (*iam_pb.Group, error) {
	return cm.Store.GetGroup(ctx, groupName)
}

func (cm *CredentialManager) DeleteGroup(ctx context.Context, groupName string) error {
	return cm.Store.DeleteGroup(ctx, groupName)
}

func (cm *CredentialManager) ListGroups(ctx context.Context) ([]string, error) {
	return cm.Store.ListGroups(ctx)
}

func (cm *CredentialManager) UpdateGroup(ctx context.Context, group *iam_pb.Group) error {
	return cm.Store.UpdateGroup(ctx, group)
}

// ChangeGroup is to UpdateGroup what ChangeUser is to UpdateUser.
func (cm *CredentialManager) ChangeGroup(ctx context.Context, groupName string, change func(group *iam_pb.Group) error) error {
	return changeGroup(ctx, cm.Store, groupName, change)
}
