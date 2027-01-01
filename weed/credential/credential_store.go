package credential

import (
	"context"
	"errors"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

var (
	ErrUserNotFound           = errors.New("user not found")
	ErrUserAlreadyExists      = errors.New("user already exists")
	ErrUserHasServiceAccounts = errors.New("user has service accounts")
	ErrAccessKeyNotFound      = errors.New("access key not found")
	ErrAccessKeyInUse         = errors.New("access key id is already in use")
	ErrServiceAccountNotFound = errors.New("service account not found")
	ErrPolicyNotFound         = errors.New("policy not found")
	ErrPolicyAlreadyExists    = errors.New("policy already exists")
	ErrPolicyAlreadyAttached  = errors.New("policy already attached")
	ErrPolicyNotAttached      = errors.New("policy not attached to user")
	ErrGroupNotFound          = errors.New("group not found")
	ErrGroupAlreadyExists     = errors.New("group already exists")
	ErrGroupPolicyNotKept     = errors.New("the credential store does not keep inline policies of groups. A managed policy can be attached to the group instead")
	ErrGroupNotEmpty          = errors.New("group is not empty")
	ErrUserNotInGroup         = errors.New("user is not a member of the group")
	ErrInvalidName            = errors.New("invalid name")
	ErrPolicyNotKept          = errors.New("the credential store does not keep inline policy documents, so a Condition, a Deny or an action that is not one of S3 would not be applied")
)

// UnreadableIdentitiesError is returned by LoadConfiguration together with a
// configuration that lacks only the identities of these files, whose names may
// differ. That configuration must not be saved: saving it deletes the files.
type UnreadableIdentitiesError struct {
	Files []string
	Err   error
}

func (e *UnreadableIdentitiesError) Error() string { return e.Err.Error() }

func (e *UnreadableIdentitiesError) Unwrap() error { return e.Err }

// CredentialStoreTypeName represents the type name of a credential store
type CredentialStoreTypeName string

// Credential store name constants
const (
	StoreTypeMemory   CredentialStoreTypeName = "memory"
	StoreTypeFilerEtc CredentialStoreTypeName = "filer_etc"
	StoreTypePostgres CredentialStoreTypeName = "postgres"
	StoreTypeGrpc     CredentialStoreTypeName = "grpc"
)

// CredentialStore defines the interface for user credential storage and retrieval
type CredentialStore interface {
	// GetName returns the name of the credential store implementation
	GetName() CredentialStoreTypeName

	// Initialize initializes the credential store with configuration
	Initialize(configuration util.Configuration, prefix string) error

	// LoadConfiguration loads the entire S3 API configuration
	LoadConfiguration(ctx context.Context) (*iam_pb.S3ApiConfiguration, error)

	// SaveConfiguration saves the entire S3 API configuration
	SaveConfiguration(ctx context.Context, config *iam_pb.S3ApiConfiguration) error

	// CreateUser creates a new user with the given identity
	CreateUser(ctx context.Context, identity *iam_pb.Identity) error

	// GetUser retrieves a user by username
	GetUser(ctx context.Context, username string) (*iam_pb.Identity, error)

	// UpdateUser updates an existing user
	UpdateUser(ctx context.Context, username string, identity *iam_pb.Identity) error

	// DeleteUser removes a user by username
	DeleteUser(ctx context.Context, username string) error

	// ListUsers returns all usernames
	ListUsers(ctx context.Context) ([]string, error)

	// GetUserByAccessKey retrieves a user by access key
	GetUserByAccessKey(ctx context.Context, accessKey string) (*iam_pb.Identity, error)

	// CreateAccessKey creates a new access key for a user
	CreateAccessKey(ctx context.Context, username string, credential *iam_pb.Credential) error

	// DeleteAccessKey removes an access key for a user
	DeleteAccessKey(ctx context.Context, username string, accessKey string) error

	// Policy Management
	GetPolicies(ctx context.Context) (map[string]policy_engine.PolicyDocument, error)
	// ListPolicyNames returns the names of all policies
	ListPolicyNames(ctx context.Context) ([]string, error)
	// PutPolicy creates or replaces a policy document.
	PutPolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error
	DeletePolicy(ctx context.Context, name string) error
	GetPolicy(ctx context.Context, name string) (*policy_engine.PolicyDocument, error)

	// Service Account Management
	CreateServiceAccount(ctx context.Context, sa *iam_pb.ServiceAccount) error
	UpdateServiceAccount(ctx context.Context, id string, sa *iam_pb.ServiceAccount) error
	DeleteServiceAccount(ctx context.Context, id string) error
	GetServiceAccount(ctx context.Context, id string) (*iam_pb.ServiceAccount, error)
	ListServiceAccounts(ctx context.Context) ([]*iam_pb.ServiceAccount, error)
	GetServiceAccountByAccessKey(ctx context.Context, accessKey string) (*iam_pb.ServiceAccount, error)

	// User Policy Attachment Management
	// AttachUserPolicy attaches a managed policy to a user by policy name
	AttachUserPolicy(ctx context.Context, username string, policyName string) error
	// DetachUserPolicy detaches a managed policy from a user
	DetachUserPolicy(ctx context.Context, username string, policyName string) error
	// ListAttachedUserPolicies returns the list of policy names attached to a user
	ListAttachedUserPolicies(ctx context.Context, username string) ([]string, error)

	// Group Management
	CreateGroup(ctx context.Context, group *iam_pb.Group) error
	GetGroup(ctx context.Context, groupName string) (*iam_pb.Group, error)
	DeleteGroup(ctx context.Context, groupName string) error
	ListGroups(ctx context.Context) ([]string, error)
	UpdateGroup(ctx context.Context, group *iam_pb.Group) error

	// Shutdown performs cleanup when the store is being shut down
	Shutdown()
}

// AccessKeyInfo represents access key information with metadata
type AccessKeyInfo struct {
	AccessKey string    `json:"accessKey"`
	SecretKey string    `json:"secretKey"`
	Username  string    `json:"username"`
	CreatedAt time.Time `json:"createdAt"`
}

// UserCredentials represents a user's credentials and metadata
type UserCredentials struct {
	Username    string               `json:"username"`
	Email       string               `json:"email"`
	Account     *iam_pb.Account      `json:"account,omitempty"`
	Credentials []*iam_pb.Credential `json:"credentials"`
	Actions     []string             `json:"actions"`
	CreatedAt   time.Time            `json:"createdAt"`
	UpdatedAt   time.Time            `json:"updatedAt"`
}

// PolicyManager interface for managing IAM policies
type PolicyManager interface {
	GetPolicies(ctx context.Context) (map[string]policy_engine.PolicyDocument, error)
	// CreatePolicy answers ErrPolicyAlreadyExists, and changes nothing, if there is one of the name.
	CreatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error
	UpdatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error
	DeletePolicy(ctx context.Context, name string) error
	GetPolicy(ctx context.Context, name string) (*policy_engine.PolicyDocument, error)
}

// ErrPolicyDetailsNotKept answers for a store that is no PolicyDetailsStore.
var ErrPolicyDetailsNotKept = errors.New("the credential store does not keep the description and the tags of policies")

// getPolicyDetails returns the details of a policy, none if the store does not keep them.
func getPolicyDetails(ctx context.Context, store CredentialStore, name string) (PolicyDetails, error) {
	if store, ok := store.(PolicyDetailsStore); ok {
		return store.GetPolicyDetails(ctx, name)
	}
	document, err := store.GetPolicy(ctx, name)
	if err == nil && document == nil {
		err = ErrPolicyNotFound
	}
	return PolicyDetails{}, err
}

func changePolicyDetails(ctx context.Context, store CredentialStore, name string, change func(details *PolicyDetails) error) error {
	if store, ok := store.(PolicyDetailsStore); ok {
		return store.ChangePolicyDetails(ctx, name, change)
	}
	if _, err := getPolicyDetails(ctx, store, name); err != nil {
		return err
	}
	return ErrPolicyDetailsNotKept
}

// PolicyDetails is what a managed policy has besides its document.
type PolicyDetails struct {
	Description string            `json:"description,omitempty"`
	Tags        []*iam_pb.UserTag `json:"tags,omitempty"`
}

// PolicyDetailsStore is an optional interface for credential stores that keep the details of
// managed policies. A policy keeps them when its document is replaced, and they go with it when
// it is deleted.
type PolicyDetailsStore interface {
	// CreatePolicyWithDetails stores a policy together with its details. It answers
	// ErrPolicyAlreadyExists if there is one of the name, which stays as it is.
	CreatePolicyWithDetails(ctx context.Context, name string, document policy_engine.PolicyDocument, details PolicyDetails) error
	// GetPolicyDetails answers ErrPolicyNotFound if there is no such policy.
	GetPolicyDetails(ctx context.Context, name string) (PolicyDetails, error)
	// ChangePolicyDetails saves what change makes of the details of a policy. change runs again
	// if another server was faster, and must not use the store.
	ChangePolicyDetails(ctx context.Context, name string, change func(details *PolicyDetails) error) error
}

// unkeptPolicyError answers for a store that cannot keep an inline policy
// document. The actions an identity gets from the document stand in for it, and
// they hold no conditions and no denials, so a document with one must be refused.
func unkeptPolicyError(document policy_engine.PolicyDocument) error {
	for _, statement := range document.Statement {
		if len(statement.Condition) > 0 || statement.Effect == policy_engine.PolicyEffectDeny {
			return ErrPolicyNotKept
		}
	}
	return nil
}

// RecordChanger is an optional interface for credential stores that several servers write.
// change gets a user or a group as it is stored, and what it makes of it is saved only over
// that: if another server has changed the record meanwhile, change runs again on the new one.
type RecordChanger interface {
	ChangeUser(ctx context.Context, username string, change func(identity *iam_pb.Identity) error) error
	ChangeGroup(ctx context.Context, groupName string, change func(group *iam_pb.Group) error) error
}

func changeUser(ctx context.Context, store CredentialStore, username string, change func(identity *iam_pb.Identity) error) error {
	if changer, ok := store.(RecordChanger); ok {
		return changer.ChangeUser(ctx, username, change)
	}
	stored, err := store.GetUser(ctx, username)
	if err != nil {
		return err
	}
	identity := proto.Clone(stored).(*iam_pb.Identity)
	if err := change(identity); err != nil {
		return err
	}
	return store.UpdateUser(ctx, username, identity)
}

func changeGroup(ctx context.Context, store CredentialStore, groupName string, change func(group *iam_pb.Group) error) error {
	if changer, ok := store.(RecordChanger); ok {
		return changer.ChangeGroup(ctx, groupName, change)
	}
	stored, err := store.GetGroup(ctx, groupName)
	if err != nil {
		return err
	}
	group := proto.Clone(stored).(*iam_pb.Group)
	if err := change(group); err != nil {
		return err
	}
	return store.UpdateGroup(ctx, group)
}

// InlinePolicyStore is an optional interface for credential stores that support
// per-user inline policy storage. Stores that implement this interface preserve
// the exact policy document submitted via PutUserPolicy, enabling lossless
// round-trips through GetUserPolicy.
type InlinePolicyStore interface {
	PutUserInlinePolicy(ctx context.Context, userName, policyName string, document policy_engine.PolicyDocument) error
	GetUserInlinePolicy(ctx context.Context, userName, policyName string) (*policy_engine.PolicyDocument, error)
	DeleteUserInlinePolicy(ctx context.Context, userName, policyName string) error
	ListUserInlinePolicies(ctx context.Context, userName string) ([]string, error)
}

// GroupInlinePolicyStore is an optional interface for credential stores that
// support per-group inline policy storage. Mirrors InlinePolicyStore so the
// IAM API can persist group-attached inline policies without writing a
// shared filer file.
type GroupInlinePolicyStore interface {
	PutGroupInlinePolicy(ctx context.Context, groupName, policyName string, document policy_engine.PolicyDocument) error
	GetGroupInlinePolicy(ctx context.Context, groupName, policyName string) (*policy_engine.PolicyDocument, error)
	DeleteGroupInlinePolicy(ctx context.Context, groupName, policyName string) error
	ListGroupInlinePolicies(ctx context.Context, groupName string) ([]string, error)
}

// InlinePoliciesLoader is an optional interface for credential stores that can
// bulk-load every user inline policy in a single round trip.
type InlinePoliciesLoader interface {
	LoadInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error)
}

// GroupInlinePoliciesLoader is an optional interface for credential stores
// that can bulk-load every group inline policy in a single round trip.
type GroupInlinePoliciesLoader interface {
	LoadGroupInlinePolicies(ctx context.Context) (map[string]map[string]policy_engine.PolicyDocument, error)
}

// UserRenamer is an optional interface for credential stores that can
// atomically rename a user along with all rows that reference the old
// username (credentials, inline policies, etc). Backends with referential
// integrity (e.g. PostgreSQL with ON DELETE CASCADE foreign keys on
// user_inline_policies) MUST implement this so the IAM rename path can
// move the dependents within a single transaction; copying them via
// per-row Put / Get / Delete calls would violate the FK at statement
// time because the new user row does not yet exist.
type UserRenamer interface {
	RenameUser(ctx context.Context, oldName, newName string) error
}

// Stores holds all available credential store implementations
var Stores []CredentialStore
