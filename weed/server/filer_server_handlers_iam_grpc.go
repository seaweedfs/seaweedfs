package weed_server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// IamGrpcServer implements the IAM gRPC service on the filer.
// When jwt.filer_signing.key is set, every RPC requires a Bearer token signed
// with it; otherwise RPCs run unauthenticated, except the OIDC provider and
// role RPCs, which are refused. The key gates only this service: the filer RPCs
// on the same port can still read and write the IAM store under /etc/iam.
// Protect a filer gRPC port reachable by untrusted clients with [grpc.filer] mTLS.
type IamGrpcServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer
	credentialManager *credential.CredentialManager
	adminGuard        *security.Guard
	oidcProviderStore integration.OIDCProviderStore
	roleStore         integration.RoleStore
	// groupMu is held by the RPCs that write groups, from the check of what is stored to the last
	// write. Nothing done under it may call this service.
	groupMu sync.Mutex
}

// NewIamGrpcServer creates a new IAM gRPC server. If adminGuard has no write
// signing key the service runs unauthenticated; otherwise every RPC requires a
// Bearer token signed with that key or its previous key. The guard's keys
// follow the filer's reloads.
func NewIamGrpcServer(credentialManager *credential.CredentialManager, adminGuard *security.Guard) *IamGrpcServer {
	return &IamGrpcServer{
		credentialManager: credentialManager,
		adminGuard:        adminGuard,
	}
}

// checkAdminAuth verifies the caller presented a Bearer token signed by the
// filer's write-signing key. It is invoked at the top of every IAM RPC.
// When no signing key is configured the service runs unauthenticated and this
// check is a no-op.
func (s *IamGrpcServer) checkAdminAuth(ctx context.Context) error {
	signingKey, previousSigningKey := s.adminGuard.VerificationKeys(true)
	if len(signingKey) == 0 {
		return nil
	}
	return security.CheckGrpcAdminToken(ctx, signingKey, previousSigningKey)
}

//////////////////////////////////////////////////
// Configuration Management

func (s *IamGrpcServer) GetConfiguration(ctx context.Context, req *iam_pb.GetConfigurationRequest) (*iam_pb.GetConfigurationResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("GetConfiguration")

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	config, err := s.credentialManager.LoadConfiguration(ctx)
	if err != nil {
		glog.Errorf("Failed to load configuration: %v", err)
		return nil, err
	}

	return &iam_pb.GetConfigurationResponse{
		Configuration: config,
	}, nil
}

func (s *IamGrpcServer) PutConfiguration(ctx context.Context, req *iam_pb.PutConfigurationRequest) (*iam_pb.PutConfigurationResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("PutConfiguration")

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	if req.Configuration == nil {
		return nil, status.Errorf(codes.InvalidArgument, "configuration is nil")
	}

	s.groupMu.Lock()
	defer s.groupMu.Unlock()
	if err := s.clearNewGroups(ctx, req.Configuration.Groups); err != nil {
		glog.Errorf("Failed to save configuration: %v", err)
		return nil, err
	}
	if err := s.clearNewUsers(ctx, req.Configuration.Identities); err != nil {
		glog.Errorf("Failed to save configuration: %v", err)
		return nil, err
	}

	err := s.credentialManager.SaveConfiguration(ctx, req.Configuration)
	if err != nil {
		if errors.Is(err, credential.ErrAccessKeyInUse) {
			return nil, status.Error(codes.AlreadyExists, err.Error())
		}
		glog.Errorf("Failed to save configuration: %v", err)
		return nil, err
	}

	return &iam_pb.PutConfigurationResponse{}, nil
}

// clearNewGroups removes the inline policies that earlier groups left under the names of new
// groups. It runs before the save, which tells the S3 servers of the groups. A group that is there
// already keeps its policies. It fails if it cannot tell whether a group with policies is new.
func (s *IamGrpcServer) clearNewGroups(ctx context.Context, groups []*iam_pb.Group) error {
	if len(groups) == 0 {
		return nil
	}
	// Loaded before the groups are: a policy that is added later is not a leftover.
	inline, err := s.credentialManager.LoadAllGroupInlinePolicies(ctx)
	if err != nil {
		return fmt.Errorf("load group inline policies: %w", err)
	}
	if len(inline) == 0 {
		return nil
	}
	listed, err := s.credentialManager.ListGroups(ctx)
	if err != nil {
		return fmt.Errorf("list groups: %w", err)
	}
	var names []string
	for _, g := range groups {
		name := strings.TrimSpace(g.GetName()) // as the filer store saves it
		if len(inline[name]) > 0 && !slices.Contains(listed, name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	// A group that is not listed can still be in the legacy file.
	stored, err := s.credentialManager.LoadConfiguration(ctx)
	if err != nil {
		return fmt.Errorf("groups %q have inline policies, and whether they are new is unknown: %w", names, err)
	}
	for _, name := range names {
		if slices.ContainsFunc(stored.Groups, func(g *iam_pb.Group) bool { return strings.TrimSpace(g.Name) == name }) {
			continue
		}
		for policyName := range inline[name] {
			if err := s.credentialManager.DeleteGroupInlinePolicy(ctx, name, policyName); err != nil {
				return fmt.Errorf("remove inline policy %s of an earlier group %s: %w", policyName, name, err)
			}
		}
	}
	return nil
}

// clearNewUsers is clearNewGroups for users. Their groups and service accounts are in the
// configuration that is about to be saved.
func (s *IamGrpcServer) clearNewUsers(ctx context.Context, identities []*iam_pb.Identity) error {
	inline, err := s.credentialManager.LoadAllInlinePolicies(ctx)
	if err != nil {
		return fmt.Errorf("load inline policies: %w", err)
	}
	if len(inline) == 0 {
		return nil
	}
	listed, err := s.credentialManager.ListUsers(ctx)
	if err != nil {
		return fmt.Errorf("list users: %w", err)
	}
	for _, ident := range identities {
		if len(inline[ident.GetName()]) == 0 || slices.Contains(listed, ident.Name) {
			continue
		}
		if err := s.credentialManager.ClearUserLeftovers(ctx, ident.Name); err != nil {
			return err
		}
	}
	return nil
}

//////////////////////////////////////////////////
// Group Management

// ChangeGroup creates, changes or deletes one group, if it is stored as the caller has read it.
func (s *IamGrpcServer) ChangeGroup(ctx context.Context, req *iam_pb.ChangeGroupRequest) (*iam_pb.ChangeGroupResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	stored, group := req.GetStored(), req.GetGroup()
	name := stored.GetName()
	if stored == nil {
		name = group.GetName()
	}
	if name == "" {
		return nil, status.Errorf(codes.InvalidArgument, "a group with a name is required")
	}
	if group != nil && group.Name != name {
		return nil, status.Errorf(codes.InvalidArgument, "group %s cannot be renamed", name)
	}
	glog.V(4).Infof("IAM: Filer.ChangeGroup %s", name)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	s.groupMu.Lock()
	defer s.groupMu.Unlock()
	errChanged := status.Errorf(codes.Aborted, "group %s was changed meanwhile", name)
	var err error
	switch {
	case stored == nil:
		if err = s.clearNewGroups(ctx, []*iam_pb.Group{group}); err == nil {
			err = s.credentialManager.CreateGroup(ctx, group)
		}
	case group == nil:
		var current *iam_pb.Group
		if current, err = s.credentialManager.GetGroup(ctx, name); err == nil {
			if !proto.Equal(current, stored) {
				return nil, errChanged
			}
			err = s.credentialManager.DeleteGroup(ctx, name)
		}
	default:
		err = s.credentialManager.ChangeGroup(ctx, name, func(current *iam_pb.Group) error {
			if !proto.Equal(current, stored) {
				return errChanged
			}
			proto.Reset(current)
			proto.Merge(current, group)
			return nil
		})
	}
	switch {
	case err == nil:
		return &iam_pb.ChangeGroupResponse{}, nil
	case errors.Is(err, credential.ErrGroupAlreadyExists), errors.Is(err, credential.ErrGroupNotFound), status.Code(err) == codes.Aborted:
		return nil, errChanged
	case errors.Is(err, credential.ErrInvalidName):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	glog.Errorf("Failed to change group %s: %v", name, err)
	return nil, status.Errorf(codes.Internal, "failed to change group %s: %v", name, err)
}

//////////////////////////////////////////////////
// User Management

func (s *IamGrpcServer) CreateUser(ctx context.Context, req *iam_pb.CreateUserRequest) (*iam_pb.CreateUserResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.Identity == nil {
		return nil, status.Errorf(codes.InvalidArgument, "identity is required")
	}
	glog.V(4).Infof("IAM: Filer.CreateUser %s", req.Identity.Name)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	s.groupMu.Lock()
	defer s.groupMu.Unlock()
	err := s.credentialManager.CreateUser(ctx, req.Identity)
	if err != nil {
		if err == credential.ErrUserAlreadyExists {
			return nil, status.Errorf(codes.AlreadyExists, "user %s already exists", req.Identity.Name)
		}
		if errors.Is(err, credential.ErrInvalidName) {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		if errors.Is(err, credential.ErrAccessKeyInUse) {
			return nil, status.Error(codes.AlreadyExists, err.Error())
		}
		glog.Errorf("Failed to create user %s: %v", req.Identity.Name, err)
		return nil, status.Errorf(codes.Internal, "failed to create user: %v", err)
	}

	return &iam_pb.CreateUserResponse{}, nil
}

func (s *IamGrpcServer) GetUser(ctx context.Context, req *iam_pb.GetUserRequest) (*iam_pb.GetUserResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("GetUser: %s", req.Username)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	identity, err := s.credentialManager.GetUser(ctx, req.Username)
	if err != nil {
		if err == credential.ErrUserNotFound {
			// Fall back to static identities (loaded from -s3.config file)
			if si := s.credentialManager.GetStaticIdentity(req.Username); si != nil {
				return &iam_pb.GetUserResponse{Identity: si}, nil
			}
			return nil, status.Errorf(codes.NotFound, "user %s not found", req.Username)
		}
		glog.Errorf("Failed to get user %s: %v", req.Username, err)
		return nil, status.Errorf(codes.Internal, "failed to get user: %v", err)
	}

	return &iam_pb.GetUserResponse{
		Identity: identity,
	}, nil
}

// updateUserIfStored updates a user that is stored as the request says.
func (s *IamGrpcServer) updateUserIfStored(ctx context.Context, req *iam_pb.UpdateUserRequest) (*iam_pb.UpdateUserResponse, error) {
	if req.Identity.Name != req.Username {
		return nil, status.Errorf(codes.InvalidArgument, "user %s cannot be renamed by a conditional update", req.Username)
	}
	err := s.credentialManager.ChangeUser(ctx, req.Username, func(stored *iam_pb.Identity) error {
		if !proto.Equal(stored, req.Stored) {
			return status.Errorf(codes.Aborted, "user %s was changed meanwhile", req.Username)
		}
		proto.Reset(stored)
		proto.Merge(stored, req.Identity)
		return nil
	})
	switch {
	case err == nil:
		return &iam_pb.UpdateUserResponse{}, nil
	case status.Code(err) == codes.Aborted:
		return nil, err
	case errors.Is(err, credential.ErrUserNotFound):
		return nil, status.Errorf(codes.NotFound, "user %s not found", req.Username)
	}
	glog.Errorf("Failed to update user %s: %v", req.Username, err)
	return nil, status.Errorf(codes.Internal, "failed to update user: %v", err)
}

func (s *IamGrpcServer) UpdateUser(ctx context.Context, req *iam_pb.UpdateUserRequest) (*iam_pb.UpdateUserResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.Identity == nil {
		return nil, status.Errorf(codes.InvalidArgument, "identity is required")
	}
	glog.V(4).Infof("IAM: Filer.UpdateUser %s", req.Username)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}
	if req.Stored != nil {
		return s.updateUserIfStored(ctx, req)
	}

	var err error
	if newName := req.Identity.Name; newName != "" && newName != req.Username {
		s.groupMu.Lock()
		defer s.groupMu.Unlock()
		err = s.renameUser(ctx, req.Username, req.Identity)
	} else {
		err = s.credentialManager.UpdateUser(ctx, req.Username, req.Identity)
	}
	if err != nil {
		if err == credential.ErrUserNotFound {
			return nil, status.Errorf(codes.NotFound, "user %s not found", req.Username)
		}
		if errors.Is(err, credential.ErrUserAlreadyExists) {
			return nil, status.Errorf(codes.AlreadyExists, "user %s already exists", req.Identity.Name)
		}
		if errors.Is(err, credential.ErrInvalidName) {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		if errors.Is(err, credential.ErrAccessKeyInUse) {
			return nil, status.Error(codes.AlreadyExists, err.Error())
		}
		glog.Errorf("Failed to update user %s: %v", req.Username, err)
		return nil, status.Errorf(codes.Internal, "failed to update user: %v", err)
	}

	return &iam_pb.UpdateUserResponse{}, nil
}

// renameUser takes the inline policies along: the grpc store does not show them to the caller.
// What a free name has already stays. It can be what the caller has moved there.
func (s *IamGrpcServer) renameUser(ctx context.Context, username string, identity *iam_pb.Identity) error {
	if err := credential.ValidateUserOrGroupName(identity.Name); err != nil {
		return err
	}
	if _, err := s.credentialManager.GetUser(ctx, username); err != nil {
		return err
	}
	if taken, err := s.credentialManager.HasUser(ctx, identity.Name); err != nil {
		return err
	} else if taken {
		return credential.ErrUserAlreadyExists
	}
	if s.credentialManager.GetStoreName() == string(credential.StoreTypePostgres) {
		// It moves the inline policies with the user, and takes none for a name without one.
		return s.credentialManager.UpdateUser(ctx, username, identity)
	}
	policyNames, err := s.credentialManager.ListUserInlinePolicies(ctx, username)
	if err != nil {
		return fmt.Errorf("list inline policies: %w", err)
	}
	for _, policyName := range policyNames {
		doc, err := s.credentialManager.GetUserInlinePolicy(ctx, username, policyName)
		if err != nil {
			return fmt.Errorf("read inline policy %s: %w", policyName, err)
		}
		if doc == nil {
			continue
		}
		if err := s.credentialManager.PutUserInlinePolicy(ctx, identity.Name, policyName, *doc); err != nil {
			return fmt.Errorf("copy inline policy %s: %w", policyName, err)
		}
	}
	if err := s.credentialManager.UpdateUser(ctx, username, identity); err != nil {
		return err
	}
	if _, err := s.credentialManager.GetUser(ctx, username); !errors.Is(err, credential.ErrUserNotFound) {
		return err // another server has given the old name to a new user
	}
	for _, policyName := range policyNames {
		if err := s.credentialManager.DeleteUserInlinePolicy(ctx, username, policyName); err != nil {
			return fmt.Errorf("remove inline policy %s from the old name: %w", policyName, err)
		}
	}
	return nil
}

func (s *IamGrpcServer) DeleteUser(ctx context.Context, req *iam_pb.DeleteUserRequest) (*iam_pb.DeleteUserResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("IAM: Filer.DeleteUser %s", req.Username)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	s.groupMu.Lock()
	defer s.groupMu.Unlock()
	err := s.credentialManager.DeleteUser(ctx, req.Username)
	if err != nil {
		if err == credential.ErrUserNotFound {
			return nil, status.Errorf(codes.NotFound, "user %s not found", req.Username)
		}
		if errors.Is(err, credential.ErrUserHasServiceAccounts) {
			return nil, status.Error(codes.FailedPrecondition, err.Error()) // the grpc store reads the message
		}
		glog.Errorf("Failed to delete user %s: %v", req.Username, err)
		return nil, status.Errorf(codes.Internal, "failed to delete user: %v", err)
	}

	return &iam_pb.DeleteUserResponse{}, nil
}

func (s *IamGrpcServer) ListUsers(ctx context.Context, req *iam_pb.ListUsersRequest) (*iam_pb.ListUsersResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("ListUsers")

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	usernames, err := s.credentialManager.ListUsers(ctx)
	if err != nil {
		glog.Errorf("Failed to list users: %v", err)
		return nil, err
	}

	// Merge static identities (from -s3.config file) into the result
	staticNames := s.credentialManager.GetStaticUsernames()
	if len(staticNames) > 0 {
		dynamicSet := make(map[string]bool, len(usernames))
		for _, name := range usernames {
			dynamicSet[name] = true
		}
		for _, name := range staticNames {
			if !dynamicSet[name] {
				usernames = append(usernames, name)
			}
		}
	}

	return &iam_pb.ListUsersResponse{
		Usernames: usernames,
	}, nil
}

//////////////////////////////////////////////////
// Access Key Management

func (s *IamGrpcServer) CreateAccessKey(ctx context.Context, req *iam_pb.CreateAccessKeyRequest) (*iam_pb.CreateAccessKeyResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.Credential == nil {
		return nil, status.Errorf(codes.InvalidArgument, "credential is required")
	}
	glog.V(4).Infof("CreateAccessKey for user: %s", req.Username)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	err := s.credentialManager.CreateAccessKey(ctx, req.Username, req.Credential)
	if err != nil {
		if err == credential.ErrUserNotFound {
			return nil, status.Errorf(codes.NotFound, "user %s not found", req.Username)
		}
		if errors.Is(err, credential.ErrAccessKeyInUse) {
			return nil, status.Error(codes.AlreadyExists, err.Error())
		}
		glog.Errorf("Failed to create access key for user %s: %v", req.Username, err)
		return nil, status.Errorf(codes.Internal, "failed to create access key: %v", err)
	}

	return &iam_pb.CreateAccessKeyResponse{}, nil
}

func (s *IamGrpcServer) DeleteAccessKey(ctx context.Context, req *iam_pb.DeleteAccessKeyRequest) (*iam_pb.DeleteAccessKeyResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("DeleteAccessKey: %s for user: %s", req.AccessKey, req.Username)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	err := s.credentialManager.DeleteAccessKey(ctx, req.Username, req.AccessKey)
	if err != nil {
		if err == credential.ErrUserNotFound {
			return nil, status.Errorf(codes.NotFound, "user %s not found", req.Username)
		}
		if err == credential.ErrAccessKeyNotFound {
			return nil, status.Errorf(codes.NotFound, "access key %s not found", req.AccessKey)
		}
		glog.Errorf("Failed to delete access key %s for user %s: %v", req.AccessKey, req.Username, err)
		return nil, status.Errorf(codes.Internal, "failed to delete access key: %v", err)
	}

	return &iam_pb.DeleteAccessKeyResponse{}, nil
}

func (s *IamGrpcServer) GetUserByAccessKey(ctx context.Context, req *iam_pb.GetUserByAccessKeyRequest) (*iam_pb.GetUserByAccessKeyResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("GetUserByAccessKey: %s", req.AccessKey)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	identity, err := s.credentialManager.GetUserByAccessKey(ctx, req.AccessKey)
	if err != nil {
		if err == credential.ErrAccessKeyNotFound {
			return nil, status.Errorf(codes.NotFound, "access key %s not found", req.AccessKey)
		}
		glog.Errorf("Failed to get user by access key %s: %v", req.AccessKey, err)
		return nil, status.Errorf(codes.Internal, "failed to get user: %v", err)
	}

	return &iam_pb.GetUserByAccessKeyResponse{
		Identity: identity,
	}, nil
}

//////////////////////////////////////////////////
// Policy Management

func (s *IamGrpcServer) PutPolicy(ctx context.Context, req *iam_pb.PutPolicyRequest) (*iam_pb.PutPolicyResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("IAM: Filer.PutPolicy %s", req.Name)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	if req.Name == "" {
		return nil, status.Errorf(codes.InvalidArgument, "policy name is required")
	}
	if err := credential.ValidatePolicyName(req.Name); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if req.Content == "" {
		return nil, status.Errorf(codes.InvalidArgument, "policy content is required")
	}

	var policy policy_engine.SubmittedPolicy
	err := json.Unmarshal([]byte(req.Content), &policy)
	if err == nil {
		err = policy_engine.ValidatePolicy(&policy.PolicyDocument)
	}
	if err != nil {
		glog.Errorf("Refused policy %s: %v", req.Name, err)
		return nil, status.Errorf(codes.InvalidArgument, "policy %s: %v", req.Name, err)
	}

	put := s.credentialManager.PutPolicy
	if req.CreateOnly {
		put = s.credentialManager.CreatePolicy
	}
	err = put(ctx, req.Name, policy.PolicyDocument)
	if errors.Is(err, credential.ErrPolicyAlreadyExists) {
		return nil, status.Errorf(codes.AlreadyExists, "policy %s already exists", req.Name)
	}
	if err != nil {
		glog.Errorf("Failed to put policy %s: %v", req.Name, err)
		return nil, err
	}

	return &iam_pb.PutPolicyResponse{}, nil
}

func (s *IamGrpcServer) GetPolicy(ctx context.Context, req *iam_pb.GetPolicyRequest) (*iam_pb.GetPolicyResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("GetPolicy: %s", req.Name)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	policy, err := s.credentialManager.GetPolicy(ctx, req.Name)
	if err != nil {
		glog.Errorf("Failed to get policy %s: %v", req.Name, err)
		return nil, err
	}

	if policy == nil {
		return nil, status.Errorf(codes.NotFound, "policy %s not found", req.Name)
	}

	jsonBytes, err := json.Marshal(policy)
	if err != nil {
		glog.Errorf("Failed to marshal policy %s: %v", req.Name, err)
		return nil, err
	}

	return &iam_pb.GetPolicyResponse{
		Name:    req.Name,
		Content: string(jsonBytes),
	}, nil
}

func (s *IamGrpcServer) ListPolicies(ctx context.Context, req *iam_pb.ListPoliciesRequest) (*iam_pb.ListPoliciesResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("ListPolicies")

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	policiesData, err := s.credentialManager.GetPolicies(ctx)
	if err != nil {
		glog.Errorf("Failed to list policies: %v", err)
		return nil, err
	}
	return policiesResponse(policiesData)
}

func policiesResponse(policiesData map[string]policy_engine.PolicyDocument) (*iam_pb.ListPoliciesResponse, error) {
	var policies []*iam_pb.Policy
	for name, policy := range policiesData {
		jsonBytes, err := json.Marshal(policy)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to marshal policy %s: %v", name, err)
		}
		policies = append(policies, &iam_pb.Policy{
			Name:    name,
			Content: string(jsonBytes),
		})
	}

	return &iam_pb.ListPoliciesResponse{
		Policies: policies,
	}, nil
}

func (s *IamGrpcServer) ListUserInlinePolicies(ctx context.Context, req *iam_pb.ListUserInlinePoliciesRequest) (*iam_pb.ListPoliciesResponse, error) {
	return s.listInlinePolicies(ctx, req.GetUsername(), s.credentialManager.ReadUserInlinePolicies)
}

func (s *IamGrpcServer) ListGroupInlinePolicies(ctx context.Context, req *iam_pb.ListGroupInlinePoliciesRequest) (*iam_pb.ListPoliciesResponse, error) {
	return s.listInlinePolicies(ctx, req.GetGroupName(), s.credentialManager.ReadGroupInlinePolicies)
}

func (s *IamGrpcServer) listInlinePolicies(ctx context.Context, owner string, read func(ctx context.Context, owner string) (map[string]policy_engine.PolicyDocument, error)) (*iam_pb.ListPoliciesResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if owner == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name is required")
	}
	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}
	policiesData, err := read(ctx, owner)
	if err != nil {
		glog.Errorf("Failed to list inline policies of %s: %v", owner, err)
		return nil, status.Errorf(codes.Internal, "failed to list inline policies: %v", err)
	}
	return policiesResponse(policiesData)
}

func (s *IamGrpcServer) DeletePolicy(ctx context.Context, req *iam_pb.DeletePolicyRequest) (*iam_pb.DeletePolicyResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("DeletePolicy: %s", req.Name)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	// Users, groups and roles attach policies by name; deleting one still attached
	// would let a policy created later under that name take effect on them.
	users, groups, err := s.credentialManager.PolicyAttachments(ctx, req.Name)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "check policy attachments: %v", err)
	}
	if len(users) > 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "policy %s is attached to user %s", req.Name, users[0])
	}
	if len(groups) > 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "policy %s is attached to group %s", req.Name, groups[0])
	}
	if s.roleStore != nil {
		roles, err := integration.RolesAttachingPolicy(ctx, s.roleStore, req.Name)
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "check role attachments: %v", err)
		}
		if len(roles) > 0 {
			return nil, status.Errorf(codes.FailedPrecondition, "policy %s is attached to role %s", req.Name, roles[0])
		}
	}

	err = s.credentialManager.DeletePolicy(ctx, req.Name)
	if err != nil {
		glog.Errorf("Failed to delete policy %s: %v", req.Name, err)
		return nil, err
	}

	return &iam_pb.DeletePolicyResponse{}, nil
}

//////////////////////////////////////////////////
// Service Account Management

func (s *IamGrpcServer) CreateServiceAccount(ctx context.Context, req *iam_pb.CreateServiceAccountRequest) (*iam_pb.CreateServiceAccountResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ServiceAccount == nil {
		return nil, status.Errorf(codes.InvalidArgument, "service account is required")
	}
	if err := credential.ValidateServiceAccountId(req.ServiceAccount.Id); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	glog.V(4).Infof("CreateServiceAccount: %s", req.ServiceAccount.Id)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	err := s.credentialManager.CreateServiceAccount(ctx, req.ServiceAccount)
	if err != nil {
		if errors.Is(err, credential.ErrAccessKeyInUse) {
			return nil, status.Error(codes.AlreadyExists, err.Error())
		}
		glog.Errorf("Failed to create service account %s: %v", req.ServiceAccount.Id, err)
		return nil, status.Errorf(codes.Internal, "failed to create service account: %v", err)
	}

	return &iam_pb.CreateServiceAccountResponse{}, nil
}

func (s *IamGrpcServer) UpdateServiceAccount(ctx context.Context, req *iam_pb.UpdateServiceAccountRequest) (*iam_pb.UpdateServiceAccountResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ServiceAccount == nil {
		return nil, status.Errorf(codes.InvalidArgument, "service account is required")
	}
	glog.V(4).Infof("UpdateServiceAccount: %s", req.Id)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	err := s.credentialManager.UpdateServiceAccount(ctx, req.Id, req.ServiceAccount)
	if err != nil {
		if errors.Is(err, credential.ErrAccessKeyInUse) {
			return nil, status.Error(codes.AlreadyExists, err.Error())
		}
		glog.Errorf("Failed to update service account %s: %v", req.Id, err)
		return nil, status.Errorf(codes.Internal, "failed to update service account: %v", err)
	}

	return &iam_pb.UpdateServiceAccountResponse{}, nil
}

func (s *IamGrpcServer) DeleteServiceAccount(ctx context.Context, req *iam_pb.DeleteServiceAccountRequest) (*iam_pb.DeleteServiceAccountResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("DeleteServiceAccount: %s", req.Id)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	err := s.credentialManager.DeleteServiceAccount(ctx, req.Id)
	if err != nil {
		if err == credential.ErrServiceAccountNotFound {
			return nil, status.Errorf(codes.NotFound, "service account %s not found", req.Id)
		}
		glog.Errorf("Failed to delete service account %s: %v", req.Id, err)
		return nil, status.Errorf(codes.Internal, "failed to delete service account: %v", err)
	}

	return &iam_pb.DeleteServiceAccountResponse{}, nil
}

func (s *IamGrpcServer) GetServiceAccount(ctx context.Context, req *iam_pb.GetServiceAccountRequest) (*iam_pb.GetServiceAccountResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("GetServiceAccount: %s", req.Id)

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	sa, err := s.credentialManager.GetServiceAccount(ctx, req.Id)
	if errors.Is(err, credential.ErrServiceAccountNotFound) {
		return nil, status.Errorf(codes.NotFound, "service account %s not found", req.Id)
	}
	if err != nil {
		glog.Errorf("Failed to get service account %s: %v", req.Id, err)
		return nil, status.Errorf(codes.Internal, "failed to get service account: %v", err)
	}

	if sa == nil {
		return nil, status.Errorf(codes.NotFound, "service account %s not found", req.Id)
	}

	return &iam_pb.GetServiceAccountResponse{
		ServiceAccount: sa,
	}, nil
}

func (s *IamGrpcServer) ListServiceAccounts(ctx context.Context, req *iam_pb.ListServiceAccountsRequest) (*iam_pb.ListServiceAccountsResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("ListServiceAccounts")

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	accounts, err := s.credentialManager.ListServiceAccounts(ctx)
	if err != nil {
		glog.Errorf("Failed to list service accounts: %v", err)
		return nil, status.Errorf(codes.Internal, "failed to list service accounts: %v", err)
	}

	return &iam_pb.ListServiceAccountsResponse{
		ServiceAccounts: accounts,
	}, nil
}

func (s *IamGrpcServer) GetServiceAccountByAccessKey(ctx context.Context, req *iam_pb.GetServiceAccountByAccessKeyRequest) (*iam_pb.GetServiceAccountByAccessKeyResponse, error) {
	if err := s.checkAdminAuth(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Errorf(codes.InvalidArgument, "request is required")
	}
	glog.V(4).Infof("GetServiceAccountByAccessKey: %s", req.AccessKey)
	if req.AccessKey == "" {
		return nil, status.Errorf(codes.InvalidArgument, "access key is required")
	}

	if s.credentialManager == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "credential manager is not configured")
	}

	sa, err := s.credentialManager.GetStore().GetServiceAccountByAccessKey(ctx, req.AccessKey)
	if err != nil {
		if err == credential.ErrAccessKeyNotFound {
			return nil, status.Errorf(codes.NotFound, "access key %s not found", req.AccessKey)
		}
		glog.Errorf("Failed to get service account by access key %s: %v", req.AccessKey, err)
		return nil, status.Errorf(codes.Internal, "failed to get service account: %v", err)
	}

	return &iam_pb.GetServiceAccountByAccessKeyResponse{
		ServiceAccount: sa,
	}, nil
}
