package dash

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
)

var (
	ErrAccessKeyInUse = errors.New("access key already in use")
	ErrUserNotFound   = errors.New("user not found")
	ErrInvalidInput   = errors.New("invalid input")

	// ErrUserHasServiceAccounts is returned when a user to be deleted still parents service accounts
	ErrUserHasServiceAccounts = errors.New("user has service accounts")
)

// CreateObjectStoreUser creates a new user using the credential manager
func (s *AdminServer) CreateObjectStoreUser(req CreateUserRequest) (*ObjectStoreUser, error) {
	if s.credentialManager == nil {
		return nil, fmt.Errorf("credential manager not available")
	}

	ctx := context.Background()

	// Create new identity
	newIdentity := &iam_pb.Identity{
		Name:        req.Username,
		Actions:     req.Actions,
		PolicyNames: req.PolicyNames,
	}

	// Add account if email is provided
	if req.Email != "" {
		newIdentity.Account = &iam_pb.Account{
			Id:           generateAccountId(),
			DisplayName:  req.Username,
			EmailAddress: req.Email,
		}
	}

	// Generate access key if requested
	var accessKey, secretKey string
	if req.GenerateKey {
		accessKey = generateAccessKey()
		secretKey = generateSecretKey()
		newIdentity.Credentials = []*iam_pb.Credential{
			{
				AccessKey: accessKey,
				SecretKey: secretKey,
			},
		}
	}

	// Create user using credential manager
	err := s.credentialManager.CreateUser(ctx, newIdentity)
	if err != nil {
		if err == credential.ErrUserAlreadyExists {
			return nil, fmt.Errorf("user %s already exists", req.Username)
		}
		return nil, fmt.Errorf("failed to create user: %w", err)
	}

	// Return created user
	user := &ObjectStoreUser{
		Username:    req.Username,
		Email:       req.Email,
		AccessKey:   accessKey,
		SecretKey:   secretKey,
		Permissions: req.Actions,
		PolicyNames: req.PolicyNames,
	}

	return user, nil
}

// UpdateObjectStoreUser updates an existing user
func (s *AdminServer) UpdateObjectStoreUser(username string, req UpdateUserRequest) (*ObjectStoreUser, error) {
	if s.credentialManager == nil {
		return nil, fmt.Errorf("credential manager not available")
	}

	ctx := context.Background()

	// Everything the request does not name stays, such as the user's status,
	// tags and service accounts.
	var identity *iam_pb.Identity
	var before []string
	err := s.credentialManager.ChangeUser(ctx, username, func(stored *iam_pb.Identity) error {
		identity = stored
		before = stored.Actions

		// Update actions if provided
		if req.Actions != nil {
			identity.Actions = req.Actions
		}
		// Always update policy names when present in request (even if empty to allow clearing)
		if req.PolicyNames != nil {
			identity.PolicyNames = req.PolicyNames
		}

		// Update email if provided
		if req.Email != "" {
			if identity.Account == nil {
				identity.Account = &iam_pb.Account{
					Id:          generateAccountId(),
					DisplayName: username,
				}
			}
			identity.Account.EmailAddress = req.Email
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, credential.ErrUserNotFound) {
			return nil, fmt.Errorf("user %s not found", username)
		}
		return nil, fmt.Errorf("failed to update user: %w", err)
	}

	// Return updated user
	user := &ObjectStoreUser{
		Username:    username,
		Email:       identity.GetAccount().GetEmailAddress(),
		Permissions: identity.Actions,
		PolicyNames: identity.PolicyNames,
	}

	// Get first access key for display
	if len(identity.Credentials) > 0 {
		user.AccessKey = identity.Credentials[0].AccessKey
		user.SecretKey = identity.Credentials[0].SecretKey
	}
	s.setAccessLeft(ctx, user, identity, before)

	return user, nil
}

// DeleteObjectStoreUser deletes a user using the credential manager
func (s *AdminServer) DeleteObjectStoreUser(username string) error {
	if s.credentialManager == nil {
		return fmt.Errorf("credential manager not available")
	}

	ctx := context.Background()

	// Like DeleteUser in the IAM API: a service account must not outlive its parent, or its
	// key works again as soon as a user with the same name is created.
	accounts, err := s.GetServiceAccounts(ctx, username)
	if err != nil {
		return err
	}
	if len(accounts) > 0 {
		return fmt.Errorf("cannot delete user %s: %w (%d). Delete service accounts first",
			username, ErrUserHasServiceAccounts, len(accounts))
	}

	// Delete user using credential manager
	err = s.credentialManager.DeleteUser(ctx, username)
	if err != nil {
		if err == credential.ErrUserNotFound {
			return fmt.Errorf("user %s not found", username)
		}
		return fmt.Errorf("failed to delete user: %w", err)
	}

	return nil
}

// GetObjectStoreUserDetails returns detailed information about a user
func (s *AdminServer) GetObjectStoreUserDetails(username string) (*UserDetails, error) {
	if s.credentialManager == nil {
		return nil, fmt.Errorf("credential manager not available")
	}

	ctx := context.Background()

	// Get user using credential manager (resolves static users via filer gRPC)
	identity, err := s.credentialManager.GetUser(ctx, username)
	if err != nil {
		if err == credential.ErrUserNotFound {
			return nil, fmt.Errorf("user %s not found", username)
		}
		return nil, fmt.Errorf("failed to get user: %w", err)
	}

	details := &UserDetails{
		Username:    username,
		Actions:     identity.Actions,
		PolicyNames: identity.PolicyNames,
	}

	// Set email from account if available
	if identity.Account != nil {
		details.Email = identity.Account.EmailAddress
	}

	groups, err := s.groupsOfUser(ctx, username)
	if err != nil {
		return nil, err
	}
	for _, g := range groups {
		details.Groups = append(details.Groups, g.Name)
	}

	// Policies are stored apart from the user, and the S3 servers look at them
	// in place of the actions.
	policies, err := s.policiesOfUser(ctx, identity, groups)
	if err != nil {
		glog.Warningf("policies of user %s: %v", username, err)
		details.PoliciesError = err.Error()
	}
	details.PoliciesDecide = len(policies) > 0
	for _, policy := range policies {
		if policy.group != "" {
			details.GroupPolicies = append(details.GroupPolicies, policy.source())
		} else if policy.inline {
			details.InlinePolicyNames = append(details.InlinePolicyNames, policy.name)
		}
	}

	// Convert credentials to access key info
	for _, cred := range identity.Credentials {
		details.AccessKeys = append(details.AccessKeys, AccessKeyInfo{
			AccessKey: cred.AccessKey,
			SecretKey: cred.SecretKey,
			Status:    cred.Status,
			CreatedAt: time.Now().AddDate(0, -1, 0), // Mock creation date
		})
	}

	return details, nil
}

// CreateAccessKey creates a new access key for a user
func (s *AdminServer) CreateAccessKey(username string, req *CreateAccessKeyRequest) (*AccessKeyInfo, error) {
	if s.credentialManager == nil {
		return nil, fmt.Errorf("credential manager not available")
	}

	ctx := context.Background()

	// Check if user exists
	_, err := s.credentialManager.GetUser(ctx, username)
	if err != nil {
		if err == credential.ErrUserNotFound {
			return nil, fmt.Errorf("user %s: %w", username, ErrUserNotFound)
		}
		return nil, fmt.Errorf("failed to get user: %w", err)
	}

	if req == nil {
		req = &CreateAccessKeyRequest{}
	}

	// Validate provided keys (shared with the IAM API and embedded IAM paths).
	if req.AccessKey != "" {
		if err := iam.ValidateCallerSuppliedAccessKeyId(req.AccessKey); err != nil {
			return nil, fmt.Errorf("%s: %w", err.Error(), ErrInvalidInput)
		}
	}
	if req.SecretKey != "" {
		if err := iam.ValidateCallerSuppliedSecretAccessKey(req.SecretKey); err != nil {
			return nil, fmt.Errorf("%s: %w", err.Error(), ErrInvalidInput)
		}
	}
	// Enforce the both-or-none rule to match the IAM API and embedded IAM
	// paths — silently generating the missing half lets a caller end up
	// with a credential they did not fully choose.
	if (req.AccessKey != "") != (req.SecretKey != "") {
		return nil, fmt.Errorf("access key and secret key must be supplied together: %w", ErrInvalidInput)
	}

	// Use provided keys or generate new ones
	accessKey := req.AccessKey
	secretKey := req.SecretKey
	if accessKey == "" {
		accessKey = generateAccessKey()
		secretKey = generateSecretKey()
	}

	// Verify access key is globally unique
	existingUser, err := s.credentialManager.GetUserByAccessKey(ctx, accessKey)
	if existingUser != nil {
		return nil, ErrAccessKeyInUse
	}
	if err != nil && !errors.Is(err, credential.ErrAccessKeyNotFound) && !isNotFoundError(err) {
		return nil, fmt.Errorf("failed to check access key uniqueness: %w", err)
	}

	newKey := &iam_pb.Credential{
		AccessKey: accessKey,
		SecretKey: secretKey,
		Status:    AccessKeyStatusActive,
	}

	// Create access key using credential manager
	err = s.credentialManager.CreateAccessKey(ctx, username, newKey)
	if errors.Is(err, credential.ErrAccessKeyInUse) {
		return nil, ErrAccessKeyInUse
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create access key: %w", err)
	}

	return &AccessKeyInfo{
		AccessKey: accessKey,
		SecretKey: secretKey,
		Status:    AccessKeyStatusActive,
		CreatedAt: time.Now(),
	}, nil
}

// DeleteAccessKey deletes an access key for a user
func (s *AdminServer) DeleteAccessKey(username, accessKeyId string) error {
	if s.credentialManager == nil {
		return fmt.Errorf("credential manager not available")
	}

	ctx := context.Background()

	// Delete access key using credential manager
	err := s.credentialManager.DeleteAccessKey(ctx, username, accessKeyId)
	if err != nil {
		if err == credential.ErrUserNotFound {
			return fmt.Errorf("user %s not found", username)
		}
		if err == credential.ErrAccessKeyNotFound {
			return fmt.Errorf("access key %s not found for user %s", accessKeyId, username)
		}
		return fmt.Errorf("failed to delete access key: %w", err)
	}

	return nil
}

// UpdateAccessKeyStatus updates the status of an access key for a user
func (s *AdminServer) UpdateAccessKeyStatus(username, accessKeyId, status string) error {
	if s.credentialManager == nil {
		return fmt.Errorf("credential manager not available")
	}

	// Validate status against allowed values
	if status != AccessKeyStatusActive && status != AccessKeyStatusInactive {
		return fmt.Errorf("invalid status '%s': must be '%s' or '%s'", status, AccessKeyStatusActive, AccessKeyStatusInactive)
	}

	ctx := context.Background()

	// Find and update the access key status
	err := s.credentialManager.ChangeUser(ctx, username, func(identity *iam_pb.Identity) error {
		for _, cred := range identity.Credentials {
			if cred.AccessKey == accessKeyId {
				cred.Status = status
				return nil
			}
		}
		return credential.ErrAccessKeyNotFound
	})
	switch {
	case errors.Is(err, credential.ErrUserNotFound):
		return fmt.Errorf("user %s not found", username)
	case errors.Is(err, credential.ErrAccessKeyNotFound):
		return fmt.Errorf("access key %s not found for user %s", accessKeyId, username)
	case err != nil:
		return fmt.Errorf("failed to update user access key status: %w", err)
	}

	return nil
}

// GetUserPolicies returns the policies for a user (actions)
func (s *AdminServer) GetUserPolicies(username string) ([]string, error) {
	if s.credentialManager == nil {
		return nil, fmt.Errorf("credential manager not available")
	}

	ctx := context.Background()

	// Get user using credential manager
	identity, err := s.credentialManager.GetUser(ctx, username)
	if err != nil {
		if err == credential.ErrUserNotFound {
			return nil, fmt.Errorf("user %s not found", username)
		}
		return nil, fmt.Errorf("failed to get user: %w", err)
	}

	return identity.Actions, nil
}

// UpdateUserPolicies updates the policies (actions) for a user
func (s *AdminServer) UpdateUserPolicies(username string, actions []string) (*ObjectStoreUser, error) {
	if actions == nil {
		actions = []string{}
	}
	return s.UpdateObjectStoreUser(username, UpdateUserRequest{Actions: actions})
}

// isNotFoundError checks for "not found" in the error message as a fallback
// for stores (e.g. gRPC) that don't return the credential.ErrAccessKeyNotFound sentinel.
func isNotFoundError(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "not found")
}

// Helper functions for generating keys and IDs
func generateAccessKey() string {
	// Generate 20-character access key (AWS standard)
	const charset = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, 20)
	for i := range b {
		b[i] = charset[randomInt(len(charset))]
	}
	return string(b)
}

func generateSecretKey() string {
	// Use the IAM helper to generate URL-safe secret keys (no +, / characters)
	// that won't break S3 signature authentication
	key, err := iam.GenerateSecretAccessKey()
	if err != nil {
		panic(fmt.Sprintf("failed to generate secret key: %v", err))
	}
	return key
}

func generateAccountId() string {
	// Generate 12-digit account ID
	b := make([]byte, 4)
	rand.Read(b)
	val := (uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3]))
	return fmt.Sprintf("%012d", val)
}

func randomInt(max int) int {
	b := make([]byte, 1)
	rand.Read(b)
	return int(b[0]) % max
}
