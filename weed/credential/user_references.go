package credential

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"google.golang.org/protobuf/proto"
)

// userReferences are the records that belong to a user by its name alone.
type userReferences struct {
	groups          []string
	inlinePolicies  []string
	serviceAccounts []string
}

func (refs *userReferences) empty() bool {
	return len(refs.groups)+len(refs.inlinePolicies)+len(refs.serviceAccounts) == 0
}

// filerKeepsReferences tells that the store passes each call on to a filer, whose own
// credential manager looks after the references.
func (cm *CredentialManager) filerKeepsReferences() bool {
	return cm.Store.GetName() == StoreTypeGrpc
}

// ClearUserLeftovers removes what an earlier user left under a name that a new user is about to
// get. A user that is there already keeps everything. It fails if it cannot tell whether a name
// with leftovers is free. A rename calls it before anything is moved to the new name; with the
// grpc store it returns ErrUserAlreadyExists if the name is taken.
func (cm *CredentialManager) ClearUserLeftovers(ctx context.Context, username string) error {
	if cm.IsStaticIdentity(username) {
		return nil
	}
	if cm.filerKeepsReferences() {
		return cm.clearLeftoversAtFiler(ctx, username)
	}
	refs, err := cm.findUserReferences(ctx, username)
	if err != nil {
		return err
	}
	if refs.empty() {
		return nil
	}
	exists, err := cm.HasUser(ctx, username)
	if err != nil || exists {
		return err
	}
	glog.V(0).Infof("IAM: remove what an earlier user %s left: groups %q, inline policies %q, service accounts %q",
		username, refs.groups, refs.inlinePolicies, refs.serviceAccounts)
	return cm.removeUserReferences(ctx, username, refs)
}

// clearLeftoversAtFiler creates a user of that name and deletes it again. The filer creates a user
// only if the name is free, and clears it in the same step. Another client that creates the user
// at that time is refused, or has it and keeps it.
func (cm *CredentialManager) clearLeftoversAtFiler(ctx context.Context, username string) error {
	if exists, err := cm.HasUser(ctx, username); err != nil {
		return err
	} else if exists {
		return ErrUserAlreadyExists
	}
	if err := cm.Store.CreateUser(ctx, &iam_pb.Identity{Name: username}); err != nil {
		return fmt.Errorf("remove what an earlier user %s left: %w", username, err)
	}
	if err := cm.Store.DeleteUser(context.WithoutCancel(ctx), username); err != nil && !errors.Is(err, ErrUserNotFound) {
		return fmt.Errorf("user %s was created to remove what an earlier one left, and has to be deleted: %w", username, err)
	}
	return nil
}

// HasUser also finds a static user, and one that is still in the legacy file, which GetUser does
// not.
func (cm *CredentialManager) HasUser(ctx context.Context, username string) (bool, error) {
	if cm.IsStaticIdentity(username) {
		return true, nil
	}
	stored, err := cm.Store.LoadConfiguration(ctx)
	if err != nil {
		return false, fmt.Errorf("find out whether user %s exists: %w", username, err)
	}
	return slices.ContainsFunc(stored.Identities, func(ident *iam_pb.Identity) bool { return ident.Name == username }), nil
}

// IsTakenByAnother tells, after a rename from oldName, whether the user under the new name is not
// the renamed one. The old name alone does not tell: it can have a new user by then.
func (cm *CredentialManager) IsTakenByAnother(ctx context.Context, oldName string, renamed *iam_pb.Identity) bool {
	stored, err := cm.GetUser(ctx, renamed.Name)
	if err != nil || proto.Equal(stored, renamed) {
		return false
	}
	_, err = cm.GetUser(ctx, oldName)
	return err == nil
}

func (cm *CredentialManager) serviceAccountsOf(ctx context.Context, username string) ([]string, error) {
	accounts, err := cm.Store.ListServiceAccounts(ctx)
	if err != nil {
		return nil, fmt.Errorf("list service accounts: %w", err)
	}
	var ids []string
	for _, sa := range accounts {
		if sa.ParentUser == username {
			ids = append(ids, sa.Id)
		}
	}
	return ids, nil
}

func (cm *CredentialManager) findUserReferences(ctx context.Context, username string) (refs userReferences, err error) {
	groupNames, err := cm.ListGroups(ctx)
	if err != nil {
		return refs, fmt.Errorf("list groups: %w", err)
	}
	for _, groupName := range groupNames {
		g, err := cm.GetGroup(ctx, groupName)
		if errors.Is(err, ErrGroupNotFound) {
			continue
		}
		if err != nil {
			return refs, fmt.Errorf("get group %s: %w", groupName, err)
		}
		if slices.Contains(g.Members, username) {
			refs.groups = append(refs.groups, groupName)
		}
	}
	if refs.inlinePolicies, err = cm.ListUserInlinePolicies(ctx, username); err != nil {
		return refs, fmt.Errorf("list inline policies: %w", err)
	}
	refs.serviceAccounts, err = cm.serviceAccountsOf(ctx, username)
	return refs, err
}

func (cm *CredentialManager) removeUserReferences(ctx context.Context, username string, refs userReferences) error {
	for _, id := range refs.serviceAccounts {
		if err := cm.DeleteServiceAccount(ctx, id); err != nil && !errors.Is(err, ErrServiceAccountNotFound) {
			return fmt.Errorf("remove service account %s: %w", id, err)
		}
	}
	for _, groupName := range refs.groups {
		if err := cm.ChangeGroup(ctx, groupName, func(stored *iam_pb.Group) error {
			stored.Members = slices.DeleteFunc(stored.Members, func(m string) bool { return m == username })
			return nil
		}); err != nil && !errors.Is(err, ErrGroupNotFound) {
			return fmt.Errorf("remove %s from group %s: %w", username, groupName, err)
		}
	}
	for _, policyName := range refs.inlinePolicies {
		if err := cm.DeleteUserInlinePolicy(ctx, username, policyName); err != nil {
			return fmt.Errorf("remove inline policy %s: %w", policyName, err)
		}
	}
	return nil
}
