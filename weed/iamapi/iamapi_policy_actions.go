package iamapi

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"google.golang.org/protobuf/proto"
)

// The S3 servers evaluate managed and group policies themselves. Earlier versions of this
// server also gave users the actions that stand for such a policy. This file removes them:
// they allow more than the policy, and would stay when the policy is gone.

// copiedActions returns those of a user's actions that an earlier version made of a policy,
// given all that it makes of it. If one is missing, the others were given to the user
// directly. That does not count for Admin, which not all versions made.
func copiedActions(actions, made []string) (copied []string) {
	complete := true
	for _, action := range made {
		if slices.Contains(actions, action) {
			copied = append(copied, action)
		} else if action != s3_constants.ACTION_ADMIN {
			complete = false
		}
	}
	if !complete {
		copied = slices.DeleteFunc(copied, func(action string) bool { return action != s3_constants.ACTION_ADMIN })
	}
	return copied
}

// removeActions removes actions from a user as it is stored by now: another server may have
// changed the user since this one loaded it. A user without any of them is not written.
func removeActions(ctx context.Context, cm *credential.CredentialManager, userName string, actions []string) error {
	stored, err := cm.GetUser(ctx, userName)
	if errors.Is(err, credential.ErrUserNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	remaining := without(stored.Actions, actions)
	if len(remaining) == len(stored.Actions) {
		return nil
	}
	user := proto.Clone(stored).(*iam_pb.Identity)
	user.Actions = remaining
	if err := cm.UpdateUser(ctx, userName, user); !errors.Is(err, credential.ErrUserNotFound) {
		return err
	}
	return nil
}

func without(actions, removed []string) []string {
	return slices.DeleteFunc(slices.Clone(actions), func(action string) bool { return slices.Contains(removed, action) })
}

// dropPolicyActions removes from users the actions made of policies that they are about to
// lose, except those that an inline policy of the user stands for, and stores the users.
func (iama *IamApiServer) dropPolicyActions(s3cfg *iam_pb.S3ApiConfiguration, policies *Policies, userNames []string, documents ...policy_engine.PolicyDocument) *IamError {
	losing := make(map[string]bool, len(userNames))
	for _, userName := range userNames {
		losing[userName] = true
	}
	for _, ident := range s3cfg.Identities {
		if !losing[ident.Name] || ident.IsStatic {
			continue
		}
		var copied []string
		for _, document := range documents {
			if made, err := GetActions(&document); err == nil {
				copied = append(copied, copiedActions(ident.Actions, made)...)
			}
		}
		inlineActions, err := computeAggregatedActionsForUser(iama, ident.Name, policies)
		if err != nil {
			return &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		if copied = without(copied, inlineActions); len(copied) == 0 {
			continue
		}
		glog.V(0).Infof("user %s loses the actions %v with the policy that they stand for", ident.Name, copied)
		ident.Actions = without(ident.Actions, copied)
		if cm := iama.targetedCredentialManager(ident.Name); cm == nil {
			if err := iama.storeIdentity(s3cfg, ident.Name); err != nil {
				return err
			}
		} else if err := removeActions(context.Background(), cm, ident.Name, copied); err != nil {
			return &IamError{Code: s3api.CredentialErrToIamErrCode(err), Error: err}
		}
	}
	return nil
}

// dropGroupActions is dropPolicyActions for users who are about to lose all policies of a group.
func (iama *IamApiServer) dropGroupActions(s3cfg *iam_pb.S3ApiConfiguration, group *iam_pb.Group, userNames []string) *IamError {
	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
	}
	documents := slices.Collect(maps.Values(policies.GroupInlinePolicies[group.Name]))
	for _, policyName := range group.PolicyNames {
		if document, found := policies.Policies[policyName]; found {
			documents = append(documents, document)
		}
	}
	return iama.dropPolicyActions(s3cfg, &policies, userNames, documents...)
}

// usersOfPolicy returns the users that a managed policy is attached to, directly or through
// a group.
func usersOfPolicy(s3cfg *iam_pb.S3ApiConfiguration, policyName string) (userNames []string) {
	for _, ident := range s3cfg.Identities {
		if slices.Contains(ident.PolicyNames, policyName) {
			userNames = append(userNames, ident.Name)
		}
	}
	for _, group := range s3cfg.Groups {
		if slices.Contains(group.PolicyNames, policyName) {
			userNames = append(userNames, group.Members...)
		}
	}
	return userNames
}

// dropStoredPolicyActions runs tryDropStoredPolicyActions until it succeeds or ctx is done.
func (iama *IamApiServer) dropStoredPolicyActions(ctx context.Context) {
	warned := make(map[string]bool)
	for wait := time.Second; ; wait = min(2*wait, time.Minute) {
		err := iama.tryDropStoredPolicyActions(ctx, warned)
		if err == nil {
			return
		}
		glog.Warningf("remove the actions that stand for policies from the stored users: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// tryDropStoredPolicyActions removes from the stored users the actions made of the policies
// that they have. What they may do stays the same: the S3 servers do not use the actions of a
// user with a policy, other than Admin. So Admin is only logged, and so are the actions of a
// policy that the user does not have: it may have been taken from the user before. warned has
// the users who were logged. An error for one user does not stop the others.
func (iama *IamApiServer) tryDropStoredPolicyActions(ctx context.Context, warned map[string]bool) error {
	policyLock.Lock()
	defer policyLock.Unlock()

	cm := iama.iam.GetCredentialManager()
	config, err := cm.LoadConfiguration(ctx)
	if err != nil {
		return fmt.Errorf("load users: %w", err)
	}
	policies := Policies{}
	if err := iama.s3ApiConfig.GetPolicies(&policies); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return err
	}
	// The S3 servers have only the policies of the credential store, not those of the legacy bundle.
	managed, err := cm.GetPolicies(ctx)
	if err != nil {
		return fmt.Errorf("load managed policies: %w", err)
	}
	groupInline, err := cm.LoadAllGroupInlinePolicies(ctx)
	if err != nil {
		return fmt.Errorf("load group inline policies: %w", err)
	}

	type policyActions struct {
		policyName, groupName string // groupName is empty for a managed policy
		made                  []string
	}
	var all []policyActions
	add := func(policyName, groupName string, document policy_engine.PolicyDocument) {
		if made, err := GetActions(&document); err == nil && len(made) > 0 {
			all = append(all, policyActions{policyName, groupName, made})
		}
	}
	for policyName, document := range managed {
		add(policyName, "", document)
	}
	for groupName, documents := range groupInline {
		for policyName, document := range documents {
			add(policyName, groupName, document)
		}
	}
	enabledGroups := make(map[string]*iam_pb.Group)
	for _, group := range config.Groups {
		if !group.Disabled {
			enabledGroups[group.Name] = group
		}
	}
	groupsOfUser := buildUserGroupsIndex(config)
	var failed []error

	for _, ident := range config.Identities {
		if ident.IsStatic || len(ident.Actions) == 0 {
			continue
		}
		inlineActions, err := computeAggregatedActionsForUser(iama, ident.Name, &policies)
		if err != nil {
			failed = append(failed, fmt.Errorf("user %s: %w", ident.Name, err))
			continue
		}
		policyNames, groupNames := slices.Clone(ident.PolicyNames), map[string]bool{}
		for _, groupName := range groupsOfUser[ident.Name] {
			if group := enabledGroups[groupName]; group != nil {
				policyNames = append(policyNames, group.PolicyNames...)
				groupNames[groupName] = true
			}
		}

		var copied, unclear, unclearPolicies []string
		for _, policy := range all {
			actions := without(copiedActions(ident.Actions, policy.made), inlineActions)
			if policy.groupName != "" && groupNames[policy.groupName] || policy.groupName == "" && slices.Contains(policyNames, policy.policyName) {
				copied = append(copied, without(actions, []string{s3_constants.ACTION_ADMIN})...)
				actions = slices.DeleteFunc(actions, func(action string) bool { return action != s3_constants.ACTION_ADMIN })
			}
			if len(actions) > 0 {
				unclear = append(unclear, actions...)
				name := policy.policyName
				if policy.groupName != "" {
					name += " of group " + policy.groupName
				}
				unclearPolicies = append(unclearPolicies, name)
			}
		}
		if unclear = without(unclear, copied); len(unclear) > 0 && !warned[ident.Name] {
			warned[ident.Name] = true
			slices.Sort(unclear)
			glog.Warningf("user %s has the actions %v. If they were not given to the user directly, an earlier version made them of one of the policies %q, and s3.configure -delete in weed shell removes them", ident.Name, slices.Compact(unclear), unclearPolicies)
		}
		if len(copied) == 0 {
			continue
		}
		if err := removeActions(ctx, cm, ident.Name, copied); err != nil {
			failed = append(failed, fmt.Errorf("user %s: %w", ident.Name, err))
			continue
		}
		glog.V(0).Infof("removed the actions %v of user %s, which stand for its policies", copied, ident.Name)
	}
	return errors.Join(failed...)
}
