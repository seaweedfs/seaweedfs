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
)

// The S3 servers evaluate managed and group policies themselves. Earlier versions of this
// server also gave users the actions that stand for such a policy. This file removes them:
// they allow more than the policy, and would stay when the policy is gone.

// madeOf returns, for each policy, all actions that an earlier version made of it. It made
// none of a policy with an action that it did not know.
func madeOf(documents ...policy_engine.PolicyDocument) (made [][]string) {
	for _, document := range documents {
		if actions, err := GetActions(&document); err == nil && len(actions) > 0 {
			made = append(made, actions)
		}
	}
	return made
}

// copiedActions returns those of a user's actions that an earlier version made of policies,
// except kept ones. If one that it made of a policy is missing, the others were given to the
// user directly. That does not count for Admin, which not all versions made.
func copiedActions(actions []string, made [][]string, kept []string) (copied []string) {
	for _, ofPolicy := range made {
		complete := !slices.ContainsFunc(ofPolicy, func(action string) bool {
			return action != s3_constants.ACTION_ADMIN && !slices.Contains(actions, action)
		})
		for _, action := range ofPolicy {
			if slices.Contains(actions, action) && (complete || action == s3_constants.ACTION_ADMIN) {
				copied = append(copied, action)
			}
		}
	}
	return without(copied, kept)
}

var errNothingToRemove = errors.New("the user has no such actions")

// removeActions removes copiedActions from a user as it is stored by now: another server may
// have changed the user since this one loaded it. A user without any is not written.
func removeActions(ctx context.Context, cm *credential.CredentialManager, userName string, made [][]string, kept []string) error {
	var copied []string
	err := cm.ChangeUser(ctx, userName, func(stored *iam_pb.Identity) error {
		if copied = copiedActions(stored.Actions, made, kept); len(copied) == 0 {
			return errNothingToRemove
		}
		stored.Actions = without(stored.Actions, copied)
		return nil
	})
	if errors.Is(err, errNothingToRemove) || errors.Is(err, credential.ErrUserNotFound) {
		return nil
	}
	if err == nil {
		glog.V(0).Infof("removed the actions %v of user %s, which stand for its policies", copied, userName)
	}
	return err
}

func without(actions, removed []string) []string {
	return slices.DeleteFunc(slices.Clone(actions), func(action string) bool { return slices.Contains(removed, action) })
}

// dropPolicyActions removes from users the actions made of policies that they are about to
// lose, except those that an inline policy of the user stands for, and stores the users.
func (iama *IamApiServer) dropPolicyActions(s3cfg *iam_pb.S3ApiConfiguration, policies *Policies, userNames []string, documents ...policy_engine.PolicyDocument) *IamError {
	made := madeOf(documents...)
	losing := make(map[string]bool, len(userNames))
	for _, userName := range userNames {
		losing[userName] = true
	}
	for _, ident := range s3cfg.Identities {
		if !losing[ident.Name] || ident.IsStatic {
			continue
		}
		inlineActions, err := computeAggregatedActionsForUser(iama, ident.Name, policies)
		if err != nil {
			return &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		copied := copiedActions(ident.Actions, made, inlineActions)
		if len(copied) == 0 {
			continue
		}
		ident.Actions = without(ident.Actions, copied)
		if cm := iama.targetedCredentialManager(ident.Name); cm == nil {
			if err := iama.s3ApiConfig.PutS3ApiConfiguration(s3cfg); err != nil {
				return &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
			}
		} else if err := removeActions(context.Background(), cm, ident.Name, made, inlineActions); err != nil {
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
// the users who were logged. An error for some users does not stop the others.
func (iama *IamApiServer) tryDropStoredPolicyActions(ctx context.Context, warned map[string]bool) error {
	policyLock.Lock()
	defer policyLock.Unlock()

	cm := iama.iam.GetCredentialManager()
	var failed []error
	config, err := cm.LoadConfiguration(ctx)
	if err != nil {
		err = fmt.Errorf("load users: %w", err)
		// The others are there.
		var unreadable *credential.UnreadableIdentitiesError
		if !errors.As(err, &unreadable) {
			return err
		}
		failed = append(failed, err)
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
		made                  [][]string
	}
	var all []policyActions
	add := func(policyName, groupName string, document policy_engine.PolicyDocument) {
		if made := madeOf(document); len(made) > 0 {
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

		var made [][]string
		var unclear, unclearPolicies []string
		for _, policy := range all {
			actions := copiedActions(ident.Actions, policy.made, inlineActions)
			if policy.groupName != "" && groupNames[policy.groupName] || policy.groupName == "" && slices.Contains(policyNames, policy.policyName) {
				made = append(made, policy.made...)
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
		kept := append(inlineActions, s3_constants.ACTION_ADMIN)
		copied := copiedActions(ident.Actions, made, kept)
		if unclear = without(unclear, copied); len(unclear) > 0 && !warned[ident.Name] {
			warned[ident.Name] = true
			slices.Sort(unclear)
			glog.Warningf("user %s has the actions %v. If they were not given to the user directly, an earlier version made them of one of the policies %q, and s3.configure -delete in weed shell removes them", ident.Name, slices.Compact(unclear), unclearPolicies)
		}
		if len(copied) == 0 {
			continue
		}
		if err := removeActions(ctx, cm, ident.Name, made, kept); err != nil {
			failed = append(failed, fmt.Errorf("user %s: %w", ident.Name, err))
		}
	}
	return errors.Join(failed...)
}
