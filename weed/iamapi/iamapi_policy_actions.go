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
	"github.com/seaweedfs/seaweedfs/weed/filer"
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

// heldPolicy is a policy that the S3 servers evaluate.
type heldPolicy struct {
	name    string
	made    []string // as of madeOf
	holders map[string]bool
}

// heldPolicies returns the managed and group policies of the credential store that actions were
// made of. The S3 servers do not know those of the legacy bundle.
func heldPolicies(ctx context.Context, cm *credential.CredentialManager, s3cfg *iam_pb.S3ApiConfiguration) (held []heldPolicy, err error) {
	managed, err := cm.GetPolicies(ctx)
	if err != nil {
		return nil, fmt.Errorf("load managed policies: %w", err)
	}
	groupInline, err := cm.LoadAllGroupInlinePolicies(ctx)
	if err != nil {
		return nil, fmt.Errorf("load group inline policies: %w", err)
	}
	holders := make(map[string]map[string]bool) // of managed policies
	hold := func(policyNames []string, userNames ...string) {
		for _, policyName := range policyNames {
			if holders[policyName] == nil {
				holders[policyName] = make(map[string]bool)
			}
			for _, userName := range userNames {
				holders[policyName][userName] = true
			}
		}
	}
	for _, ident := range s3cfg.Identities {
		hold(ident.PolicyNames, ident.Name)
	}
	members := make(map[string]map[string]bool)
	for _, group := range s3cfg.Groups {
		if group.Disabled {
			continue
		}
		hold(group.PolicyNames, group.Members...)
		members[group.Name] = make(map[string]bool, len(group.Members))
		for _, userName := range group.Members {
			members[group.Name][userName] = true
		}
	}
	for policyName, document := range managed {
		for _, made := range madeOf(document) {
			held = append(held, heldPolicy{policyName, made, holders[policyName]})
		}
	}
	for groupName, documents := range groupInline {
		for policyName, document := range documents {
			for _, made := range madeOf(document) {
				held = append(held, heldPolicy{policyName + " of group " + groupName, made, members[groupName]})
			}
		}
	}
	return held, nil
}

// madeForUser returns the actions made of each policy that a user has. The S3 servers do not
// use them as long as the user has a policy, other than Admin, which is left out.
func madeForUser(held []heldPolicy, userName string) (made [][]string) {
	for _, policy := range held {
		if policy.holders[userName] {
			made = append(made, without(policy.made, []string{s3_constants.ACTION_ADMIN}))
		}
	}
	return made
}

func without(actions, removed []string) []string {
	return slices.DeleteFunc(slices.Clone(actions), func(action string) bool { return slices.Contains(removed, action) })
}

// dropPolicyActions removes from users the actions made of policies that they are about to
// lose, except those that an inline policy of the user stands for, and stores the users. The
// actions made of their other policies go too: policies can have actions in common.
func (iama *IamApiServer) dropPolicyActions(s3cfg *iam_pb.S3ApiConfiguration, policies *Policies, userNames []string, documents ...policy_engine.PolicyDocument) *IamError {
	losing := make(map[string]bool, len(userNames))
	for _, userName := range userNames {
		losing[userName] = true
	}
	losers := slices.DeleteFunc(slices.Clone(s3cfg.Identities), func(ident *iam_pb.Identity) bool {
		return !losing[ident.Name] || ident.IsStatic || len(ident.Actions) == 0
	})
	if len(losers) == 0 {
		return nil
	}
	var held []heldPolicy
	cm := iama.targetedCredentialManager("")
	if cm != nil {
		var err error
		if held, err = heldPolicies(context.Background(), cm, s3cfg); err != nil {
			return &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
	}
	for _, ident := range losers {
		inlineActions, err := computeAggregatedActionsForUser(iama, ident.Name, policies)
		if err != nil {
			return &IamError{Code: iam.ErrCodeServiceFailureException, Error: err}
		}
		made := append(madeOf(documents...), madeForUser(held, ident.Name)...)
		copied := copiedActions(ident.Actions, made, inlineActions)
		if len(copied) == 0 {
			continue
		}
		ident.Actions = without(ident.Actions, copied)
		if cm == nil {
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

// updateStoredPolicies brings what earlier versions have stored up to date: it runs
// moveLegacyPolicies and tryDropStoredPolicyActions until they succeed or ctx is done.
func (iama *IamApiServer) updateStoredPolicies(ctx context.Context) {
	warned := make(map[string]bool)
	for wait := time.Second; ; wait = min(2*wait, time.Minute) {
		moveErr := iama.moveLegacyPolicies(ctx)
		if moveErr != nil {
			glog.Warningf("move the policies of %s/%s into the credential store: %v", filer.IamConfigDirectory, filer.IamPoliciesFile, moveErr)
		}
		err := iama.tryDropStoredPolicyActions(ctx, warned)
		if err != nil {
			glog.Warningf("remove the actions that stand for policies from the stored users: %v", err)
		}
		if moveErr == nil && err == nil {
			return
		}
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
	held, err := heldPolicies(ctx, cm, config)
	if err != nil {
		return err
	}

	for _, ident := range config.Identities {
		if ident.IsStatic || len(ident.Actions) == 0 {
			continue
		}
		inlineActions, err := computeAggregatedActionsForUser(iama, ident.Name, &policies)
		if err != nil {
			failed = append(failed, fmt.Errorf("user %s: %w", ident.Name, err))
			continue
		}
		var unclear, unclearPolicies []string
		for _, policy := range held {
			actions := copiedActions(ident.Actions, [][]string{policy.made}, inlineActions)
			if policy.holders[ident.Name] {
				actions = slices.DeleteFunc(actions, func(action string) bool { return action != s3_constants.ACTION_ADMIN })
			}
			if len(actions) > 0 {
				unclear = append(unclear, actions...)
				unclearPolicies = append(unclearPolicies, policy.name)
			}
		}
		made := madeForUser(held, ident.Name)
		copied := copiedActions(ident.Actions, made, inlineActions)
		if unclear = without(unclear, copied); len(unclear) > 0 && !warned[ident.Name] {
			warned[ident.Name] = true
			slices.Sort(unclear)
			glog.Warningf("user %s has the actions %v. If they were not given to the user directly, an earlier version made them of one of the policies %q, and s3.configure -delete in weed shell removes them", ident.Name, slices.Compact(unclear), unclearPolicies)
		}
		if len(copied) == 0 {
			continue
		}
		if err := removeActions(ctx, cm, ident.Name, made, inlineActions); err != nil {
			failed = append(failed, fmt.Errorf("user %s: %w", ident.Name, err))
		}
	}
	return errors.Join(failed...)
}
