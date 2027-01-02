package iamapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Earlier versions kept the policies in the bundle /etc/iam/policies.json, whatever the
// credential store was. A server moves them into the store when it starts.

const (
	legacyPoliciesLockName = "iam.legacy-policies"
	legacyPoliciesLockWait = 30 * time.Second
)

// policiesByOwner has the policies of each user or group by name.
type policiesByOwner = map[string]map[string]policy_engine.PolicyDocument

// byKind returns the managed policies, as those of the owner "", and the inline policies of
// users and of groups.
func (p *Policies) byKind() [3]policiesByOwner {
	return [3]policiesByOwner{{"": p.Policies}, p.InlinePolicies, p.GroupInlinePolicies}
}

func policiesOfKinds(kinds [3]policiesByOwner) *Policies {
	return &Policies{Policies: kinds[0][""], InlinePolicies: kinds[1], GroupInlinePolicies: kinds[2]}
}

func (p *Policies) isEmpty() bool {
	for _, owners := range p.byKind() {
		for _, documents := range owners {
			if len(documents) > 0 {
				return false
			}
		}
	}
	return true
}

// withoutBundled returns the policies without those that are only in the bundle and still the
// same, and the policies of the bundle that are changed or deleted.
func (p *Policies) withoutBundled() (forStore, replaced *Policies) {
	stored := p.stored
	if stored == nil {
		stored = &Policies{}
	}
	wanted, storedKinds, bundledKinds := p.byKind(), stored.byKind(), p.bundled.byKind()
	var replacedKinds [3]policiesByOwner
	for kind, owners := range bundledKinds {
		wanted[kind] = maps.Clone(wanted[kind])
		replacedKinds[kind] = make(policiesByOwner)
		for owner, documents := range owners {
			remaining := maps.Clone(wanted[kind][owner])
			changed := make(map[string]policy_engine.PolicyDocument)
			for name, document := range documents {
				before, isStored := storedKinds[kind][owner][name]
				if !isStored {
					before = document
				}
				if now, kept := remaining[name]; !kept || !reflect.DeepEqual(now, before) {
					changed[name] = document
				} else if !isStored {
					delete(remaining, name)
				}
			}
			if remaining != nil {
				wanted[kind][owner] = remaining
			}
			if len(changed) > 0 {
				replacedKinds[kind][owner] = changed
			}
		}
	}
	forStore = policiesOfKinds(wanted)
	forStore.stored = p.stored
	return forStore, policiesOfKinds(replacedKinds)
}

// withLegacyPoliciesLock runs fn while no other server moves or changes policies of the bundle.
// fn asks stillLocked before it writes into the store: a lock that could not be renewed ends.
func (iama *IamS3ApiConfigure) withLegacyPoliciesLock(ctx context.Context, fn func(stillLocked func() error) error) error {
	var lockErr error
	for _, filerAddress := range iama.option.Filers {
		locks := cluster.NewLockClient(iama.option.GrpcDialOption, filerAddress)
		locks.TokenSource = security.FilerAdminToken
		lock, err := locks.NewBlockingLongLivedLockContext(ctx, legacyPoliciesLockName, "iam", 0, legacyPoliciesLockWait)
		if err != nil {
			lockErr = err
			continue
		}
		defer lock.Stop()
		return fn(func() error {
			if !lock.IsLocked() {
				return fmt.Errorf("the lock of %s/%s was lost", filer.IamConfigDirectory, filer.IamPoliciesFile)
			}
			return nil
		})
	}
	return fmt.Errorf("lock %s/%s: %w", filer.IamConfigDirectory, filer.IamPoliciesFile, lockErr)
}

// checkLegacyPolicies fails if one of the policies is not in the bundle any more as it was read.
func (iama *IamS3ApiConfigure) checkLegacyPolicies(read *Policies) error {
	var current Policies
	if err := iama.GetPolicies(&current); err != nil {
		return err
	}
	if current.bundled == nil {
		current.bundled = &Policies{}
	}
	bundledKinds := current.bundled.byKind()
	for kind, owners := range read.byKind() {
		for owner, documents := range owners {
			for name, document := range documents {
				if now, found := bundledKinds[kind][owner][name]; !found || !reflect.DeepEqual(now, document) {
					return fmt.Errorf("policy %s was changed by another server meanwhile, try again", name)
				}
			}
		}
	}
	return nil
}

// changeLegacyPolicies takes policies out of the bundle and puts others into it. The rest stays
// as it is by then. It fails if one to take out has another document than the one in removed.
func (iama *IamS3ApiConfigure) changeLegacyPolicies(ctx context.Context, removed, added *Policies) error {
	if removed.isEmpty() && added.isEmpty() {
		return nil
	}
	return pb.WithOneOfGrpcFilerClients(false, iama.option.Filers, iama.option.GrpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		return filer.ChangeEntry(ctx, client, filer.IamConfigDirectory, filer.IamPoliciesFile, func(entry *filer_pb.Entry) error {
			content := entry.Content
			if len(content) == 0 && len(entry.GetChunks()) > 0 {
				var buf bytes.Buffer
				if err := filer.StreamContent(iama.masterClient, &buf, entry.GetChunks(), 0, int64(filer.FileSize(entry))); err != nil {
					return err
				}
				content = buf.Bytes()
			}
			var bundle Policies
			if len(content) > 0 {
				if err := json.Unmarshal(content, &bundle); err != nil {
					return fmt.Errorf("unmarshal legacy policies: %w", err)
				}
			}
			kinds := bundle.byKind()
			for kind, owners := range removed.byKind() {
				for owner, documents := range owners {
					for name, document := range documents {
						if now, found := kinds[kind][owner][name]; found && !reflect.DeepEqual(now, document) {
							return fmt.Errorf("policy %s was changed by another server meanwhile, try again", name)
						}
						delete(kinds[kind][owner], name)
					}
					if kind > 0 && len(kinds[kind][owner]) == 0 {
						delete(kinds[kind], owner)
					}
				}
			}
			if bundle.Policies == nil {
				bundle.Policies = make(map[string]policy_engine.PolicyDocument)
			}
			maps.Copy(bundle.Policies, added.Policies)
			mergeInline(&bundle.InlinePolicies, added.InlinePolicies)
			mergeInline(&bundle.GroupInlinePolicies, added.GroupInlinePolicies)
			content, err := json.Marshal(&bundle)
			if err != nil {
				return fmt.Errorf("marshal legacy policies: %w", err)
			}
			filer.SetInlineContent(entry, content, util.Md5(content))
			return nil
		})
	})
}

func (iama *IamApiServer) moveLegacyPolicies(ctx context.Context) error {
	configure, ok := iama.s3ApiConfig.(*IamS3ApiConfigure)
	if !ok {
		return nil
	}
	policyLock.Lock()
	defer policyLock.Unlock()
	return configure.moveLegacyPolicies(ctx, "")
}

// moveLegacyPolicies moves the policies of the bundle into the credential store, which is the
// only place where the S3 servers look for them. A policy that the store has already stays as it
// is there. What the store cannot keep, and policies of users and groups that do not exist, stay
// in the bundle. One that fails does not stop the others. With a userName only the inline
// policies of that user are moved.
func (iama *IamS3ApiConfigure) moveLegacyPolicies(ctx context.Context, userName string) error {
	var found Policies
	if err := iama.GetPolicies(&found); err != nil {
		return err
	}
	if iama.credentialManager == nil || found.bundled == nil || found.bundled.isEmpty() {
		return nil
	}
	if userName != "" && len(found.bundled.InlinePolicies[userName]) == 0 {
		return nil
	}
	return iama.withLegacyPoliciesLock(ctx, func(stillLocked func() error) error {
		return iama.moveLockedPolicies(ctx, stillLocked, userName)
	})
}

func (iama *IamS3ApiConfigure) moveLockedPolicies(ctx context.Context, stillLocked func() error, userName string) error {
	var found Policies
	if err := iama.GetPolicies(&found); err != nil || found.bundled == nil {
		return err
	}
	moved := [3]policiesByOwner{{}, {}, {}}
	var failed []error
	stored := found.stored.byKind()
	bundled := found.bundled
	if userName != "" {
		bundled = &Policies{InlinePolicies: policiesByOwner{userName: bundled.InlinePolicies[userName]}}
	}
	for kind, owners := range bundled.byKind() {
		for owner, documents := range owners {
			for name, document := range documents {
				if _, exists := stored[kind][owner][name]; !exists {
					err := stillLocked()
					isKept := false
					if err == nil {
						isKept, err = iama.storeLegacyPolicy(ctx, kind, owner, name, document)
					}
					if err != nil {
						failed = append(failed, fmt.Errorf("policy %s: %w", name, err))
					}
					if err != nil || !isKept {
						continue
					}
					glog.V(0).Infof("moved policy %s from %s/%s into the credential store", name, filer.IamConfigDirectory, filer.IamPoliciesFile)
				}
				if moved[kind][owner] == nil {
					moved[kind][owner] = make(map[string]policy_engine.PolicyDocument)
				}
				moved[kind][owner][name] = document
			}
		}
	}
	return errors.Join(append(failed, iama.changeLegacyPolicies(ctx, policiesOfKinds(moved), &Policies{}))...)
}

// storeLegacyPolicy reports whether the store keeps the policy.
func (iama *IamS3ApiConfigure) storeLegacyPolicy(ctx context.Context, kind int, owner, name string, document policy_engine.PolicyDocument) (isKept bool, err error) {
	cm := iama.credentialManager
	switch kind {
	case 0:
		err = cm.CreatePolicy(ctx, name, document)
		if errors.Is(err, credential.ErrPolicyAlreadyExists) {
			return true, nil
		}
		if status.Code(err) == codes.InvalidArgument && !acceptable(document) {
			return false, nil
		}
	case 1:
		if !cm.KeepsInlinePolicies() {
			return false, nil // it would not say so if the actions stand for the policy
		}
		if _, err = cm.GetUser(ctx, owner); err == nil {
			err = cm.PutUserInlinePolicy(ctx, owner, name, document)
		}
	case 2:
		if _, err = cm.GetGroup(ctx, owner); err == nil {
			err = cm.PutGroupInlinePolicy(ctx, owner, name, document)
		}
	}
	for _, unkept := range []error{credential.ErrUserNotFound, credential.ErrGroupNotFound, credential.ErrPolicyNotKept, credential.ErrGroupPolicyNotKept} {
		if errors.Is(err, unkept) {
			return false, nil
		}
	}
	return err == nil, err
}
