package filer_etc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// policyDetailsKey is the extended attribute of a policy file that has the details of the policy.
// The file itself is the document, as the other readers of this directory expect.
const policyDetailsKey = "Seaweed-Iam-Policy-Details"

// CreatePolicyWithDetails implements credential.PolicyDetailsStore
func (store *FilerEtcStore) CreatePolicyWithDetails(ctx context.Context, name string, document policy_engine.PolicyDocument, details credential.PolicyDetails) error {
	if err := validatePolicyName(name); err != nil {
		return err
	}
	legacy, _, err := store.loadLegacyPoliciesCollection(ctx)
	if err != nil {
		return err
	}
	if _, found := legacy.Policies[name]; found {
		return credential.ErrPolicyAlreadyExists
	}
	return store.changePolicyFile(ctx, name, func(entry *filer_pb.Entry) error {
		if entry.Attributes != nil {
			return credential.ErrPolicyAlreadyExists
		}
		if err := setPolicyDocument(entry, document); err != nil {
			return err
		}
		return setPolicyDetails(entry, details)
	})
}

// GetPolicyDetails implements credential.PolicyDetailsStore
func (store *FilerEtcStore) GetPolicyDetails(ctx context.Context, name string) (details credential.PolicyDetails, err error) {
	if err := validatePolicyName(name); err != nil {
		return details, err
	}
	var entry *filer_pb.Entry
	err = store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: filer.IamConfigDirectory + "/" + IamPoliciesDirectory,
			Name:      name + ".json",
		})
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		if err == nil {
			entry = resp.Entry
		}
		return err
	})
	if err != nil {
		return details, err
	}
	if entry == nil {
		// One in the file of all policies has no details.
		document, err := store.GetPolicy(ctx, name)
		if err == nil && document == nil {
			err = credential.ErrPolicyNotFound
		}
		return details, err
	}
	return policyDetailsOf(entry)
}

// ChangePolicyDetails implements credential.PolicyDetailsStore
func (store *FilerEtcStore) ChangePolicyDetails(ctx context.Context, name string, change func(details *credential.PolicyDetails) error) error {
	return store.changeStoredPolicy(ctx, name, func(entry *filer_pb.Entry) error {
		details, err := policyDetailsOf(entry)
		if err != nil {
			return err
		}
		if err := change(&details); err != nil {
			return err
		}
		return setPolicyDetails(entry, details)
	})
}

// changeStoredPolicy writes what change makes of the file of a policy, and answers
// ErrPolicyNotFound if there is no such policy, or it is deleted meanwhile.
func (store *FilerEtcStore) changeStoredPolicy(ctx context.Context, name string, change func(entry *filer_pb.Entry) error) error {
	// A client that leaves must not stop this between the write and the second look.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	var migrated []byte
	err := store.changePolicyFile(ctx, name, func(entry *filer_pb.Entry) error {
		migrated = nil
		if entry.Attributes == nil {
			// If it is in the file of all policies, it gets one of its own.
			document, err := store.GetPolicy(ctx, name)
			if err == nil && document == nil {
				err = credential.ErrPolicyNotFound
			}
			if err == nil {
				err = setPolicyDocument(entry, *document)
			}
			if err != nil {
				return err
			}
			migrated = []byte(time.Now().UTC().Format(time.RFC3339Nano))
			entry.Extended = map[string][]byte{filer.IamPolicyMigratedKey: migrated}
		}
		return change(entry)
	})
	if err != nil || migrated == nil {
		return err
	}

	// DeletePolicy takes a policy out of the file of all policies first. If it has done so
	// since, it may not have seen the new file.
	policies, _, err := store.loadLegacyPoliciesCollection(ctx)
	if err == nil {
		if _, found := policies.Policies[name]; found {
			return nil
		}
		err = credential.ErrPolicyNotFound
	}
	// The new file goes, also if there is no telling: the policy is as it was then. If somebody
	// has written it since, it stays.
	removeErr := store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		_, err := filer_pb.DoRemoveRequest(ctx, client, &filer_pb.DeleteEntryRequest{
			Directory:        filer.IamConfigDirectory + "/" + IamPoliciesDirectory,
			Name:             name + ".json",
			ExpectedExtended: map[string][]byte{filer.IamPolicyMigratedKey: migrated},
		})
		return err
	})
	if removeErr != nil && status.Code(removeErr) != codes.FailedPrecondition {
		return removeErr
	}
	return err
}

func policyDetailsOf(entry *filer_pb.Entry) (details credential.PolicyDetails, err error) {
	if stored := entry.Extended[policyDetailsKey]; len(stored) > 0 {
		if err = json.Unmarshal(stored, &details); err != nil {
			err = fmt.Errorf("details of policy file %s: %w", entry.Name, err)
		}
	}
	return details, err
}

func setPolicyDocument(entry *filer_pb.Entry, document policy_engine.PolicyDocument) error {
	content, err := json.Marshal(document)
	if err != nil {
		return err
	}
	filer.SetInlineContent(entry, content, util.Md5(content))
	return nil
}

func setPolicyDetails(entry *filer_pb.Entry, details credential.PolicyDetails) error {
	if details.Description == "" && len(details.Tags) == 0 {
		delete(entry.Extended, policyDetailsKey)
		return nil
	}
	stored, err := json.Marshal(details)
	if err != nil {
		return err
	}
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}
	entry.Extended[policyDetailsKey] = stored
	return nil
}

// changePolicyFile writes what change makes of the file of a policy, as filer.ChangeEntry does.
func (store *FilerEtcStore) changePolicyFile(ctx context.Context, name string, change func(entry *filer_pb.Entry) error) error {
	if err := validatePolicyName(name); err != nil {
		return err
	}
	return store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		return filer.ChangeEntry(ctx, client, filer.IamConfigDirectory+"/"+IamPoliciesDirectory, name+".json", func(entry *filer_pb.Entry) error {
			delete(entry.Extended, filer.IamPolicyMigratedKey)
			return change(entry)
		})
	})
}
