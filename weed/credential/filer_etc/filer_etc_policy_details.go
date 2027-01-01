package filer_etc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// policyDetailsKey is the extended attribute of a policy file that has the details of the policy.
// The file itself is the document, as the other readers of this directory expect.
const policyDetailsKey = "Seaweed-Iam-Policy-Details"

// maxPolicyFileAttempts bounds how often changePolicyFile starts over. Each time another
// server has changed the file.
const maxPolicyFileAttempts = 30

// CreatePolicyWithDetails implements credential.PolicyDetailsStore
func (store *FilerEtcStore) CreatePolicyWithDetails(ctx context.Context, name string, document policy_engine.PolicyDocument, details credential.PolicyDetails) error {
	return store.changePolicyFile(ctx, name, func(entry *filer_pb.Entry) error {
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
	return store.changePolicyFile(ctx, name, func(entry *filer_pb.Entry) error {
		if len(entry.Content) == 0 {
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
		}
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

// changePolicyFile writes what change makes of the file of a policy, or of an empty one if there
// is none. If another server changes the file before that, change runs again on the new one.
func (store *FilerEtcStore) changePolicyFile(ctx context.Context, name string, change func(entry *filer_pb.Entry) error) error {
	if err := validatePolicyName(name); err != nil {
		return err
	}
	directory, fileName := filer.IamConfigDirectory+"/"+IamPoliciesDirectory, name+".json"
	return store.withFilerClient(func(client filer_pb.SeaweedFilerClient) error {
		for attempt := 1; ; attempt++ {
			entry := &filer_pb.Entry{Name: fileName}
			unchanged := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
			resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: directory, Name: fileName})
			if err == nil {
				entry = resp.Entry
				unchanged = &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: proto.Clone(entry).(*filer_pb.Entry)}
			} else if !errors.Is(err, filer_pb.ErrNotFound) {
				return err
			}
			if err := change(entry); err != nil || proto.Equal(entry, unchanged.ExpectedEntry) {
				return err
			}
			err = filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
				Directory: directory,
				Entry:     entry,
				Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{unchanged}},
			})
			conflict := errors.Is(err, filer_pb.ErrPreconditionFailed) || status.Code(err) == codes.FailedPrecondition
			if !conflict || attempt == maxPolicyFileAttempts {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(rand.N(time.Duration(attempt) * 10 * time.Millisecond)):
			}
		}
	})
}
