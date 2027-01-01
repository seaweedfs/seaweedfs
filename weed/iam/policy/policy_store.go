package policy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	iamutil "github.com/seaweedfs/seaweedfs/weed/iam/util"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errPolicyNotFound is the error of GetPolicy for a policy that does not exist. Any
// other error tells nothing about the policy.
var errPolicyNotFound = errors.New("policy not found")

// IsPolicyNotFound tells a policy that does not exist from one that could not be read.
func IsPolicyNotFound(err error) bool {
	return errors.Is(err, errPolicyNotFound)
}

// ErrPolicyNotLoaded is the error of an evaluation that could not read one of its policies.
var ErrPolicyNotLoaded = errors.New("policy cannot be loaded")

// MemoryPolicyStore implements PolicyStore using in-memory storage
type MemoryPolicyStore struct {
	policies map[string]*PolicyDocument
	mutex    sync.RWMutex
}

// NewMemoryPolicyStore creates a new memory-based policy store
func NewMemoryPolicyStore() *MemoryPolicyStore {
	return &MemoryPolicyStore{
		policies: make(map[string]*PolicyDocument),
	}
}

// StorePolicy stores a policy document in memory (filerAddress ignored for memory store)
func (s *MemoryPolicyStore) StorePolicy(ctx context.Context, filerAddress string, name string, policy *PolicyDocument) error {
	if name == "" {
		return fmt.Errorf("policy name cannot be empty")
	}

	if policy == nil {
		return fmt.Errorf("policy cannot be nil")
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	// Deep copy the policy to prevent external modifications
	s.policies[name] = copyPolicyDocument(policy)
	return nil
}

// GetPolicy retrieves a policy document from memory (filerAddress ignored for memory store)
func (s *MemoryPolicyStore) GetPolicy(ctx context.Context, filerAddress string, name string) (*PolicyDocument, error) {
	if name == "" {
		return nil, fmt.Errorf("policy name cannot be empty")
	}

	s.mutex.RLock()
	defer s.mutex.RUnlock()

	policy, exists := s.policies[name]
	if !exists {
		return nil, fmt.Errorf("%w: %s", errPolicyNotFound, name)
	}

	// Return a copy to prevent external modifications
	return copyPolicyDocument(policy), nil
}

// DeletePolicy deletes a policy document from memory (filerAddress ignored for memory store)
func (s *MemoryPolicyStore) DeletePolicy(ctx context.Context, filerAddress string, name string) error {
	if name == "" {
		return fmt.Errorf("policy name cannot be empty")
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	delete(s.policies, name)
	return nil
}

// ListPolicies lists all policy names in memory (filerAddress ignored for memory store)
func (s *MemoryPolicyStore) ListPolicies(ctx context.Context, filerAddress string) ([]string, error) {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	names := make([]string, 0, len(s.policies))
	for name := range s.policies {
		names = append(names, name)
	}

	return names, nil
}

// copyPolicyDocument creates a deep copy of a policy document
func copyPolicyDocument(original *PolicyDocument) *PolicyDocument {
	if original == nil {
		return nil
	}

	copied := &PolicyDocument{
		Version: original.Version,
		Id:      original.Id,
	}

	// Copy statements
	copied.Statement = make([]Statement, len(original.Statement))
	for i, stmt := range original.Statement {
		copied.Statement[i] = Statement{
			Sid:          stmt.Sid,
			Effect:       stmt.Effect,
			Principal:    stmt.Principal,
			NotPrincipal: stmt.NotPrincipal,
		}

		// Copy action slice
		if stmt.Action != nil {
			copied.Statement[i].Action = make([]string, len(stmt.Action))
			copy(copied.Statement[i].Action, stmt.Action)
		}

		// Copy NotAction slice
		if stmt.NotAction != nil {
			copied.Statement[i].NotAction = make([]string, len(stmt.NotAction))
			copy(copied.Statement[i].NotAction, stmt.NotAction)
		}

		// Copy resource slice
		if stmt.Resource != nil {
			copied.Statement[i].Resource = make([]string, len(stmt.Resource))
			copy(copied.Statement[i].Resource, stmt.Resource)
		}

		// Copy NotResource slice
		if stmt.NotResource != nil {
			copied.Statement[i].NotResource = make([]string, len(stmt.NotResource))
			copy(copied.Statement[i].NotResource, stmt.NotResource)
		}

		// Copy condition map
		if stmt.Condition != nil {
			copied.Statement[i].Condition = make(map[string]map[string]interface{})
			for conditionType, conditionValues := range stmt.Condition {
				copiedConditionValues := make(map[string]interface{}, len(conditionValues))
				for conditionKey, conditionValue := range conditionValues {
					copiedConditionValues[conditionKey] = copyPolicyConditionValue(conditionValue)
				}
				copied.Statement[i].Condition[conditionType] = copiedConditionValues
			}
		}
	}

	return copied
}

func copyPolicyConditionValue(value interface{}) interface{} {
	switch v := value.(type) {
	case []string:
		copied := make([]string, len(v))
		copy(copied, v)
		return copied
	case []interface{}:
		copied := make([]interface{}, len(v))
		for i := range v {
			copied[i] = copyPolicyConditionValue(v[i])
		}
		return copied
	case map[string]interface{}:
		copied := make(map[string]interface{}, len(v))
		for key, nestedValue := range v {
			copied[key] = copyPolicyConditionValue(nestedValue)
		}
		return copied
	default:
		return v
	}
}

// FilerPolicyStore implements PolicyStore using SeaweedFS filer
type FilerPolicyStore struct {
	grpcDialOption       grpc.DialOption
	basePath             string
	filerAddressProvider func() string
	filerClient          WithFilerClientFunc // takes the place of the address once set
}

// WithFilerClientFunc runs fn on a filer, and on the next one if that fails, for as long
// as ctx lasts.
type WithFilerClientFunc func(ctx context.Context, streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error

// NewFilerPolicyStore creates a new filer-based policy store
func NewFilerPolicyStore(config map[string]interface{}, filerAddressProvider func() string) (*FilerPolicyStore, error) {
	store := &FilerPolicyStore{
		basePath:             "/etc/iam/policies", // Default path for policy storage - aligned with /etc/ convention
		filerAddressProvider: filerAddressProvider,
	}

	// Parse configuration - only basePath and other settings, NOT filerAddress
	if config != nil {
		if basePath, ok := config["basePath"].(string); ok && basePath != "" {
			store.basePath = strings.TrimSuffix(basePath, "/")
		}
	}

	glog.V(2).Infof("Initialized FilerPolicyStore with basePath %s", store.basePath)

	return store, nil
}

// policyFileMode and encodePolicy are also how isConfigCopy knows the files of this store.
const policyFileMode = uint32(0600)

func encodePolicy(policy *PolicyDocument) ([]byte, error) {
	policyData, err := json.MarshalIndent(policy, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("failed to serialize policy: %v", err)
	}
	return policyData, nil
}

// StorePolicy stores a policy document in filer
func (s *FilerPolicyStore) StorePolicy(ctx context.Context, filerAddress string, name string, policy *PolicyDocument) error {
	// Use provider function if filerAddress is not provided
	if filerAddress == "" && s.filerAddressProvider != nil {
		filerAddress = s.filerAddressProvider()
	}
	if filerAddress == "" {
		return fmt.Errorf("filer address is required for FilerPolicyStore")
	}
	if name == "" {
		return fmt.Errorf("policy name cannot be empty")
	}
	if policy == nil {
		return fmt.Errorf("policy cannot be nil")
	}

	policyData, err := encodePolicy(policy)
	if err != nil {
		return err
	}

	policyPath := s.getPolicyPath(name)

	// Store in filer
	return s.withFilerClient(ctx, filerAddress, func(client filer_pb.SeaweedFilerClient) error {
		glog.V(3).Infof("Storing policy %s at %s", name, policyPath)
		if err := s.savePolicyFile(ctx, client, s.getPolicyFileName(name), policyData, nil); err != nil {
			return fmt.Errorf("failed to store policy %s: %v", name, err)
		}
		if err := s.deleteLegacyPolicyFileIfPresent(ctx, client, name); err != nil {
			return err
		}

		return nil
	})
}

// errPolicyOfUser ends a write that would replace what was made with the IAM API.
var errPolicyOfUser = errors.New("the filer has another one of that name, which did not come from a config file")

// isConfigCopy tells the files that this store has written from those that the credential store
// has in the same directory. Those have another mode and the document on one line, and one that
// the IAM API changes has too.
func isConfigCopy(entry *filer_pb.Entry) bool {
	return !entry.IsDirectory && entry.GetAttributes().GetFileMode() == policyFileMode && bytes.HasPrefix(entry.Content, []byte("{\n"))
}

// storeConfigPolicy stores a policy of a config file, unless the name is that of another one.
func (s *FilerPolicyStore) storeConfigPolicy(ctx context.Context, name string, policy *PolicyDocument) error {
	policyData, err := encodePolicy(policy)
	if err != nil {
		return err
	}
	return s.withFilerClient(ctx, s.filerAddress(), func(client filer_pb.SeaweedFilerClient) error {
		return s.savePolicyFile(ctx, client, s.getPolicyFileName(name), policyData, func(entry *filer_pb.Entry) error {
			if entry.Attributes != nil && !isConfigCopy(entry) {
				return errPolicyOfUser
			}
			return nil
		})
	})
}

// isRefusedForGood tells the errors of storeConfigPolicy that come again each time.
func isRefusedForGood(err error) bool {
	return errors.Is(err, errPolicyOfUser) || errors.Is(err, filer_pb.ErrEntryNameTooLong) ||
		errors.Is(err, filer_pb.ErrExistingIsDirectory) || status.Code(err) == codes.InvalidArgument
}

// removeFormerConfigPolicies removes the policies that came from a config file and are not in
// it any more. The mirrors of bucket policies stay, they follow the buckets.
func (s *FilerPolicyStore) removeFormerConfigPolicies(ctx context.Context, policies map[string]*PolicyDocument) error {
	return s.withFilerClient(ctx, s.filerAddress(), func(client filer_pb.SeaweedFilerClient) error {
		var former []*filer_pb.Entry
		err := filer_pb.SeaweedList(ctx, client, s.basePath, "", func(entry *filer_pb.Entry, _ bool) error {
			name, isPolicy := strings.CutSuffix(entry.Name, ".json")
			isMirror := strings.HasPrefix(strings.TrimPrefix(name, "policy_"), "bucket-policy:")
			if _, found := policies[name]; isPolicy && !found && !isMirror && isConfigCopy(entry) {
				former = append(former, entry)
			}
			return nil
		}, "", false, math.MaxInt32)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return fmt.Errorf("list %s: %w", s.basePath, err)
		}
		for _, entry := range former {
			glog.Infof("removing %s/%s, it is not in the config file any more: %s", s.basePath, entry.Name, entry.Content)
			if _, err := filer_pb.DoRemoveRequest(ctx, client, &filer_pb.DeleteEntryRequest{
				Directory:          s.basePath,
				Name:               entry.Name,
				IsDeleteData:       true,
				IfNotModifiedAfter: entry.Attributes.Mtime,
			}); err != nil {
				return fmt.Errorf("remove %s/%s: %w", s.basePath, entry.Name, err)
			}
		}
		return nil
	})
}

// GetPolicy retrieves a policy document from filer
func (s *FilerPolicyStore) GetPolicy(ctx context.Context, filerAddress string, name string) (*PolicyDocument, error) {
	// Use provider function if filerAddress is not provided
	if filerAddress == "" && s.filerAddressProvider != nil {
		filerAddress = s.filerAddressProvider()
	}
	if filerAddress == "" {
		return nil, fmt.Errorf("filer address is required for FilerPolicyStore")
	}
	if name == "" {
		return nil, fmt.Errorf("policy name cannot be empty")
	}

	ctx, cancel := iamutil.DetachedLookup(ctx)
	defer cancel()

	found := false
	var policyData []byte
	err := s.withFilerClient(ctx, filerAddress, func(client filer_pb.SeaweedFilerClient) error {
		for _, fileName := range s.getPolicyLookupFileNames(name) {
			// The filer resolves "..", so the name could leave basePath.
			if !util.JoinPath(s.basePath, fileName).IsUnder(util.JoinPath(s.basePath)) {
				continue
			}
			request := &filer_pb.LookupDirectoryEntryRequest{
				Directory: s.basePath,
				Name:      fileName,
			}

			glog.V(3).Infof("Looking up policy %s as %s", name, fileName)
			response, err := filer_pb.LookupEntry(ctx, client, request)
			if errors.Is(err, filer_pb.ErrNotFound) {
				continue
			}
			if err != nil {
				return fmt.Errorf("policy lookup failed: %w", err)
			}

			found, policyData = true, response.Entry.Content
			return nil
		}
		return nil
	})

	if err != nil {
		return nil, err
	}
	if !found {
		return nil, errPolicyNotFound
	}

	// Deserialize policy from JSON
	var policy PolicyDocument
	if err := json.Unmarshal(policyData, &policy); err != nil {
		return nil, fmt.Errorf("policy %s: %w: %v", name, iamutil.ErrUndecodable, err)
	}

	return &policy, nil
}

// DeletePolicy deletes a policy document from filer
func (s *FilerPolicyStore) DeletePolicy(ctx context.Context, filerAddress string, name string) error {
	// Use provider function if filerAddress is not provided
	if filerAddress == "" && s.filerAddressProvider != nil {
		filerAddress = s.filerAddressProvider()
	}
	if filerAddress == "" {
		return fmt.Errorf("filer address is required for FilerPolicyStore")
	}
	if name == "" {
		return fmt.Errorf("policy name cannot be empty")
	}

	return s.withFilerClient(ctx, filerAddress, func(client filer_pb.SeaweedFilerClient) error {
		for _, fileName := range s.getPolicyLookupFileNames(name) {
			request := &filer_pb.DeleteEntryRequest{
				Directory:            s.basePath,
				Name:                 fileName,
				IsDeleteData:         true,
				IsRecursive:          false,
				IgnoreRecursiveError: false,
			}

			glog.V(3).Infof("Deleting policy %s as %s", name, fileName)
			resp, err := client.DeleteEntry(ctx, request)
			if err != nil {
				if isNotFoundPolicyStoreError(err) {
					continue
				}
				return fmt.Errorf("failed to delete policy %s: %v", name, err)
			}

			if resp.Error != "" {
				return fmt.Errorf("failed to delete policy %s: %s", name, resp.Error)
			}
		}

		return nil
	})
}

// ListPolicies lists all policy names in filer
func (s *FilerPolicyStore) ListPolicies(ctx context.Context, filerAddress string) ([]string, error) {
	// Use provider function if filerAddress is not provided
	if filerAddress == "" && s.filerAddressProvider != nil {
		filerAddress = s.filerAddressProvider()
	}
	if filerAddress == "" {
		return nil, fmt.Errorf("filer address is required for FilerPolicyStore")
	}

	var policyNames []string

	err := s.withFilerClient(ctx, filerAddress, func(client filer_pb.SeaweedFilerClient) error {
		// List all entries in the policy directory
		request := &filer_pb.ListEntriesRequest{
			Directory:          s.basePath,
			Prefix:             "",
			StartFromFileName:  "",
			InclusiveStartFrom: false,
			Limit:              1000, // Process in batches of 1000
		}

		stream, err := client.ListEntries(ctx, request)
		if err != nil {
			return fmt.Errorf("failed to list policies: %v", err)
		}

		for {
			resp, err := stream.Recv()
			if err != nil {
				break // End of stream or error
			}

			if resp.Entry == nil || resp.Entry.IsDirectory {
				continue
			}

			if policyName, ok := s.policyNameFromFileName(resp.Entry.Name); ok {
				policyNames = append(policyNames, policyName)
			}
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	uniquePolicyNames := make([]string, 0, len(policyNames))
	seen := make(map[string]struct{}, len(policyNames))
	for _, policyName := range policyNames {
		if _, found := seen[policyName]; found {
			continue
		}
		seen[policyName] = struct{}{}
		uniquePolicyNames = append(uniquePolicyNames, policyName)
	}

	return uniquePolicyNames, nil
}

// Helper methods

// withFilerClient executes a function with a filer client
func (s *FilerPolicyStore) withFilerClient(ctx context.Context, filerAddress string, fn func(client filer_pb.SeaweedFilerClient) error) error {
	if filerAddress == "" {
		return fmt.Errorf("filer address is required for FilerPolicyStore")
	}

	if s.filerClient != nil {
		return s.filerClient(ctx, false, fn)
	}

	// Use the pb.WithGrpcFilerClient helper similar to existing SeaweedFS code
	return pb.WithGrpcFilerClient(false, 0, pb.ServerAddress(filerAddress), s.grpcDialOption, security.FilerAdminToken, fn)
}

func (s *FilerPolicyStore) filerAddress() string {
	if s.filerAddressProvider == nil {
		return ""
	}
	return s.filerAddressProvider()
}

// getPolicyPath returns the full path for a policy
func (s *FilerPolicyStore) getPolicyPath(policyName string) string {
	return s.basePath + "/" + s.getPolicyFileName(policyName)
}

// getPolicyFileName returns the filename for a policy
func (s *FilerPolicyStore) getPolicyFileName(policyName string) string {
	return s.getCanonicalPolicyFileName(policyName)
}

func (s *FilerPolicyStore) getLegacyPolicyFileName(policyName string) string {
	return "policy_" + policyName + ".json"
}

func (s *FilerPolicyStore) getCanonicalPolicyFileName(policyName string) string {
	return policyName + ".json"
}

func (s *FilerPolicyStore) getPolicyLookupFileNames(policyName string) []string {
	return []string{
		s.getCanonicalPolicyFileName(policyName),
		s.getLegacyPolicyFileName(policyName),
	}
}

func (s *FilerPolicyStore) policyNameFromFileName(fileName string) (string, bool) {
	if !strings.HasSuffix(fileName, ".json") {
		return "", false
	}
	policyName := strings.TrimSuffix(fileName, ".json")
	if strings.HasPrefix(fileName, "policy_") {
		policyName = strings.TrimPrefix(policyName, "policy_")
	}
	if s.isSupportedPolicyName(policyName) {
		return policyName, true
	}
	return "", false
}

func (s *FilerPolicyStore) isSupportedPolicyName(policyName string) bool {
	if policyName == "" {
		return false
	}
	// Bucket policies are stored alongside IAM policies but use the internal
	// "bucket-policy:<bucket>" naming scheme, which is intentionally outside the
	// public IAM policy-name validator.
	if strings.HasPrefix(policyName, "bucket-policy:") {
		return len(policyName) > len("bucket-policy:")
	}
	return credential.ValidatePolicyName(policyName) == nil
}

func (s *FilerPolicyStore) deleteLegacyPolicyFileIfPresent(ctx context.Context, client filer_pb.SeaweedFilerClient, policyName string) error {
	legacyFileName := s.getLegacyPolicyFileName(policyName)
	response, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{
		Directory:            s.basePath,
		Name:                 legacyFileName,
		IsDeleteData:         true,
		IsRecursive:          false,
		IgnoreRecursiveError: false,
	})
	if err != nil {
		if isNotFoundPolicyStoreError(err) {
			return nil
		}
		return fmt.Errorf("failed to delete legacy policy %s: %v", policyName, err)
	}
	if response.Error != "" {
		return fmt.Errorf("failed to delete legacy policy %s: %s", policyName, response.Error)
	}
	return nil
}

// savePolicyFile replaces the document in the file of a policy. What else the file has stays:
// the credential store keeps the description and the tags of the policy with it. An error of
// check leaves the file as it is.
func (s *FilerPolicyStore) savePolicyFile(ctx context.Context, client filer_pb.SeaweedFilerClient, fileName string, content []byte, check func(entry *filer_pb.Entry) error) error {
	return filer.ChangeEntry(ctx, client, s.basePath, fileName, func(entry *filer_pb.Entry) error {
		if check != nil {
			if err := check(entry); err != nil {
				return err
			}
		}
		delete(entry.Extended, filer.IamPolicyMigratedKey)
		filer.SetInlineContent(entry, content, util.Md5(content))
		entry.Attributes.FileMode = policyFileMode
		return nil
	})
}

func isNotFoundPolicyStoreError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound
}
