package credential

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

// InlinePolicyReader is an optional interface for credential stores that can
// tell the inline policies of a user or group, but do not keep new ones.
type InlinePolicyReader interface {
	ReadUserInlinePolicies(ctx context.Context, userName string) (map[string]policy_engine.PolicyDocument, error)
	ReadGroupInlinePolicies(ctx context.Context, groupName string) (map[string]policy_engine.PolicyDocument, error)
}

// ReadUserInlinePolicies returns the inline policies of a user by name, and an
// error if the store cannot tell. ListUserInlinePolicies has none then.
func (cm *CredentialManager) ReadUserInlinePolicies(ctx context.Context, userName string) (map[string]policy_engine.PolicyDocument, error) {
	if reader, ok := cm.Store.(InlinePolicyReader); ok {
		return reader.ReadUserInlinePolicies(ctx, userName)
	}
	if !cm.KeepsInlinePolicies() {
		return nil, fmt.Errorf("the %s credential store does not read inline policies", cm.Store.GetName())
	}
	return readInlinePolicies(ctx, userName, cm.ListUserInlinePolicies, cm.GetUserInlinePolicy)
}

// ReadGroupInlinePolicies is ReadUserInlinePolicies for a group.
func (cm *CredentialManager) ReadGroupInlinePolicies(ctx context.Context, groupName string) (map[string]policy_engine.PolicyDocument, error) {
	if reader, ok := cm.Store.(InlinePolicyReader); ok {
		return reader.ReadGroupInlinePolicies(ctx, groupName)
	}
	if err := cm.CheckGroupInlinePolicies(); err != nil {
		return nil, err
	}
	return readInlinePolicies(ctx, groupName, cm.ListGroupInlinePolicies, cm.GetGroupInlinePolicy)
}

func readInlinePolicies(ctx context.Context, owner string,
	list func(ctx context.Context, owner string) ([]string, error),
	get func(ctx context.Context, owner, policyName string) (*policy_engine.PolicyDocument, error),
) (map[string]policy_engine.PolicyDocument, error) {
	names, err := list(ctx, owner)
	if err != nil {
		return nil, err
	}
	documents := make(map[string]policy_engine.PolicyDocument, len(names))
	for _, name := range names {
		document, err := get(ctx, owner, name)
		if err != nil {
			return nil, fmt.Errorf("read inline policy %s of %s: %w", name, owner, err)
		}
		if document != nil { // else deleted meanwhile
			documents[name] = *document
		}
	}
	return documents, nil
}
