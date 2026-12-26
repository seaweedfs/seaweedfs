package integration

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
)

// ErrTrustPolicyDenied is wrapped when a role's trust policy does not admit
// the principal.
var ErrTrustPolicyDenied = errors.New("trust policy denies access to principal")

type trustRequestKey struct{}

// WithTrustRequest hands the condition keys of the request for a role, such as
// aws:SourceIp and sts:ExternalId, to the trust policy evaluations under ctx.
// For the session a user assumed for itself they include aws:username.
func WithTrustRequest(ctx context.Context, conditions map[string]interface{}) context.Context {
	return context.WithValue(ctx, trustRequestKey{}, conditions)
}

// trustRequestContext returns the keys WithTrustRequest put in ctx, for the
// evaluation to add those of the principal.
func trustRequestContext(ctx context.Context) map[string]interface{} {
	requestContext := make(map[string]interface{})
	conditions, _ := ctx.Value(trustRequestKey{}).(map[string]interface{})
	maps.Copy(requestContext, conditions)
	return requestContext
}

// ValidateTrustPolicyForPrincipal validates if a principal is allowed to assume a role
func (m *IAMManager) ValidateTrustPolicyForPrincipal(ctx context.Context, roleArn, principalArn string) error {
	_, err := m.ResolveRoleForPrincipal(ctx, roleArn, principalArn)
	return err
}

// ResolveRoleForPrincipal returns the role roleArn names if its trust policy
// admits principalArn. Issuing a session from the definition returned binds
// the session to the role whose trust was evaluated, not to a role that
// replaced it under the same name in between.
func (m *IAMManager) ResolveRoleForPrincipal(ctx context.Context, roleArn, principalArn string) (*RoleDefinition, error) {
	if !m.initialized {
		return nil, fmt.Errorf("IAM manager not initialized")
	}

	// Extract role name from ARN
	roleName := utils.ExtractRoleNameFromArn(roleArn)

	// Get role definition
	roleDef, err := m.roleStore.GetRole(ctx, m.getFilerAddress(), roleName)
	if err != nil {
		return nil, fmt.Errorf("failed to get role %s: %w", roleName, err)
	}

	if roleDef.TrustPolicy == nil {
		return nil, fmt.Errorf("%w: role has no trust policy", ErrTrustPolicyDenied)
	}

	// Create evaluation context with RequestContext populated so that
	// principal matching works for specific (non-wildcard) principals.
	// Without this, evaluatePrincipalValue cannot look up "aws:PrincipalArn"
	// and always returns false for non-wildcard trust policy principals.
	requestContext := trustRequestContext(ctx)
	requestContext["principal"] = principalArn
	requestContext["aws:PrincipalArn"] = principalArn
	session := &sts.SessionInfo{}
	session.ExternalUserId, _ = requestContext["aws:username"].(string)
	delete(requestContext, "aws:username") // a federated user has none
	setPrincipalContext(requestContext, principalArn, session)
	evalCtx := &policy.EvaluationContext{
		Principal:      principalArn,
		Action:         "sts:AssumeRole",
		Resource:       roleArn,
		RequestContext: requestContext,
	}

	// Evaluate the trust policy
	if !m.evaluateTrustPolicy(roleDef.TrustPolicy, evalCtx) {
		return nil, fmt.Errorf("%w: %s", ErrTrustPolicyDenied, principalArn)
	}

	return roleDef, nil
}
