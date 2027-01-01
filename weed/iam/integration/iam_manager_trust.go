package integration

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
)

// ErrTrustPolicyDenied is wrapped when a role's trust policy does not admit
// the principal.
var ErrTrustPolicyDenied = errors.New("trust policy denies access to principal")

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

	roleDef, err := m.requestedRole(ctx, roleArn)
	if err != nil {
		return nil, fmt.Errorf("failed to get role %s: %w", utils.ExtractRoleNameFromArn(roleArn), err)
	}

	if roleDef.TrustPolicy == nil {
		return nil, fmt.Errorf("%w: role has no trust policy", ErrTrustPolicyDenied)
	}

	// Create evaluation context with RequestContext populated so that
	// principal matching works for specific (non-wildcard) principals.
	// Without this, evaluatePrincipalValue cannot look up "aws:PrincipalArn"
	// and always returns false for non-wildcard trust policy principals.
	requestContext := sts.TrustRequest(ctx)
	requestContext["principal"] = principalArn
	requestContext["aws:PrincipalArn"] = principalArn
	session := &sts.SessionInfo{}
	session.ExternalUserId, _ = requestContext["aws:username"].(string)
	delete(requestContext, "aws:username") // a federated user has none
	if caller := sts.CallerSession(ctx); caller != nil {
		session.ParentUser = caller.ParentUser
	}
	setPrincipalContext(requestContext, principalArn, session)
	evalCtx := &policy.EvaluationContext{
		Principal:      principalArn,
		Action:         "sts:AssumeRole",
		Resource:       roleArn,
		RequestContext: requestContext,
	}
	if caller := sts.CallerSession(ctx); caller != nil {
		if evalCtx.SessionOwners, err = m.SessionOwners(ctx, caller, principalArn); err != nil {
			return nil, err
		}
	}
	evalCtx.Accounts, evalCtx.AccountTrust = m.accountNames(principalArn), sts.AccountTrust(ctx)

	// Evaluate the trust policy
	if !m.evaluateTrustPolicy(roleDef.TrustPolicy, evalCtx) {
		return nil, fmt.Errorf("%w: %s", ErrTrustPolicyDenied, principalArn)
	}
	// Who logs in through a provider can have the name of a local user. What the trust
	// policy says of that user can refuse the login, as it did above, but there has to be
	// an Allow without.
	if _, federated := requestContext[policy.FederatedProviderKey]; federated {
		for _, key := range []string{"principal", "aws:PrincipalArn", "aws:principaltype", "aws:username", "aws:userid"} {
			delete(requestContext, key)
		}
		allows := *roleDef.TrustPolicy
		allows.Statement = slices.DeleteFunc(slices.Clone(allows.Statement), func(statement policy.Statement) bool {
			return statement.Effect == "Deny"
		})
		if !m.evaluateTrustPolicy(&allows, evalCtx) {
			return nil, fmt.Errorf("%w: %s of a provider", ErrTrustPolicyDenied, principalArn)
		}
	}

	return roleDef, nil
}

// accountNames returns the names that a trust policy can have for the account of a
// principal.
func (m *IAMManager) accountNames(principalArn string) []string {
	accountID := ""
	if m.stsService != nil && m.stsService.Config != nil {
		accountID = m.stsService.Config.AccountId
	}
	return utils.AccountNames(principalArn, iam.DefaultAccountID, accountID)
}

// accountID returns the account of this server, the placeholder if it has none.
func (m *IAMManager) accountID() string {
	if m.stsService != nil && m.stsService.Config != nil && m.stsService.Config.AccountId != "" {
		return m.stsService.Config.AccountId
	}
	return iam.DefaultAccountID
}

// webIdentityProviderNames returns the names that a trust policy can have for the
// provider of an issuer: the URL of the issuer, with and without its scheme, and
// the ARN of the provider. An ARN has the account of the provider, which is that
// of this server if it belongs to none, or leaves the account out, as the ARNs
// of roles do here.
func (m *IAMManager) webIdentityProviderNames(issuer, roleAccountID string) []string {
	account := m.accountID()
	if m.stsService != nil {
		// A provider of the IAM API goes by its ARN.
		if provider, ok := m.stsService.WebIdentityProvider(issuer, roleAccountID); ok {
			if arn := strings.SplitN(provider.Name(), ":", 6); len(arn) == 6 && arn[0] == "arn" && arn[4] != "" {
				account = arn[4]
			}
		}
	}
	names := []string{issuer, issuerWithoutScheme(issuer)}
	for _, accountID := range []string{account, ""} {
		if arn, err := DeriveOIDCProviderARN(accountID, issuer); err == nil {
			names = append(names, arn)
		}
	}
	return names
}

// addIssuerConditionKeys adds the claims of a token under the names that AWS has
// for them, the issuer without its scheme and the claim, such as
// token.actions.githubusercontent.com:sub. An issuer that is a single word, such as
// https://aws, gets none: its claims would pass for keys like aws:PrincipalArn, which
// say what is known of the request itself.
func addIssuerConditionKeys(requestContext, claims map[string]interface{}) {
	issuer, _ := claims["iss"].(string)
	name := issuerWithoutScheme(issuer)
	if !strings.ContainsAny(name, "./:") {
		return
	}
	for claim, value := range claims {
		requestContext[name+":"+claim] = value
	}
}

func issuerWithoutScheme(issuer string) string {
	if _, rest, found := strings.Cut(issuer, "://"); found {
		return rest
	}
	return issuer
}
