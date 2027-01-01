package policy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
)

// Effect represents the policy evaluation result
type Effect string

const (
	EffectAllow Effect = "Allow"
	EffectDeny  Effect = "Deny"
)

var (
	policyVariablePattern = regexp.MustCompile(`\$\{([^}]+)\}`)
	// safePolicyVariables is the explicit allowlist of fixed-name variables.
	// Identity claims published under jwt:/saml:/oidc: are additionally accepted
	// as dynamic variables (see isSafePolicyVariable) so that any claim from a
	// cryptographically verified federated token can be used in policies.
	safePolicyVariables = map[string]bool{
		// AWS standard identity variables
		"aws:username":             true,
		"aws:userid":               true,
		"aws:PrincipalArn":         true,
		"aws:PrincipalAccount":     true,
		"aws:principaltype":        true,
		"aws:FederatedProvider":    true,
		"aws:PrincipalServiceName": true,
		// AWS request context (not from headers)
		"aws:SourceIp":        true,
		"aws:SecureTransport": true,
		"aws:CurrentTime":     true,
		"s3:prefix":           true,
		"s3:delimiter":        true,
		"s3:max-keys":         true,
	}
)

// isSafePolicyVariable reports whether a policy variable may be substituted
// with a value from RequestContext. The fixed allowlist covers AWS-defined
// variables; any jwt:/saml:/oidc:/aws:PrincipalTag/ claim is also allowed
// because those come from a validated identity token (the STS session JWT
// or federated assertion) and the claim set is controlled by the trusted
// identity provider.
func isSafePolicyVariable(variable string) bool {
	if safePolicyVariables[variable] {
		return true
	}
	return strings.HasPrefix(variable, "jwt:") ||
		strings.HasPrefix(variable, "saml:") ||
		strings.HasPrefix(variable, "oidc:") ||
		strings.HasPrefix(variable, "aws:PrincipalTag/") ||
		strings.HasPrefix(variable, "aws:RequestTag/")
}

// PolicyEngine evaluates policies against requests
type PolicyEngine struct {
	config      *PolicyEngineConfig
	initialized bool
	store       PolicyStore
	// runtimePolicies are the policies this server holds itself, by name
	runtimePolicies atomic.Pointer[map[string]*PolicyDocument]
}

// PolicyEngineConfig holds policy engine configuration
type PolicyEngineConfig struct {
	// DefaultEffect when no policies match (Allow or Deny)
	DefaultEffect string `json:"defaultEffect"`

	// StoreType specifies the policy store backend (memory, filer, etc.)
	StoreType string `json:"storeType"`

	// StoreConfig contains store-specific configuration
	StoreConfig map[string]interface{} `json:"storeConfig,omitempty"`
}

// PolicyDocument represents an IAM policy document
type PolicyDocument struct {
	// Version of the policy language (e.g., "2012-10-17")
	Version string `json:"Version"`

	// Id is an optional policy identifier
	Id string `json:"Id,omitempty"`

	// Statement contains the policy statements
	Statement []Statement `json:"Statement"`
}

// UnmarshalJSON implements json.Unmarshaler for PolicyDocument
func (d *PolicyDocument) UnmarshalJSON(data []byte) error {
	return d.unmarshal(data, false)
}

// unmarshal decodes a policy document whose Statement is a list, or a single
// statement without one, as AWS takes it too. strict makes an element that no
// policy has an error.
func (d *PolicyDocument) unmarshal(data []byte, strict bool) error {
	decode := func(data []byte, v any) error {
		decoder := json.NewDecoder(bytes.NewReader(data))
		if strict {
			decoder.DisallowUnknownFields()
		}
		return decoder.Decode(v)
	}
	var document struct {
		Version, Id string
		Statement   occurrences
	}
	if err := decode(data, &document); err != nil {
		return err
	}
	*d = PolicyDocument{Version: document.Version, Id: document.Id}
	if len(document.Statement) == 0 {
		return nil
	}
	if strict && len(document.Statement) > 1 {
		return errors.New("more than one Statement element")
	}
	statement := document.Statement[len(document.Statement)-1]
	if bytes.HasPrefix(statement, []byte("{")) {
		d.Statement = make([]Statement, 1)
		return decode(statement, &d.Statement[0])
	}
	return decode(statement, &d.Statement)
}

// occurrences has every value of an element, of which encoding/json keeps the last.
type occurrences []json.RawMessage

func (o *occurrences) UnmarshalJSON(value []byte) error {
	*o = append(*o, bytes.Clone(value))
	return nil
}

// SubmittedPolicy is a policy that a caller sends. An element that no policy has
// is an error in it, as in AWS: dropped like in a stored policy, a misspelt
// Condition would leave a statement that allows more than its author wrote. The same
// goes for a condition operator that the engine does not have.
type SubmittedPolicy struct{ PolicyDocument }

// UnmarshalJSON implements json.Unmarshaler for SubmittedPolicy
func (p *SubmittedPolicy) UnmarshalJSON(data []byte) error {
	if err := p.PolicyDocument.unmarshal(data, true); err != nil {
		return errors.New(strings.TrimPrefix(err.Error(), "json: "))
	}
	for i, statement := range p.Statement {
		for operator := range statement.Condition {
			if err := policy_engine.CheckOperator(operator); err != nil {
				return fmt.Errorf("statement %d: %w", i, err)
			}
		}
	}
	return nil
}

// Statement represents a single policy statement
type Statement struct {
	// Sid is an optional statement identifier
	Sid string `json:"Sid,omitempty"`

	// Effect specifies whether to Allow or Deny
	Effect string `json:"Effect"`

	// Principal specifies who the statement applies to (optional in role policies)
	Principal interface{} `json:"Principal,omitempty"`

	// NotPrincipal specifies who the statement does NOT apply to
	NotPrincipal interface{} `json:"NotPrincipal,omitempty"`

	// Action specifies the actions this statement applies to
	Action StringList `json:"Action"`

	// NotAction specifies actions this statement does NOT apply to
	NotAction StringList `json:"NotAction,omitempty"`

	// Resource specifies the resources this statement applies to
	Resource StringList `json:"Resource"`

	// NotResource specifies resources this statement does NOT apply to
	NotResource StringList `json:"NotResource,omitempty"`

	// Condition specifies conditions for when this statement applies
	Condition map[string]map[string]interface{} `json:"Condition,omitempty"`
}

// StringList handles fields that can be a string or a list of strings
type StringList []string

// UnmarshalJSON implements custom unmarshalling for StringList
func (sl *StringList) UnmarshalJSON(data []byte) error {
	// A list that a statement does not have, such as Resource beside NotResource,
	// is written as null. It is not a list of one empty string, which matches nothing.
	if string(data) == "null" {
		*sl = nil
		return nil
	}
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		*sl = []string{s}
		return nil
	}
	var sa []string
	if err := json.Unmarshal(data, &sa); err == nil {
		*sl = sa
		return nil
	}
	return fmt.Errorf("invalid string list")
}

// EvaluationContext provides context for policy evaluation
type EvaluationContext struct {
	// Principal making the request (e.g., "user:alice", "role:admin")
	Principal string `json:"principal"`

	// Action being requested (e.g., "s3:GetObject")
	Action string `json:"action"`

	// Resource being accessed (e.g., "arn:aws:s3:::bucket/key")
	Resource string `json:"resource"`

	// RequestContext contains additional request information
	RequestContext map[string]interface{} `json:"requestContext,omitempty"`

	// OriginalGrants has the x-amz-grant-* headers as the client wrote them, by
	// condition key. RequestContext has them in canonical form, and a Deny holds
	// for either.
	OriginalGrants map[string][]string `json:"originalGrants,omitempty"`

	// denies is set while the conditions of a Deny are checked.
	denies bool

	// SessionOwners are the ARNs of the role or the user whose session the
	// principal is. A statement for one of them is for the session as well.
	SessionOwners []string `json:"sessionOwners,omitempty"`

	// Accounts has the names that a trust policy can have for the account of the
	// principal: its id, and the ARN of its root. A Deny for the account holds for
	// everyone in it. An Allow leaves it to the account who may assume the role, as
	// in AWS: it holds if AccountTrust says that the policies of the principal do
	// allow that.
	Accounts     []string    `json:"accounts,omitempty"`
	AccountTrust func() bool `json:"-"`

	// FederatedProviders are other names of the identity provider that
	// aws:FederatedProvider holds one name of, such as its ARN. A Federated
	// principal can be any of them.
	FederatedProviders []string `json:"federatedProviders,omitempty"`
}

// namedBeside reports whether a statement with the effect is for the principal by another
// name than its own: that of the role or the user whose session it is, of its account, or
// the ARN of the anonymous identity.
// isNamed tells whether the statement has a name.
func (c *EvaluationContext) namedBeside(effect string, isNamed func(name string) bool) bool {
	if slices.ContainsFunc(c.SessionOwners, isNamed) {
		return true
	}
	if effect == "Deny" && c.Principal == policy_engine.AnonymousPrincipal && isNamed(policy_engine.AnonymousArn) {
		return true
	}
	return slices.ContainsFunc(c.Accounts, isNamed) && (effect == "Deny" || c.AccountTrust != nil && c.AccountTrust())
}

// contextValue returns the value of a condition key, read only under the
// spelling that the server stores it under: a claim spelled like the policy
// must not stand in for a key the request did not set.
func (c *EvaluationContext) contextValue(key string) (interface{}, bool) {
	value, exists := c.RequestContext[policy_engine.CanonicalConditionKey(key)]
	return value, exists
}

// withoutObjectTags returns the context of the same request for an object that
// has no tags.
func (c *EvaluationContext) withoutObjectTags() *EvaluationContext {
	untagged := *c
	untagged.RequestContext = maps.Clone(c.RequestContext)
	maps.DeleteFunc(untagged.RequestContext, func(key string, _ interface{}) bool {
		return strings.HasPrefix(key, policy_engine.ExistingObjectTagPrefix) && key != policy_engine.ExistingObjectTagPrefix
	})
	return &untagged
}

// withPrincipalArn returns the context with name as the only ARN of the caller.
func (c *EvaluationContext) withPrincipalArn(name string) *EvaluationContext {
	named := *c
	named.SessionOwners = nil
	named.RequestContext = maps.Clone(c.RequestContext)
	named.RequestContext[policy_engine.PrincipalArnKey] = name
	return &named
}

// withValue returns the context with value as the only one of a condition key.
func (c *EvaluationContext) withValue(key, value string) *EvaluationContext {
	named := *c
	if named.RequestContext = maps.Clone(c.RequestContext); named.RequestContext == nil {
		named.RequestContext = make(map[string]interface{})
	}
	named.RequestContext[policy_engine.CanonicalConditionKey(key)] = value
	return &named
}

// withOriginalGrants returns the context with the grants also as the client
// wrote them.
func (c *EvaluationContext) withOriginalGrants() *EvaluationContext {
	both := *c
	both.RequestContext = maps.Clone(c.RequestContext)
	for key, values := range c.OriginalGrants {
		both.RequestContext[key] = slices.Concat(conditionStrings(c.RequestContext[key]), values)
	}
	return &both
}

// EvaluationResult contains the result of policy evaluation
type EvaluationResult struct {
	// Effect is the final decision (Allow or Deny)
	Effect Effect `json:"effect"`

	// MatchingStatements contains statements that matched the request
	MatchingStatements []StatementMatch `json:"matchingStatements,omitempty"`

	// EvaluationDetails provides detailed evaluation information
	EvaluationDetails *EvaluationDetails `json:"evaluationDetails,omitempty"`
}

// StatementMatch represents a statement that matched during evaluation
type StatementMatch struct {
	// PolicyName is the name of the policy containing this statement
	PolicyName string `json:"policyName"`

	// StatementSid is the statement identifier
	StatementSid string `json:"statementSid,omitempty"`

	// Effect is the effect of this statement
	Effect Effect `json:"effect"`

	// Reason explains why this statement matched
	Reason string `json:"reason,omitempty"`
}

// EvaluationDetails provides detailed information about policy evaluation
type EvaluationDetails struct {
	// Principal that was evaluated
	Principal string `json:"principal"`

	// Action that was evaluated
	Action string `json:"action"`

	// Resource that was evaluated
	Resource string `json:"resource"`

	// PoliciesEvaluated lists all policies that were evaluated
	PoliciesEvaluated []string `json:"policiesEvaluated"`

	// ConditionsEvaluated lists all conditions that were evaluated
	ConditionsEvaluated []string `json:"conditionsEvaluated,omitempty"`
}

// PolicyStore defines the interface for storing and retrieving policies
type PolicyStore interface {
	// StorePolicy stores a policy document (filerAddress ignored for memory stores)
	StorePolicy(ctx context.Context, filerAddress string, name string, policy *PolicyDocument) error

	// GetPolicy retrieves a policy document (filerAddress ignored for memory stores)
	GetPolicy(ctx context.Context, filerAddress string, name string) (*PolicyDocument, error)

	// DeletePolicy deletes a policy document (filerAddress ignored for memory stores)
	DeletePolicy(ctx context.Context, filerAddress string, name string) error

	// ListPolicies lists all policy names (filerAddress ignored for memory stores)
	ListPolicies(ctx context.Context, filerAddress string) ([]string, error)
}

// NewPolicyEngine creates a new policy engine
func NewPolicyEngine() *PolicyEngine {
	return &PolicyEngine{}
}

// Initialize initializes the policy engine with configuration
func (e *PolicyEngine) Initialize(config *PolicyEngineConfig) error {
	if config == nil {
		return fmt.Errorf("config cannot be nil")
	}

	if err := e.validateConfig(config); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}

	e.config = config

	// Initialize policy store
	store, err := e.createPolicyStore(config)
	if err != nil {
		return fmt.Errorf("failed to create policy store: %w", err)
	}
	e.store = store

	e.initialized = true
	return nil
}

// InitializeWithProvider initializes the policy engine with configuration and a filer address provider
func (e *PolicyEngine) InitializeWithProvider(config *PolicyEngineConfig, filerAddressProvider func() string) error {
	if config == nil {
		return fmt.Errorf("config cannot be nil")
	}

	if err := e.validateConfig(config); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}

	e.config = config

	// Initialize policy store with provider
	store, err := e.createPolicyStoreWithProvider(config, filerAddressProvider)
	if err != nil {
		return fmt.Errorf("failed to create policy store: %w", err)
	}
	e.store = store

	e.initialized = true
	return nil
}

// validateConfig validates the policy engine configuration
func (e *PolicyEngine) validateConfig(config *PolicyEngineConfig) error {
	if config.DefaultEffect != "Allow" && config.DefaultEffect != "Deny" {
		return fmt.Errorf("invalid default effect: %s", config.DefaultEffect)
	}

	if config.StoreType == "" {
		config.StoreType = "filer" // Default to filer store for persistence
	}

	return nil
}

// createPolicyStore creates a policy store based on configuration
func (e *PolicyEngine) createPolicyStore(config *PolicyEngineConfig) (PolicyStore, error) {
	switch config.StoreType {
	case "memory":
		return NewMemoryPolicyStore(), nil
	case "", "filer":
		// Check if caching is explicitly disabled
		if config.StoreConfig != nil {
			if noCache, ok := config.StoreConfig["noCache"].(bool); ok && noCache {
				return NewFilerPolicyStore(config.StoreConfig, nil)
			}
		}
		// Default to generic cached filer store for better performance
		return NewGenericCachedPolicyStore(config.StoreConfig, nil)
	case "cached-filer", "generic-cached":
		return NewGenericCachedPolicyStore(config.StoreConfig, nil)
	default:
		return nil, fmt.Errorf("unsupported store type: %s", config.StoreType)
	}
}

// createPolicyStoreWithProvider creates a policy store with a filer address provider function
func (e *PolicyEngine) createPolicyStoreWithProvider(config *PolicyEngineConfig, filerAddressProvider func() string) (PolicyStore, error) {
	switch config.StoreType {
	case "memory":
		return NewMemoryPolicyStore(), nil
	case "", "filer":
		// Check if caching is explicitly disabled
		if config.StoreConfig != nil {
			if noCache, ok := config.StoreConfig["noCache"].(bool); ok && noCache {
				return NewFilerPolicyStore(config.StoreConfig, filerAddressProvider)
			}
		}
		// Default to generic cached filer store for better performance
		return NewGenericCachedPolicyStore(config.StoreConfig, filerAddressProvider)
	case "cached-filer", "generic-cached":
		return NewGenericCachedPolicyStore(config.StoreConfig, filerAddressProvider)
	default:
		return nil, fmt.Errorf("unsupported store type: %s", config.StoreType)
	}
}

// IsInitialized returns whether the engine is initialized
func (e *PolicyEngine) IsInitialized() bool {
	return e.initialized
}

// DefaultAllow returns whether the default effect is Allow
func (e *PolicyEngine) DefaultAllow() bool {
	if e.config == nil {
		return true // Default to Allow if not configured
	}
	return e.config.DefaultEffect == string(EffectAllow)
}

// AddPolicy adds a policy to the engine (filerAddress ignored for memory stores)
func (e *PolicyEngine) AddPolicy(filerAddress string, name string, policy *PolicyDocument) error {
	if !e.initialized {
		return fmt.Errorf("policy engine not initialized")
	}

	if name == "" {
		return fmt.Errorf("policy name cannot be empty")
	}

	if policy == nil {
		return fmt.Errorf("policy cannot be nil")
	}

	if err := ValidatePolicyDocument(policy); err != nil {
		return fmt.Errorf("invalid policy document: %w", err)
	}

	return e.store.StorePolicy(context.Background(), filerAddress, name, policy)
}

// SetRuntimePolicies installs the policies this server holds itself. They go ahead of
// the store, which does not get them and whose cached policies are read again. A nil
// document grants nothing and keeps its name taken.
func (e *PolicyEngine) SetRuntimePolicies(policies map[string]*PolicyDocument) {
	e.runtimePolicies.Store(&policies)
	if cached, ok := e.store.(interface{ ExpireCache() }); ok {
		cached.ExpireCache()
	}
}

func (e *PolicyEngine) lookupPolicy(ctx context.Context, runtime *map[string]*PolicyDocument, filerAddress string, name string) (*PolicyDocument, error) {
	if runtime != nil {
		if document, found := (*runtime)[name]; found {
			if document == nil {
				return nil, fmt.Errorf("policy %s of the config file cannot be used", name)
			}
			return copyPolicyDocument(document), nil
		}
	}
	return e.store.GetPolicy(ctx, filerAddress, name)
}

// GetPolicy returns the policy document this server holds itself or the one of the
// configured store, or an error when neither exists.
func (e *PolicyEngine) GetPolicy(ctx context.Context, filerAddress string, name string) (*PolicyDocument, error) {
	if !e.initialized {
		return nil, fmt.Errorf("policy engine not initialized")
	}

	if name == "" {
		return nil, fmt.Errorf("policy name cannot be empty")
	}

	return e.lookupPolicy(ctx, e.runtimePolicies.Load(), filerAddress, name)
}

// DeletePolicy removes a policy from the configured store.
func (e *PolicyEngine) DeletePolicy(ctx context.Context, filerAddress string, name string) error {
	if !e.initialized {
		return fmt.Errorf("policy engine not initialized")
	}

	if name == "" {
		return fmt.Errorf("policy name cannot be empty")
	}

	return e.store.DeletePolicy(ctx, filerAddress, name)
}

// StoreType returns the configured backend type for the policy store.
func (e *PolicyEngine) StoreType() string {
	if e.config == nil {
		return ""
	}
	return e.config.StoreType
}

// Evaluate evaluates policies against a request context (filerAddress ignored for memory stores):
// those stored under policyNames, and those that only the principal has, in inline by name.
func (e *PolicyEngine) Evaluate(ctx context.Context, filerAddress string, evalCtx *EvaluationContext, policyNames []string, inline map[string]*PolicyDocument) (*EvaluationResult, error) {
	if !e.initialized {
		return nil, fmt.Errorf("policy engine not initialized")
	}

	if evalCtx == nil {
		return nil, fmt.Errorf("evaluation context cannot be nil")
	}

	result := &EvaluationResult{
		Effect: Effect(e.config.DefaultEffect),
		EvaluationDetails: &EvaluationDetails{
			Principal:         evalCtx.Principal,
			Action:            evalCtx.Action,
			Resource:          evalCtx.Resource,
			PoliciesEvaluated: slices.Concat(policyNames, slices.Sorted(maps.Keys(inline))),
		},
	}

	var matchingStatements []StatementMatch
	explicitDeny := false
	hasAllow := false

	// Evaluate each statement in the policy
	evaluate := func(policyName string, policy *PolicyDocument) {
		for _, statement := range policy.Statement {
			e.noteObjectTagUse(ctx, &statement, evalCtx)
			if e.statementMatches(&statement, evalCtx) {
				match := StatementMatch{
					PolicyName:   policyName,
					StatementSid: statement.Sid,
					Effect:       Effect(statement.Effect),
					Reason:       "Action, Resource, and Condition matched",
				}
				matchingStatements = append(matchingStatements, match)

				if statement.Effect == "Deny" {
					explicitDeny = true
				} else if statement.Effect == "Allow" {
					hasAllow = true
				}
			}
		}
	}

	// Evaluate each policy, all of them as of the same SetRuntimePolicies
	runtime := e.runtimePolicies.Load()
	for _, policyName := range policyNames {
		policy, err := e.lookupPolicy(ctx, runtime, filerAddress, policyName)
		if err != nil {
			continue // Skip policies that can't be loaded
		}
		evaluate(policyName, policy)
	}
	for policyName, policy := range inline {
		evaluate(policyName, policy)
	}

	result.MatchingStatements = matchingStatements

	// AWS IAM evaluation logic:
	// 1. If there's an explicit Deny, the result is Deny
	// 2. If there's an Allow and no Deny, the result is Allow
	// 3. Otherwise, use the default effect
	if explicitDeny {
		result.Effect = EffectDeny
	} else if hasAllow {
		result.Effect = EffectAllow
	}

	return result, nil
}

// EvaluateTrustPolicy evaluates a trust policy document directly (without storing it)
// This is used for AssumeRole/AssumeRoleWithWebIdentity trust policy validation
func (e *PolicyEngine) EvaluateTrustPolicy(ctx context.Context, trustPolicy *PolicyDocument, evalCtx *EvaluationContext) (*EvaluationResult, error) {
	if !e.initialized {
		return nil, fmt.Errorf("policy engine not initialized")
	}

	if evalCtx == nil {
		return nil, fmt.Errorf("evaluation context cannot be nil")
	}

	if trustPolicy == nil {
		return nil, fmt.Errorf("trust policy cannot be nil")
	}

	// A trust policy is deny-by-default, whatever the engine's DefaultEffect:
	// a role may be assumed only by a principal a trust statement explicitly
	// allows.
	result := &EvaluationResult{
		Effect: EffectDeny,
		EvaluationDetails: &EvaluationDetails{
			Principal:         evalCtx.Principal,
			Action:            evalCtx.Action,
			Resource:          evalCtx.Resource,
			PoliciesEvaluated: []string{"trust-policy"},
		},
	}

	var matchingStatements []StatementMatch
	explicitDeny := false
	hasAllow := false

	// Evaluate each statement in the trust policy
	for _, statement := range trustPolicy.Statement {
		if e.statementMatches(&statement, evalCtx) {
			match := StatementMatch{
				PolicyName:   "trust-policy",
				StatementSid: statement.Sid,
				Effect:       Effect(statement.Effect),
				Reason:       "Principal, Action, and Condition matched",
			}
			matchingStatements = append(matchingStatements, match)

			if statement.Effect == "Deny" {
				explicitDeny = true
			} else if statement.Effect == "Allow" {
				hasAllow = true
			}
		}
	}

	result.MatchingStatements = matchingStatements

	// AWS IAM evaluation logic:
	// 1. If there's an explicit Deny, the result is Deny
	// 2. If there's an Allow and no Deny, the result is Allow
	// 3. Otherwise, the implicit deny stands
	if explicitDeny {
		result.Effect = EffectDeny
	} else if hasAllow {
		result.Effect = EffectAllow
	}

	return result, nil
}

// EvaluatePolicyDocument evaluates a single policy document without storing it.
// defaultEffect controls the fallback result when no statements match.
func (e *PolicyEngine) EvaluatePolicyDocument(ctx context.Context, evalCtx *EvaluationContext, policyName string, policyDoc *PolicyDocument, defaultEffect Effect) (*EvaluationResult, error) {
	if !e.initialized {
		return nil, fmt.Errorf("policy engine not initialized")
	}

	if evalCtx == nil {
		return nil, fmt.Errorf("evaluation context cannot be nil")
	}

	if policyDoc == nil {
		return nil, fmt.Errorf("policy document cannot be nil")
	}

	if policyName == "" {
		policyName = "inline-policy"
	}

	result := &EvaluationResult{
		Effect: defaultEffect,
		EvaluationDetails: &EvaluationDetails{
			Principal:         evalCtx.Principal,
			Action:            evalCtx.Action,
			Resource:          evalCtx.Resource,
			PoliciesEvaluated: []string{policyName},
		},
	}

	var matchingStatements []StatementMatch
	explicitDeny := false
	hasAllow := false

	for _, statement := range policyDoc.Statement {
		e.noteObjectTagUse(ctx, &statement, evalCtx)
		if e.statementMatches(&statement, evalCtx) {
			match := StatementMatch{
				PolicyName:   policyName,
				StatementSid: statement.Sid,
				Effect:       Effect(statement.Effect),
				Reason:       "Action, Resource, and Condition matched",
			}
			matchingStatements = append(matchingStatements, match)

			if statement.Effect == "Deny" {
				explicitDeny = true
			} else if statement.Effect == "Allow" {
				hasAllow = true
			}
		}
	}

	result.MatchingStatements = matchingStatements

	if explicitDeny {
		result.Effect = EffectDeny
	} else if hasAllow {
		result.Effect = EffectAllow
	}

	return result, nil
}

// statementMatches checks if a statement matches the evaluation context
func (e *PolicyEngine) statementMatches(statement *Statement, evalCtx *EvaluationContext) bool {
	if !e.statementApplies(statement, evalCtx) {
		return false
	}
	if statement.Effect == "Deny" && len(evalCtx.OriginalGrants) > 0 {
		deny := *evalCtx
		deny.denies = true
		evalCtx = &deny
	}
	if !e.matchesConditions(statement.Condition, evalCtx, statement.Effect) {
		return false
	}
	// The tags of an object do not grant s3:PutObject and others that
	// IsExistingObjectTagAction leaves out: an Allow has to hold for an object
	// without tags too. They can keep the caller from any action.
	return statement.Effect != "Allow" || !policy_engine.HasExistingObjectTagKey(statement.Condition) ||
		policy_engine.IsExistingObjectTagAction(evalCtx.Action) || e.matchesConditions(statement.Condition, evalCtx.withoutObjectTags(), statement.Effect)
}

// noteObjectTagUse tells the caller when a statement that applies to the
// request decides on the tags of the object.
func (e *PolicyEngine) noteObjectTagUse(ctx context.Context, statement *Statement, evalCtx *EvaluationContext) {
	if policy_engine.HasExistingObjectTagKey(statement.Condition) && e.statementApplies(statement, evalCtx) {
		policy_engine.NoteObjectTagUse(ctx)
	}
}

// statementApplies checks the principal, action and resource of a statement.
func (e *PolicyEngine) statementApplies(statement *Statement, evalCtx *EvaluationContext) bool {
	// Check principal match (for trust policies)
	// If Principal field is present, it must match
	if statement.Principal != nil {
		// A stored Deny with an empty Principal keeps denying everybody.
		principals, isMap := statement.Principal.(map[string]interface{})
		deniesAll := isMap && len(principals) == 0 && statement.Effect == "Deny"
		if !deniesAll && !e.matchesPrincipal(statement.Principal, statement.Effect, evalCtx) {
			return false
		}
	}

	if statement.NotPrincipal != nil && e.excludedByNotPrincipal(statement, evalCtx) {
		return false
	}

	// Check action match
	if len(statement.Action) > 0 || len(statement.NotAction) == 0 {
		if !e.matchesActions(statement.Action, evalCtx.Action, evalCtx) {
			return false
		}
	}
	if len(statement.NotAction) > 0 && e.excludedByNotAction(statement, evalCtx) {
		return false
	}

	// A trust policy statement names principals, not resources. Several role
	// ARN spellings resolve to one role, so an sts: Deny matches every role.
	// An sts: Allow is scoped only by the role it assumes.
	stsAction := strings.HasPrefix(evalCtx.Action, "sts:")
	roleName := utils.ExtractRoleNameFromArn(evalCtx.Resource)
	skipResource := stsAction && (statement.Principal != nil || statement.Effect == "Deny" || roleName == "")
	if !skipResource && len(statement.Resource) > 0 && !e.matchesResources(statement.Resource, evalCtx.Resource, evalCtx) {
		return false
	}
	checkNotResource := !stsAction || (statement.Principal == nil && roleName != "")
	return !checkNotResource || len(statement.NotResource) == 0 || !e.excludedByNotResource(statement, evalCtx)
}

// excludedByNotPrincipal reports whether NotPrincipal names the caller. The name of
// its role is enough to except a session from an Allow, but as in AWS not from a Deny.
func (e *PolicyEngine) excludedByNotPrincipal(statement *Statement, evalCtx *EvaluationContext) bool {
	allow := statement.Effect == "Allow"
	principals, isMap := statement.NotPrincipal.(map[string]interface{})
	if !isMap {
		principals = map[string]interface{}{"AWS": statement.NotPrincipal}
	}
	for principalType, value := range principals {
		contextKey := getPrincipalContextKey(principalType)
		callers := conditionStrings(evalCtx.RequestContext[contextKey])
		if contextKey == federatedProviderKey {
			callers = slices.Concat(callers, evalCtx.FederatedProviders)
		}
		if principalType == "AWS" && allow {
			callers = slices.Concat(callers, evalCtx.SessionOwners)
			if evalCtx.Principal == policy_engine.AnonymousPrincipal {
				callers = append(callers, policy_engine.AnonymousArn)
			}
		}
		names := conditionStrings(value)
		if allow && hasUnresolvedVariable(names, evalCtx) {
			return true
		}
		for _, name := range names {
			if slices.ContainsFunc(callers, func(caller string) bool { return awsIAMResourceMatch(name, caller, evalCtx) }) {
				return true
			}
		}
	}
	return false
}

// excludedByNotAction reports whether NotAction names the action. A request can be for
// s3:*, which an Allow that excepts any S3 action does not grant.
func (e *PolicyEngine) excludedByNotAction(statement *Statement, evalCtx *EvaluationContext) bool {
	if e.matchesActions(statement.NotAction, evalCtx.Action, evalCtx) {
		return true
	}
	return statement.Effect == "Allow" && (hasUnresolvedVariable(statement.NotAction, evalCtx) ||
		slices.ContainsFunc(statement.NotAction, func(action string) bool { return awsIAMMatch(evalCtx.Action, action, evalCtx) }))
}

// excludedByNotResource reports whether NotResource takes the resource out of
// the statement. An Allow whose NotResource names a variable the request does
// not supply grants nothing. Several role ARN spellings resolve to one role,
// so an sts: action compares role names, and a pattern that names no role or
// an unsupplied variable excludes only an Allow.
func (e *PolicyEngine) excludedByNotResource(statement *Statement, evalCtx *EvaluationContext) bool {
	allow := statement.Effect == "Allow"
	if allow && hasUnresolvedVariable(statement.NotResource, evalCtx) {
		return true
	}
	if !strings.HasPrefix(evalCtx.Action, "sts:") {
		return e.matchesResources(statement.NotResource, evalCtx.Resource, evalCtx)
	}
	roleName := utils.ExtractRoleNameFromArn(evalCtx.Resource)
	for _, pattern := range statement.NotResource {
		patternRole := roleNamePattern(pattern)
		if patternRole == "" || hasUnresolvedVariable([]string{pattern}, evalCtx) {
			if allow {
				return true
			}
			continue
		}
		if awsIAMResourceMatch(patternRole, roleName, evalCtx) {
			return true
		}
	}
	return false
}

// hasUnresolvedVariable reports whether a pattern names a variable the request
// does not supply.
func hasUnresolvedVariable(patterns []string, evalCtx *EvaluationContext) bool {
	for _, pattern := range patterns {
		for _, variable := range policyVariablePattern.FindAllString(pattern, -1) {
			if expandPolicyVariables(variable, evalCtx) == variable {
				return true
			}
		}
	}
	return false
}

// roleNamePattern extracts the role name pattern from a role ARN pattern. A
// colon inside a policy variable such as ${aws:username} does not separate
// ARN fields. A pattern holding the NUL used as the mask names no role.
func roleNamePattern(pattern string) string {
	if strings.Contains(pattern, "\x00") {
		return ""
	}
	masked := policyVariablePattern.ReplaceAllStringFunc(pattern, func(variable string) string {
		return strings.ReplaceAll(variable, ":", "\x00")
	})
	return strings.ReplaceAll(utils.ExtractRoleNameFromArn(masked), "\x00", ":")
}

// multipartActionSet contains lowercased S3 multipart upload actions that are
// implicitly granted when s3:PutObject is allowed, since multipart upload is an
// implementation detail of putting objects. Keys are lowercased for
// case-insensitive lookup (AWS IAM actions are case-insensitive).
var multipartActionSet = map[string]bool{
	"s3:createmultipartupload":      true,
	"s3:uploadpart":                 true,
	"s3:completemultipartupload":    true,
	"s3:abortmultipartupload":       true,
	"s3:listmultipartuploadparts":   true,
	"s3:listbucketmultipartuploads": true,
}

// matchesActions checks if any action in the list matches the requested action.
// It also implicitly grants multipart upload actions when s3:PutObject is allowed,
// mirroring the behavior in the S3 API policy engine (see PR #8445).
func (e *PolicyEngine) matchesActions(actions []string, requestedAction string, evalCtx *EvaluationContext) bool {
	isMultipart := multipartActionSet[strings.ToLower(requestedAction)]
	for _, action := range actions {
		if awsIAMMatch(action, requestedAction, evalCtx) {
			return true
		}
		if isMultipart && awsIAMMatch(action, "s3:PutObject", evalCtx) {
			return true
		}
	}
	return false
}

// matchesResources checks if any resource in the list matches the requested resource
func (e *PolicyEngine) matchesResources(resources []string, requestedResource string, evalCtx *EvaluationContext) bool {
	for _, resource := range resources {
		if awsIAMResourceMatch(policy_engine.CanonicalIAMResource(resource), requestedResource, evalCtx) {
			return true
		}
		// An sts: action is authorized against the ARN that its caller has for the role.
		if strings.HasPrefix(evalCtx.Action, "sts:") && awsIAMResourceMatch(resource, requestedResource, evalCtx) {
			return true
		}
	}
	return false
}

// matchesPrincipal checks if the principal in the statement matches the evaluation context
// This is used for trust policy evaluation (e.g., AssumeRole, AssumeRoleWithWebIdentity)
func (e *PolicyEngine) matchesPrincipal(principal interface{}, effect string, evalCtx *EvaluationContext) bool {
	// Handle plain string principal (e.g., "*" or "arn:aws:iam::...")
	if principalStr, ok := principal.(string); ok {
		// Check wildcard FIRST before context validation
		// This allows "*" to work without requiring context
		if principalStr == "*" {
			return true
		}

		// For non-wildcard string principals, we'd need specific matching logic
		// For now, treat as a match if it equals the principal in context, or
		// whose session that is, or its account
		if contextPrincipal, exists := evalCtx.RequestContext["principal"]; exists {
			if contextPrincipalStr, ok := contextPrincipal.(string); ok {
				return principalStr == contextPrincipalStr ||
					evalCtx.namedBeside(effect, func(name string) bool { return name == principalStr })
			}
		}
		return false
	}

	// Handle structured principal (e.g., {"Federated": "*"} or {"AWS": "arn:..."})
	if principalMap, ok := principal.(map[string]interface{}); ok {
		// It is for each principal that it names, whatever the type (Federated, AWS,
		// Service, etc.): a caller is only one of them. A "*" beside another type is for
		// the callers of its own type, unless every type matches.
		matchesAll := len(principalMap) > 0
		for principalType, principalValue := range principalMap {
			// Get the context key for this principal type
			contextKey := getPrincipalContextKey(principalType)

			matches := e.evaluatePrincipalValue(principalValue, evalCtx, contextKey) ||
				principalType == "AWS" && evalCtx.namedBeside(effect, func(name string) bool { return principalHasName(principalValue, name) })
			if _, ofType := evalCtx.RequestContext[contextKey]; matches && ofType {
				return true
			}
			matchesAll = matchesAll && matches
		}
		return matchesAll
	}

	// Unknown principal format
	return false
}

// principalHasName reports whether an AWS principal of a statement is name, or a list with it.
func principalHasName(principalValue interface{}, name string) bool {
	switch principals := principalValue.(type) {
	case string:
		return principals == name
	case []string:
		return slices.Contains(principals, name)
	case []interface{}:
		return slices.Contains(principals, interface{}(name))
	}
	return false
}

// evaluatePrincipalValue evaluates a principal value against the evaluation context
// This handles wildcards, which need no principal in the context, and arrays
func (e *PolicyEngine) evaluatePrincipalValue(principalValue interface{}, evalCtx *EvaluationContext, contextKey string) bool {
	var names []string
	if name, ok := evalCtx.RequestContext[contextKey].(string); ok {
		names = append(names, name)
	}
	if contextKey == federatedProviderKey {
		names = append(names, evalCtx.FederatedProviders...)
	}
	matches := func(principal string) bool {
		return principal == "*" || slices.Contains(names, principal)
	}

	switch principals := principalValue.(type) {
	case string:
		return matches(principals)
	case []string:
		return slices.ContainsFunc(principals, matches)
	case []interface{}:
		return slices.ContainsFunc(principals, func(principal interface{}) bool {
			name, ok := principal.(string)
			return ok && matches(name)
		})
	}
	return false
}

// federatedProviderKey is the condition key with the identity provider of a
// federated principal.
const federatedProviderKey = "aws:FederatedProvider"

// getPrincipalContextKey returns the context key for a given principal type
// Uses AWS-compatible context keys for maximum compatibility
func getPrincipalContextKey(principalType string) string {
	switch principalType {
	case "Federated":
		// For federated identity (OIDC/SAML), use the standard AWS context key
		// This is typically populated with the identity provider ARN or URL
		return federatedProviderKey
	case "AWS":
		// For AWS principals (IAM users/roles), use the principal ARN
		return "aws:PrincipalArn"
	case "Service":
		// For AWS service principals
		return "aws:PrincipalServiceName"
	default:
		// For any other principal type, use aws: prefix for compatibility
		return "aws:Principal" + principalType
	}
}

// matchesConditions checks if all conditions are satisfied
func (e *PolicyEngine) matchesConditions(conditions map[string]map[string]interface{}, evalCtx *EvaluationContext, effect string) bool {
	if len(conditions) == 0 {
		return true // No conditions means always match
	}

	for conditionType, conditionBlock := range conditions {
		if err := policy_engine.CheckOperator(conditionType); err != nil {
			glog.Warningf("%s statement: %v", effect, err)
			if effect == "Deny" {
				continue // the other conditions decide
			}
			return false
		}
		for key, value := range conditionBlock {
			if evalCtx.Principal == policy_engine.AnonymousPrincipal {
				satisfied, known := policy_engine.SatisfiedByAnonymous(conditionType, key, effect == "Deny", func(name string) bool {
					named := evalCtx
					if name != "" {
						named = evalCtx.withValue(key, name)
					}
					return e.evaluateConditionBlock(conditionType, map[string]interface{}{key: value}, named)
				})
				if known {
					if !satisfied {
						return false
					}
					conditionBlock = maps.Clone(conditionBlock)
					delete(conditionBlock, key)
					continue
				}
			}
			if policy_engine.CanonicalConditionKey(key) != policy_engine.CopySourceKey || strings.Contains(conditionType, "Null") {
				continue
			}
			if !e.matchesCopySource(conditionType, value, evalCtx, effect) {
				return false
			}
			conditionBlock = maps.Clone(conditionBlock)
			delete(conditionBlock, key)
		}
		if !e.evaluateConditionBlock(conditionType, conditionBlock, evalCtx) {
			return false
		}
	}

	return true
}

// matchesCopySource checks a condition on the object that a request copies.
func (e *PolicyEngine) matchesCopySource(conditionType string, value interface{}, evalCtx *EvaluationContext, effect string) bool {
	version, _ := evalCtx.contextValue(policy_engine.CopySourceVersionKey)
	patterns := policy_engine.CopySourcePatterns(conditionType, conditionStrings(value), conditionStrings(version), func(v string) string {
		return expandPolicyVariables(v, evalCtx)
	})
	satisfied := e.evaluateConditionBlock(conditionType, map[string]interface{}{policy_engine.CopySourceKey: patterns}, evalCtx)
	if _, sent := evalCtx.contextValue(policy_engine.CopySourceHeaderKey); sent && policy_engine.ComparesCopySourceHeader(conditionType, effect == "Deny", satisfied) {
		return e.evaluateConditionBlock(conditionType, map[string]interface{}{policy_engine.CopySourceHeaderKey: value}, evalCtx)
	}
	return satisfied
}

func isEmptyList(value interface{}) bool {
	switch list := value.(type) {
	case []string:
		return len(list) == 0
	case []interface{}:
		return len(list) == 0
	}
	return false
}

// evaluateConditionBlock evaluates a single condition block
func (e *PolicyEngine) evaluateConditionBlock(conditionType string, block map[string]interface{}, evalCtx *EvaluationContext) bool {
	if arn, exists := evalCtx.contextValue(policy_engine.PrincipalArnKey); exists && len(evalCtx.SessionOwners) > 0 {
		for key, value := range block {
			if policy_engine.CanonicalConditionKey(key) != policy_engine.PrincipalArnKey {
				continue
			}
			names := slices.Concat(conditionStrings(arn), evalCtx.SessionOwners)
			if !policy_engine.SatisfiedByNames(conditionType, names, func(name string) bool {
				return e.evaluateConditionBlock(conditionType, map[string]interface{}{key: value}, evalCtx.withPrincipalArn(name))
			}) {
				return false
			}
			block = maps.Clone(block)
			delete(block, key)
		}
	}

	// Parse set operators (prefixes)
	forAnyValue := strings.HasPrefix(conditionType, "ForAnyValue:")
	forAllValues := false
	if strings.HasPrefix(conditionType, "ForAllValues:") {
		forAllValues = true
		conditionType = strings.TrimPrefix(conditionType, "ForAllValues:")
	} else if forAnyValue {
		conditionType = strings.TrimPrefix(conditionType, "ForAnyValue:")
		// ForAnyValue is the default behavior (Any context value matches Any condition value),
		// so we just strip the prefix
	}

	for key, value := range block {
		if policy_engine.IsGrantConditionKey(policy_engine.CanonicalConditionKey(key)) {
			values := conditionStrings(value)
			if all := policy_engine.WithCanonicalGrants(values); len(all) > len(values) {
				block = maps.Clone(block)
				block[key] = all
			}
		}
	}

	if base, ifExists := policy_engine.CutIfExists(conditionType); ifExists {
		if _, err := policy_engine.GetConditionEvaluator(base); err != nil {
			return false
		}
		// Keys the request does not carry match, so only the others are compared.
		// The tags of an object are not missing before they are read.
		_, tagsRead := evalCtx.contextValue(policy_engine.ExistingObjectTagPrefix)
		present := make(map[string]interface{}, len(block))
		for key, value := range block {
			_, exists := evalCtx.contextValue(key)
			if exists || !tagsRead && strings.HasPrefix(policy_engine.CanonicalConditionKey(key), policy_engine.ExistingObjectTagPrefix) {
				present[key] = value
			}
		}
		conditionType, block = base, present
	}

	switch conditionType {
	case "StringEquals", "StringLike", "StringEqualsIgnoreCase", "StringLikeIgnoreCase", "ArnEquals", "ArnLike":
		if evalCtx.denies && !forAllValues {
			evalCtx = evalCtx.withOriginalGrants()
		}
	case "StringNotEquals", "StringNotLike", "StringNotEqualsIgnoreCase", "StringNotLikeIgnoreCase":
		// To an operator without a set qualifier, a key with an empty list, such as
		// that of the groups of a user who is in none, is like a missing one: any
		// value is another one.
		if !forAnyValue && !forAllValues {
			present := make(map[string]interface{}, len(block))
			for key, value := range block {
				if contextValue, _ := evalCtx.contextValue(key); !isEmptyList(contextValue) {
					present[key] = value
				}
			}
			block = present
		}
	}

	switch conditionType {
	// IP Address conditions
	case "IpAddress":
		return e.evaluateIPCondition(block, evalCtx, true, forAllValues)
	case "NotIpAddress":
		return e.evaluateIPCondition(block, evalCtx, false, forAllValues)

	// ARN conditions; AWS defines Equals and Like alike.
	case "ArnEquals", "ArnLike":
		return evaluateArnCondition(block, evalCtx, false, forAllValues, forAnyValue)
	case "ArnNotEquals", "ArnNotLike":
		return evaluateArnCondition(block, evalCtx, true, forAllValues, forAnyValue)

	// String conditions
	case "StringEquals":
		return e.EvaluateStringCondition(block, evalCtx, true, false, forAllValues)
	case "StringNotEquals":
		return e.EvaluateStringCondition(block, evalCtx, false, false, forAllValues)
	case "StringLike":
		return e.EvaluateStringCondition(block, evalCtx, true, true, forAllValues)
	case "StringNotLike":
		return e.EvaluateStringCondition(block, evalCtx, false, true, forAllValues)
	case "StringEqualsIgnoreCase":
		return e.evaluateStringConditionIgnoreCase(block, evalCtx, true, false, forAllValues)
	case "StringNotEqualsIgnoreCase":
		return e.evaluateStringConditionIgnoreCase(block, evalCtx, false, false, forAllValues)
	case "StringNotLikeIgnoreCase":
		return e.evaluateStringConditionIgnoreCase(block, evalCtx, false, true, forAllValues)
	case "StringLikeIgnoreCase":
		return e.evaluateStringConditionIgnoreCase(block, evalCtx, true, true, forAllValues)

	// Numeric conditions
	case "NumericEquals":
		return e.evaluateNumericCondition(block, evalCtx, "==", forAllValues)
	case "NumericNotEquals":
		return e.evaluateNumericCondition(block, evalCtx, "!=", forAllValues)
	case "NumericLessThan":
		return e.evaluateNumericCondition(block, evalCtx, "<", forAllValues)
	case "NumericLessThanEquals":
		return e.evaluateNumericCondition(block, evalCtx, "<=", forAllValues)
	case "NumericGreaterThan":
		return e.evaluateNumericCondition(block, evalCtx, ">", forAllValues)
	case "NumericGreaterThanEquals":
		return e.evaluateNumericCondition(block, evalCtx, ">=", forAllValues)

	// Date conditions
	case "DateEquals":
		return e.evaluateDateCondition(block, evalCtx, "==", forAllValues)
	case "DateNotEquals":
		return e.evaluateDateCondition(block, evalCtx, "!=", forAllValues)
	case "DateLessThan":
		return e.evaluateDateCondition(block, evalCtx, "<", forAllValues)
	case "DateLessThanEquals":
		return e.evaluateDateCondition(block, evalCtx, "<=", forAllValues)
	case "DateGreaterThan":
		return e.evaluateDateCondition(block, evalCtx, ">", forAllValues)
	case "DateGreaterThanEquals":
		return e.evaluateDateCondition(block, evalCtx, ">=", forAllValues)

	// Boolean conditions
	case "Bool":
		return e.evaluateBoolCondition(block, evalCtx, forAllValues)

	// Null conditions
	case "Null":
		return e.evaluateNullCondition(block, evalCtx)

	default:
		// matchesConditions has checked the operator
		return false
	}
}

// evaluateArnCondition evaluates ARN conditions. A key without a value matches
// ForAllValues, never ForAnyValue, and without either only a negated operator.
func evaluateArnCondition(block map[string]interface{}, evalCtx *EvaluationContext, negated, forAllValues, forAnyValue bool) bool {
	for key, patterns := range block {
		contextValue, _ := evalCtx.contextValue(key)
		values, matching := conditionStrings(contextValue), 0
		for _, value := range values {
			if slices.ContainsFunc(conditionStrings(patterns), func(pattern string) bool {
				return policy_engine.MatchArn(pattern, value, func(pattern, value string) bool {
					return awsIAMResourceMatch(pattern, value, evalCtx)
				})
			}) {
				matching++
			}
		}
		var satisfied bool
		switch {
		case forAnyValue && negated:
			satisfied = matching < len(values)
		case negated:
			satisfied = matching == 0
		case forAllValues:
			satisfied = matching == len(values)
		default:
			satisfied = matching > 0
		}
		if !satisfied {
			return false
		}
	}
	return true
}

// conditionStrings returns a value of the policy or of the request as strings,
// and none for a missing, null or empty one.
func conditionStrings(value interface{}) []string {
	switch v := value.(type) {
	case nil:
		return nil
	case string:
		return []string{v}
	case []string:
		return v
	case []interface{}:
		var values []string
		for _, item := range v {
			switch item.(type) {
			case map[string]interface{}, []interface{}: // nothing to compare
			default:
				values = append(values, conditionStrings(item)...)
			}
		}
		return values
	default:
		return []string{fmt.Sprintf("%v", v)}
	}
}

// evaluateIPCondition evaluates IP address conditions
func (e *PolicyEngine) evaluateIPCondition(block map[string]interface{}, evalCtx *EvaluationContext, shouldMatch bool, forAllValues bool) bool {
	for conditionKey, conditionValue := range block {
		contextValue, exists := evalCtx.contextValue(conditionKey)
		if !exists {
			// If missing key: fails positive match, skips negative match
			if shouldMatch {
				return false
			}
			continue
		}

		// Normalize context values
		var contextIPs []string
		switch v := contextValue.(type) {
		case string:
			contextIPs = []string{v}
		case []string:
			contextIPs = v
		case []interface{}:
			for _, item := range v {
				if s, ok := item.(string); ok {
					contextIPs = append(contextIPs, s)
				}
			}
		default:
			contextIPs = []string{fmt.Sprintf("%v", contextValue)}
		}

		// Normalize policy ranges
		expectedRanges := normalizeRanges(conditionValue)

		if forAllValues {
			// All context values must match at least one expected range
			if len(contextIPs) == 0 {
				continue // Vacuously true
			}

			for _, ctxIPStr := range contextIPs {
				ctxIP := net.ParseIP(ctxIPStr)
				if ctxIP == nil {
					return false
				}

				itemMatchedInRange := false
				for _, ipRange := range expectedRanges {
					if strings.Contains(ipRange, "/") {
						_, cidr, err := net.ParseCIDR(ipRange)
						if err == nil && cidr.Contains(ctxIP) {
							itemMatchedInRange = true
							break
						}
					} else if ctxIPStr == ipRange {
						itemMatchedInRange = true
						break
					}
				}

				// Apply operator (IPAddress vs NotIPAddress)
				satisfied := itemMatchedInRange
				if !shouldMatch {
					satisfied = !itemMatchedInRange
				}

				if !satisfied {
					return false
				}
			}
		} else {
			// ForAnyValue or standard: Any context value matches any expected range
			if len(contextIPs) == 0 {
				return false // AWS behavior for ForAnyValue with empty sets
			}

			anySatisfied := false
			for _, ctxIPStr := range contextIPs {
				ctxIP := net.ParseIP(ctxIPStr)
				if ctxIP == nil {
					continue
				}

				itemMatchedInRange := false
				for _, ipRange := range expectedRanges {
					if strings.Contains(ipRange, "/") {
						_, cidr, err := net.ParseCIDR(ipRange)
						if err == nil && cidr.Contains(ctxIP) {
							itemMatchedInRange = true
							break
						}
					} else if ctxIPStr == ipRange {
						itemMatchedInRange = true
						break
					}
				}

				// Apply operator (IPAddress vs NotIPAddress)
				satisfied := itemMatchedInRange
				if !shouldMatch {
					satisfied = !itemMatchedInRange
				}

				if satisfied {
					anySatisfied = true
					break
				}
			}

			if !anySatisfied {
				return false
			}
		}
	}
	return true
}

// normalizeRanges converts policy values into a []string
func normalizeRanges(value interface{}) []string {
	switch v := value.(type) {
	case string:
		return []string{v}
	case []string:
		return v
	case []interface{}:
		var ranges []string
		for _, item := range v {
			if s, ok := item.(string); ok {
				ranges = append(ranges, s)
			}
		}
		return ranges
	default:
		return nil
	}
}

// EvaluateStringCondition evaluates string-based conditions
func (e *PolicyEngine) EvaluateStringCondition(block map[string]interface{}, evalCtx *EvaluationContext, shouldMatch bool, useWildcard bool, forAllValues bool) bool {
	// Iterate through all condition keys in the block
	for conditionKey, conditionValue := range block {
		// Get the context values for this condition key
		contextValues, exists := evalCtx.contextValue(conditionKey)
		if !exists {
			// If the context key doesn't exist, condition fails for positive match
			if shouldMatch {
				return false
			}
			continue
		}

		// Convert context value to string slice
		var contextStrings []string
		switch v := contextValues.(type) {
		case string:
			contextStrings = []string{v}
		case []string:
			contextStrings = v
		case []interface{}:
			for _, item := range v {
				if str, ok := item.(string); ok {
					contextStrings = append(contextStrings, str)
				}
			}
		default:
			// Convert to string as fallback
			contextStrings = []string{fmt.Sprintf("%v", v)}
		}

		// Convert condition value to string slice
		var expectedStrings []string
		switch v := conditionValue.(type) {
		case string:
			expectedStrings = []string{v}
		case []string:
			expectedStrings = v
		case []interface{}:
			for _, item := range v {
				if str, ok := item.(string); ok {
					expectedStrings = append(expectedStrings, str)
				} else {
					expectedStrings = append(expectedStrings, fmt.Sprintf("%v", item))
				}
			}
		default:
			expectedStrings = []string{fmt.Sprintf("%v", v)}
		}

		// Evaluate the condition using AWS IAM-compliant matching
		if forAllValues {
			// ForAllValues: Every value in the request context must match at least one value in the condition policy
			// If context has no values, ForAllValues returns true (vacuously true)
			if len(contextStrings) == 0 {
				continue
			}

			// Iterate over each context value - it MUST satisfy the operator
			allSatisfied := true
			for _, contextValue := range contextStrings {
				contextValueMatchedSet := false
				for _, expected := range expectedStrings {
					if useWildcard {
						if awsIAMResourceMatch(expected, contextValue, evalCtx) {
							contextValueMatchedSet = true
							break
						}
					} else {
						if expandPolicyVariables(expected, evalCtx) == contextValue {
							contextValueMatchedSet = true
							break
						}
					}
				}

				// Apply operator (equals vs not-equals)
				satisfied := contextValueMatchedSet
				if !shouldMatch {
					satisfied = !contextValueMatchedSet
				}

				if !satisfied {
					allSatisfied = false
					break
				}
			}

			if !allSatisfied {
				return false
			}

		} else {
			// ForAnyValue (default): At least one value in the request context must match at least one value in the condition policy
			// AWS IAM treats empty request sets as "no match" for ForAnyValue
			if len(contextStrings) == 0 {
				return false
			}

			anySatisfied := false
			for _, contextValue := range contextStrings {
				contextValueMatchedSet := false
				for _, expected := range expectedStrings {
					if useWildcard {
						if awsIAMResourceMatch(expected, contextValue, evalCtx) {
							contextValueMatchedSet = true
							break
						}
					} else {
						if expandPolicyVariables(expected, evalCtx) == contextValue {
							contextValueMatchedSet = true
							break
						}
					}
				}

				// Apply operator (equals vs not-equals)
				satisfied := contextValueMatchedSet
				if !shouldMatch {
					satisfied = !contextValueMatchedSet
				}

				if satisfied {
					anySatisfied = true
					break
				}
			}

			if !anySatisfied {
				return false
			}
		}
	}

	return true
}

// ValidatePolicyDocument validates a policy document structure
func ValidatePolicyDocument(policy *PolicyDocument) error {
	return ValidatePolicyDocumentWithType(policy, "resource")
}

// ValidateTrustPolicyDocument validates a trust policy document structure
func ValidateTrustPolicyDocument(policy *PolicyDocument) error {
	return ValidatePolicyDocumentWithType(policy, "trust")
}

// ValidatePolicyDocumentWithType validates a policy document for specific type
func ValidatePolicyDocumentWithType(policy *PolicyDocument, policyType string) error {
	if policy == nil {
		return fmt.Errorf("policy document cannot be nil")
	}

	if policy.Version == "" {
		return fmt.Errorf("version is required")
	}

	if len(policy.Statement) == 0 {
		return fmt.Errorf("at least one statement is required")
	}

	for i, statement := range policy.Statement {
		if err := validateStatementWithType(&statement, policyType); err != nil {
			return fmt.Errorf("statement %d is invalid: %w", i, err)
		}
	}

	return nil
}

// validateStatementWithType validates a single statement based on policy type
func validateStatementWithType(statement *Statement, policyType string) error {
	if statement.Effect != "Allow" && statement.Effect != "Deny" {
		return fmt.Errorf("invalid effect: %s (must be Allow or Deny)", statement.Effect)
	}

	// A trust policy has to name the sts: actions that it is for.
	if len(statement.Action) == 0 && (len(statement.NotAction) == 0 || policyType == "trust") {
		return fmt.Errorf("at least one action is required")
	}

	// Trust policies don't require Resource field, but resource policies do
	if policyType == "resource" {
		if len(statement.Resource) == 0 && len(statement.NotResource) == 0 {
			return fmt.Errorf("at least one resource is required")
		}
	} else if policyType == "trust" {
		// Trust policies should have Principal field
		if !namesPrincipal(statement.Principal) {
			return fmt.Errorf("trust policy statement must have Principal field that names a principal")
		}

		for _, action := range statement.Action {
			switch strings.ToLower(action) {
			case "sts:assumerole", "sts:assumerolewithwebidentity", "sts:assumerolewithcredentials":
				continue
			case "sts:tagsession", "sts:setsourceidentity":
				// Trust policies for AWS allow them along with sts:AssumeRole, as those
				// for EKS and GitHub Actions do. A caller cannot give a session tags or
				// a source identity here, so there is nothing that a Deny would stop.
				if statement.Effect == "Allow" {
					continue
				}
			}
			return fmt.Errorf("invalid action for trust policy: %s", action)
		}
	}

	return nil
}

// namesPrincipal reports whether a Principal element is a name, or a map with a name or
// a list of names for each type. A list without a type matches nobody.
func namesPrincipal(principal interface{}) bool {
	principalMap, ok := principal.(map[string]interface{})
	if !ok {
		name, _ := principal.(string)
		return name != ""
	}
	for _, value := range principalMap {
		switch names := value.(type) {
		case string:
			if names == "" {
				return false
			}
		case []string:
			if len(names) == 0 || slices.Contains(names, "") {
				return false
			}
		case []interface{}:
			if len(names) == 0 || slices.ContainsFunc(names, func(item interface{}) bool {
				name, _ := item.(string)
				return name == ""
			}) {
				return false
			}
		default:
			return false
		}
	}
	return len(principalMap) > 0
}

// awsIAMMatch performs AWS IAM-compliant pattern matching with case-insensitivity and policy variable support
func awsIAMMatch(pattern, value string, evalCtx *EvaluationContext) bool {
	expand := func(v string) string { return expandPolicyVariables(v, evalCtx) }
	return wildcard.MatchesExpandedWildcard(pattern, policyVariablePattern, expand, value, true)
}

// awsIAMResourceMatch matches resource ARNs case-sensitively: object keys and
// identity names that differ only in case name different resources.
func awsIAMResourceMatch(pattern, value string, evalCtx *EvaluationContext) bool {
	expand := func(v string) string { return expandPolicyVariables(v, evalCtx) }
	return wildcard.MatchesExpandedWildcard(pattern, policyVariablePattern, expand, value, false)
}

// expandPolicyVariables substitutes AWS policy variables in the pattern
func expandPolicyVariables(pattern string, evalCtx *EvaluationContext) string {
	// Use pre-compiled regexp for efficient single-pass substitution
	result := policyVariablePattern.ReplaceAllStringFunc(pattern, func(match string) string {
		// Extract variable name from ${variable}
		variable := policy_engine.CanonicalConditionKey(match[2 : len(match)-1])
		if policy_engine.IsEscapedCharacter(variable) {
			return variable
		}

		// Only substitute if the variable is in the allowlist or is a dynamic
		// identity-claim variable (jwt:/saml:/oidc:)
		if evalCtx == nil || !isSafePolicyVariable(variable) {
			return match // Leave unrecognised variables as-is
		}

		// Get value from request context
		value, exists := evalCtx.RequestContext[variable]
		if !exists {
			return match // Variable not supplied: leave placeholder so statement won't match
		}

		if str, ok := stringifyClaimValue(value); ok {
			return str
		}

		// Value is a non-scalar (array/object) we can't meaningfully substitute
		return match
	})

	return result
}

// stringifyClaimValue converts a claim value to its string form for policy
// variable substitution. Returns (value, true) for scalar types that a JWT
// claim can produce after JSON decoding, and ("", false) for slices/maps/nil.
// JSON's generic decoder only produces float64 / json.Number for numbers, but
// RequestContext can also be populated from typed sources (e.g., custom
// providers or internal code), so all common integer widths — signed and
// unsigned — are handled explicitly.
func stringifyClaimValue(value interface{}) (string, bool) {
	switch v := value.(type) {
	case string:
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case float64:
		// JSON-decoded numbers are float64; render integers without a decimal point
		if v == float64(int64(v)) {
			return strconv.FormatInt(int64(v), 10), true
		}
		return strconv.FormatFloat(v, 'g', -1, 64), true
	case float32:
		return strconv.FormatFloat(float64(v), 'g', -1, 32), true
	case int:
		return strconv.FormatInt(int64(v), 10), true
	case int8:
		return strconv.FormatInt(int64(v), 10), true
	case int16:
		return strconv.FormatInt(int64(v), 10), true
	case int32:
		return strconv.FormatInt(int64(v), 10), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case uint:
		return strconv.FormatUint(uint64(v), 10), true
	case uint8:
		return strconv.FormatUint(uint64(v), 10), true
	case uint16:
		return strconv.FormatUint(uint64(v), 10), true
	case uint32:
		return strconv.FormatUint(uint64(v), 10), true
	case uint64:
		return strconv.FormatUint(v, 10), true
	case json.Number:
		return v.String(), true
	default:
		return "", false
	}
}

// evaluateStringConditionIgnoreCase evaluates string conditions with case insensitivity
func (e *PolicyEngine) evaluateStringConditionIgnoreCase(block map[string]interface{}, evalCtx *EvaluationContext, shouldMatch bool, useWildcard bool, forAllValues bool) bool {
	for key, expectedValues := range block {
		contextValue, exists := evalCtx.contextValue(key)
		if !exists {
			if !shouldMatch {
				continue // For NotEquals, missing key is OK
			}
			return false
		}

		// Convert context value to string slice
		var contextStrings []string
		switch v := contextValue.(type) {
		case string:
			contextStrings = []string{v}
		case []string:
			contextStrings = v
		case []interface{}:
			for _, item := range v {
				if str, ok := item.(string); ok {
					contextStrings = append(contextStrings, str)
				}
			}
		default:
			// Fallback for non-string types
			contextStrings = []string{fmt.Sprintf("%v", contextValue)}
		}

		if forAllValues {
			// ForAllValues: Every value in context must match at least one expected value
			if len(contextStrings) == 0 {
				continue
			}

			allSatisfied := true
			for _, ctxStr := range contextStrings {
				itemMatchedSet := false

				// Check against all expected values
				switch v := expectedValues.(type) {
				case string:
					if useWildcard {
						if awsIAMMatch(v, ctxStr, evalCtx) {
							itemMatchedSet = true
						}
					} else {
						if strings.EqualFold(expandPolicyVariables(v, evalCtx), ctxStr) {
							itemMatchedSet = true
						}
					}
				case []interface{}, []string:
					var slice []string
					if s, ok := v.([]string); ok {
						slice = s
					} else {
						for _, item := range v.([]interface{}) {
							if str, ok := item.(string); ok {
								slice = append(slice, str)
							}
						}
					}
					for _, valStr := range slice {
						if useWildcard {
							if awsIAMMatch(valStr, ctxStr, evalCtx) {
								itemMatchedSet = true
								break
							}
						} else {
							if strings.EqualFold(expandPolicyVariables(valStr, evalCtx), ctxStr) {
								itemMatchedSet = true
								break
							}
						}
					}
				}

				// Apply operator (equals vs not-equals)
				satisfied := itemMatchedSet
				if !shouldMatch {
					satisfied = !itemMatchedSet
				}

				if !satisfied {
					allSatisfied = false
					break
				}
			}

			if !allSatisfied {
				return false
			}

		} else {
			// ForAnyValue (default): Any value in context must match any expected value
			anySatisfied := false
			for _, ctxStr := range contextStrings {
				itemMatchedSet := false

				// Handle different value types
				switch v := expectedValues.(type) {
				case string:
					if useWildcard {
						if awsIAMMatch(v, ctxStr, evalCtx) {
							itemMatchedSet = true
						}
					} else {
						if strings.EqualFold(expandPolicyVariables(v, evalCtx), ctxStr) {
							itemMatchedSet = true
						}
					}
				case []interface{}, []string:
					var slice []string
					if s, ok := v.([]string); ok {
						slice = s
					} else {
						for _, item := range v.([]interface{}) {
							if str, ok := item.(string); ok {
								slice = append(slice, str)
							}
						}
					}
					for _, valStr := range slice {
						if useWildcard {
							if awsIAMMatch(valStr, ctxStr, evalCtx) {
								itemMatchedSet = true
								break
							}
						} else {
							if strings.EqualFold(expandPolicyVariables(valStr, evalCtx), ctxStr) {
								itemMatchedSet = true
								break
							}
						}
					}
				}

				// Apply operator (equals vs not-equals)
				satisfied := itemMatchedSet
				if !shouldMatch {
					satisfied = !itemMatchedSet
				}

				if satisfied {
					anySatisfied = true
					break
				}
			}

			if !anySatisfied {
				return false
			}
		}
	}
	return true
}

// evaluateNumericCondition evaluates numeric conditions
func (e *PolicyEngine) evaluateNumericCondition(block map[string]interface{}, evalCtx *EvaluationContext, operator string, forAllValues bool) bool {
	for key, expectedValues := range block {
		contextValue, exists := evalCtx.contextValue(key)
		if !exists {
			return false
		}

		// Parse context values (handle single or list)
		var contextNums []float64
		switch v := contextValue.(type) {
		case []interface{}:
			for _, item := range v {
				if num, err := parseNumeric(item); err == nil {
					contextNums = append(contextNums, num)
				}
			}
		case []string:
			for _, item := range v {
				if num, err := parseNumeric(item); err == nil {
					contextNums = append(contextNums, num)
				}
			}
		default:
			if num, err := parseNumeric(v); err == nil {
				contextNums = append(contextNums, num)
			}
		}

		if len(contextNums) == 0 {
			if forAllValues {
				continue
			}
			return false
		}

		if forAllValues {
			// ForAllValues: All context nums must match at least one expected value
			allMatch := true
			for _, contextNum := range contextNums {
				itemMatched := false
				switch v := expectedValues.(type) {
				case string:
					if expectedNum, err := parseNumeric(v); err == nil {
						itemMatched = compareNumbers(contextNum, expectedNum, operator)
					}
				case float64:
					itemMatched = compareNumbers(contextNum, v, operator)
				case int:
					itemMatched = compareNumbers(contextNum, float64(v), operator)
				case int64:
					itemMatched = compareNumbers(contextNum, float64(v), operator)
				case []interface{}, []string:
					// Convert to unified slice of interface{} if it's []string
					var slice []interface{}
					if s, ok := v.([]string); ok {
						slice = make([]interface{}, len(s))
						for i, item := range s {
							slice[i] = item
						}
					} else {
						slice = v.([]interface{})
					}

					if operator == "!=" {
						// For NotEquals, itemMatched means it matches NONE of the expected values
						anyMatch := false
						for _, val := range slice {
							if expectedNum, err := parseNumeric(val); err == nil {
								if compareNumbers(contextNum, expectedNum, "==") {
									anyMatch = true
									break
								}
							}
						}
						itemMatched = !anyMatch
					} else {
						for _, val := range slice {
							if expectedNum, err := parseNumeric(val); err == nil {
								if compareNumbers(contextNum, expectedNum, operator) {
									itemMatched = true
									break
								}
							}
						}
					}
				}
				if !itemMatched {
					allMatch = false
					break
				}
			}
			if !allMatch {
				return false
			}
		} else {
			// ForAnyValue: Any context num must match any expected value
			matched := false
			for _, contextNum := range contextNums {
				itemMatched := false
				switch v := expectedValues.(type) {
				case string:
					if expectedNum, err := parseNumeric(v); err == nil {
						itemMatched = compareNumbers(contextNum, expectedNum, operator)
					}
				case float64:
					itemMatched = compareNumbers(contextNum, v, operator)
				case int:
					itemMatched = compareNumbers(contextNum, float64(v), operator)
				case int64:
					itemMatched = compareNumbers(contextNum, float64(v), operator)
				case []interface{}, []string:
					// Convert to unified slice of interface{} if it's []string
					var slice []interface{}
					if s, ok := v.([]string); ok {
						slice = make([]interface{}, len(s))
						for i, item := range s {
							slice[i] = item
						}
					} else {
						slice = v.([]interface{})
					}

					if operator == "!=" {
						// For NotEquals, itemMatched means it matches NONE of the expected values
						anyMatch := false
						for _, val := range slice {
							if expectedNum, err := parseNumeric(val); err == nil {
								if compareNumbers(contextNum, expectedNum, "==") {
									anyMatch = true
									break
								}
							}
						}
						itemMatched = !anyMatch
					} else {
						for _, val := range slice {
							if expectedNum, err := parseNumeric(val); err == nil {
								if compareNumbers(contextNum, expectedNum, operator) {
									itemMatched = true
									break
								}
							}
						}
					}
				}
				if itemMatched {
					matched = true
					break
				}
			}

			if !matched {
				return false
			}
		}
	}
	return true
}

// evaluateDateCondition evaluates date conditions
func (e *PolicyEngine) evaluateDateCondition(block map[string]interface{}, evalCtx *EvaluationContext, operator string, forAllValues bool) bool {
	for key, expectedValues := range block {
		contextValue, exists := evalCtx.contextValue(key)
		if !exists {
			return false
		}

		// Parse context values (handle single or list)
		var contextTimes []time.Time
		switch v := contextValue.(type) {
		case []interface{}:
			for _, item := range v {
				if t, err := parseDateTime(item); err == nil {
					contextTimes = append(contextTimes, t)
				}
			}
		case []string:
			for _, item := range v {
				if t, err := parseDateTime(item); err == nil {
					contextTimes = append(contextTimes, t)
				}
			}
		default:
			if t, err := parseDateTime(v); err == nil {
				contextTimes = append(contextTimes, t)
			}
		}

		if len(contextTimes) == 0 {
			if forAllValues {
				continue
			}
			return false
		}

		if forAllValues {
			allMatch := true
			for _, contextTime := range contextTimes {
				itemMatched := false
				switch v := expectedValues.(type) {
				case string:
					if expectedTime, err := parseDateTime(v); err == nil {
						itemMatched = compareDates(contextTime, expectedTime, operator)
					}
				case []interface{}, []string:
					// Convert to unified slice of interface{} if it's []string
					var slice []interface{}
					if s, ok := v.([]string); ok {
						slice = make([]interface{}, len(s))
						for i, item := range s {
							slice[i] = item
						}
					} else {
						slice = v.([]interface{})
					}

					if operator == "!=" {
						// For NotEquals, itemMatched means it matches NONE of the expected values
						anyMatch := false
						for _, val := range slice {
							if expectedTime, err := parseDateTime(val); err == nil {
								if compareDates(contextTime, expectedTime, "==") {
									anyMatch = true
									break
								}
							}
						}
						itemMatched = !anyMatch
					} else {
						for _, val := range slice {
							if expectedTime, err := parseDateTime(val); err == nil {
								if compareDates(contextTime, expectedTime, operator) {
									itemMatched = true
									break
								}
							}
						}
					}
				}
				if !itemMatched {
					allMatch = false
					break
				}
			}
			if !allMatch {
				return false
			}
		} else {
			matched := false
			for _, contextTime := range contextTimes {
				itemMatched := false
				switch v := expectedValues.(type) {
				case string:
					if expectedTime, err := parseDateTime(v); err == nil {
						itemMatched = compareDates(contextTime, expectedTime, operator)
					}
				case []interface{}, []string:
					// Convert to unified slice of interface{} if it's []string
					var slice []interface{}
					if s, ok := v.([]string); ok {
						slice = make([]interface{}, len(s))
						for i, item := range s {
							slice[i] = item
						}
					} else {
						slice = v.([]interface{})
					}

					if operator == "!=" {
						// For NotEquals, itemMatched means it matches NONE of the expected values
						anyMatch := false
						for _, val := range slice {
							if expectedTime, err := parseDateTime(val); err == nil {
								if compareDates(contextTime, expectedTime, "==") {
									anyMatch = true
									break
								}
							}
						}
						itemMatched = !anyMatch
					} else {
						for _, val := range slice {
							if expectedTime, err := parseDateTime(val); err == nil {
								if compareDates(contextTime, expectedTime, operator) {
									itemMatched = true
									break
								}
							}
						}
					}
				}
				if itemMatched {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
		}
	}
	return true
}

// evaluateBoolCondition evaluates boolean conditions
func (e *PolicyEngine) evaluateBoolCondition(block map[string]interface{}, evalCtx *EvaluationContext, forAllValues bool) bool {
	for key, expectedValues := range block {
		contextValue, exists := evalCtx.contextValue(key)
		if !exists {
			return false
		}

		// Parse context values (handle single or list)
		var contextBools []bool
		switch v := contextValue.(type) {
		case []interface{}:
			for _, item := range v {
				if b, err := parseBool(item); err == nil {
					contextBools = append(contextBools, b)
				}
			}
		case []string:
			for _, item := range v {
				if b, err := parseBool(item); err == nil {
					contextBools = append(contextBools, b)
				}
			}
		default:
			if b, err := parseBool(v); err == nil {
				contextBools = append(contextBools, b)
			}
		}

		if len(contextBools) == 0 {
			if forAllValues {
				continue
			}
			return false
		}

		if forAllValues {
			allMatch := true
			for _, contextBool := range contextBools {
				itemMatched := false
				switch v := expectedValues.(type) {
				case string:
					if expectedBool, err := parseBool(v); err == nil {
						itemMatched = contextBool == expectedBool
					}
				case bool:
					itemMatched = contextBool == v
				case []interface{}, []string:
					var slice []interface{}
					if s, ok := v.([]string); ok {
						slice = make([]interface{}, len(s))
						for i, item := range s {
							slice[i] = item
						}
					} else {
						slice = v.([]interface{})
					}
					for _, val := range slice {
						expectedBool, err := parseBool(val)
						if err != nil {
							continue
						}
						if contextBool == expectedBool {
							itemMatched = true
							break
						}
					}
				}
				if !itemMatched {
					allMatch = false
					break
				}
			}
			if !allMatch {
				return false
			}
		} else {
			matched := false
			for _, contextBool := range contextBools {
				switch v := expectedValues.(type) {
				case string:
					if expectedBool, err := parseBool(v); err == nil {
						matched = contextBool == expectedBool
					}
				case bool:
					matched = contextBool == v
				case []interface{}, []string:
					var slice []interface{}
					if s, ok := v.([]string); ok {
						slice = make([]interface{}, len(s))
						for i, item := range s {
							slice[i] = item
						}
					} else {
						slice = v.([]interface{})
					}
					for _, val := range slice {
						expectedBool, err := parseBool(val)
						if err != nil {
							continue
						}
						if contextBool == expectedBool {
							matched = true
							break
						}
					}
				}
				if matched {
					break
				}
			}
			if !matched {
				return false
			}
		}
	}
	return true
}

// evaluateNullCondition evaluates null conditions
func (e *PolicyEngine) evaluateNullCondition(block map[string]interface{}, evalCtx *EvaluationContext) bool {
	for key, expectedValues := range block {
		value, _ := evalCtx.contextValue(key)
		exists := len(conditionStrings(value)) > 0

		// As for the other operators, one of the values has to match: "true" a missing
		// key, "false" one that the request has.
		if !slices.ContainsFunc(conditionStrings(expectedValues), func(expected string) bool {
			return strings.EqualFold(expected, "true") != exists
		}) {
			return false
		}
	}
	return true
}

// Helper functions for parsing and comparing values

// parseNumeric parses a value as a float64
func parseNumeric(value interface{}) (float64, error) {
	switch v := value.(type) {
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	case int:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case string:
		return strconv.ParseFloat(v, 64)
	default:
		return 0, fmt.Errorf("cannot parse %T as numeric", value)
	}
}

// compareNumbers compares two numbers using the given operator
func compareNumbers(a, b float64, operator string) bool {
	switch operator {
	case "==":
		return a == b
	case "!=":
		return a != b
	case "<":
		return a < b
	case "<=":
		return a <= b
	case ">":
		return a > b
	case ">=":
		return a >= b
	default:
		return false
	}
}

// parseDateTime parses a value as a time.Time
func parseDateTime(value interface{}) (time.Time, error) {
	switch v := value.(type) {
	case string:
		// Try common date formats
		formats := []string{
			time.RFC3339,
			"2006-01-02T15:04:05Z",
			"2006-01-02T15:04:05",
			"2006-01-02 15:04:05",
			"2006-01-02",
		}
		for _, format := range formats {
			if t, err := time.Parse(format, v); err == nil {
				return t, nil
			}
		}
		return time.Time{}, fmt.Errorf("cannot parse date: %s", v)
	case time.Time:
		return v, nil
	default:
		return time.Time{}, fmt.Errorf("cannot parse %T as date", value)
	}
}

// compareDates compares two dates using the given operator
func compareDates(a, b time.Time, operator string) bool {
	switch operator {
	case "==":
		return a.Equal(b)
	case "!=":
		return !a.Equal(b)
	case "<":
		return a.Before(b)
	case "<=":
		return a.Before(b) || a.Equal(b)
	case ">":
		return a.After(b)
	case ">=":
		return a.After(b) || a.Equal(b)
	default:
		return false
	}
}

// parseBool parses a value as a boolean
func parseBool(value interface{}) (bool, error) {
	switch v := value.(type) {
	case bool:
		return v, nil
	case string:
		return strconv.ParseBool(v)
	default:
		return false, fmt.Errorf("cannot parse %T as boolean", value)
	}
}
