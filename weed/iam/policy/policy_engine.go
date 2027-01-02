package policy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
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
		"ldap:username":            true,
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
	// unstorablePolicies are the documents of the config file, by name, that were logged because
	// the store will never take them
	unstorablePolicies sync.Map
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
			for key, values := range statement.Condition[operator] {
				if hasIncomparable(values) {
					return fmt.Errorf("statement %d: condition %s on %q: a value must be a string, a number or a boolean", i, operator, key)
				}
				for _, value := range conditionStrings(values) {
					if err := policy_engine.CheckConditionValue(operator, value); err != nil {
						return fmt.Errorf("statement %d: %w", i, err)
					}
				}
			}
		}
	}
	return nil
}

// CheckResources fails for a Resource that is no ARN. It is not for a trust policy, in which
// the Resource means nothing.
func (p *SubmittedPolicy) CheckResources() error {
	for i, statement := range p.Statement {
		for _, resource := range slices.Concat(statement.Resource, statement.NotResource) {
			if err := policy_engine.CheckResource(resource); err != nil {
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
	if len(c.OriginalGrants) == 0 {
		return c
	}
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
	if err := e.checkPolicy(name, policy); err != nil {
		return err
	}
	return e.store.StorePolicy(context.Background(), filerAddress, name, policy)
}

// checkPolicy refuses what cannot be stored.
func (e *PolicyEngine) checkPolicy(name string, policy *PolicyDocument) error {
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
	return nil
}

// UnusablePolicy is evaluated in the place of a policy that cannot be read or is not valid.
const UnusablePolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"*","Resource":"*"}]}`

// SetRuntimePolicies installs the policies this server holds itself. They go ahead of
// the store, which does not get them and whose cached policies are read again. A nil
// document grants nothing and keeps its name taken.
func (e *PolicyEngine) SetRuntimePolicies(policies map[string]*PolicyDocument) {
	e.runtimePolicies.Store(&policies)
	if cached, ok := e.store.(interface{ ExpireCache() }); ok {
		cached.ExpireCache()
	}
}

// SetFilerClient makes a filer policy store use the connections of this server, which
// move on to another filer when one is down.
func (e *PolicyEngine) SetFilerClient(client WithFilerClientFunc) {
	if filerStore := e.filerStore(); filerStore != nil {
		filerStore.filerClient = client
	}
}

// filerStore returns the store if it is a filer, cached or not.
func (e *PolicyEngine) filerStore() *FilerPolicyStore {
	store := e.store
	if cached, ok := store.(*GenericCachedPolicyStore); ok {
		store = cached.adapter.store
	}
	filerStore, _ := store.(*FilerPolicyStore)
	return filerStore
}

// StoreConfigPolicies puts the policies of an IAM config file into the store. A filer keeps
// them. It also has those of the files of other servers, which nobody can tell from what an
// earlier version of this file had put there: they stay, and are logged. An error means that it
// is of use to try again. Policies that cannot be stored are logged once instead.
func (e *PolicyEngine) StoreConfigPolicies(ctx context.Context, policies map[string]*PolicyDocument) error {
	filerStore := e.filerStore()
	var failed []error
	for name, document := range policies {
		err := e.checkPolicy(name, document)
		isUnstorable := err != nil
		if err == nil && filerStore != nil {
			err = filerStore.storeConfigPolicy(ctx, name, document)
			isUnstorable = isRefusedForGood(err)
		} else if err == nil {
			err = e.store.StorePolicy(ctx, "", name, document)
		}
		if err == nil {
			continue
		}
		if !isUnstorable {
			failed = append(failed, fmt.Errorf("store policy %s: %w", name, err))
		} else if logged, _ := e.unstorablePolicies.Swap(name, document); logged != document {
			glog.Warningf("policy %s of the config file is not stored: %v", name, err)
		}
	}
	if filerStore != nil {
		others, err := filerStore.otherConfigPolicies(ctx, policies)
		if err != nil {
			failed = append(failed, err)
		} else if len(others) > 0 && len(failed) == 0 {
			glog.Warningf("%s on the filer has policies of a config file that are not in the one of this server, and they are in effect: %q. If no server has them in its file any more, delete them with the IAM API, or the .json file of a name that it does not take.", filerStore.basePath, others)
		}
		if cached, ok := e.store.(interface{ ExpireCache() }); ok {
			cached.ExpireCache()
		}
	}
	return errors.Join(failed...)
}

func (e *PolicyEngine) lookupPolicy(ctx context.Context, runtime *map[string]*PolicyDocument, filerAddress string, name string) (*PolicyDocument, error) {
	if runtime != nil {
		if document, found := (*runtime)[name]; found {
			if document == nil {
				return nil, fmt.Errorf("%w: %s is not in the config file any more, or cannot be used", errPolicyNotFound, name)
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
		if policyName == "" || errors.Is(err, errPolicyNotFound) {
			glog.V(3).Infof("skipping policy %q: it does not exist", policyName)
			continue
		}
		if err != nil {
			// It can be the one that denies.
			return nil, fmt.Errorf("%w: %s: %w", ErrPolicyNotLoaded, policyName, err)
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
	if statement.Effect == "Deny" {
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

	// A trust policy statement names principals, not resources. A Deny of
	// assuming roles is for every role, whatever its Resource.
	stsAction := strings.HasPrefix(evalCtx.Action, "sts:")
	trustStatement := stsAction && statement.Principal != nil
	deniesRoles := stsAction && statement.Effect == "Deny" && !strings.EqualFold(evalCtx.Action, "sts:GetFederationToken")
	if !trustStatement && !deniesRoles && len(statement.Resource) > 0 && !e.matchesResources(statement.Resource, evalCtx.Resource, evalCtx) &&
		!(statement.Effect == "Deny" && namesResource(statement.Resource, evalCtx)) {
		return false
	}
	return trustStatement || len(statement.NotResource) == 0 || !e.excludedByNotResource(statement, evalCtx)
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
		if contextKey == FederatedProviderKey {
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
// not supply grants nothing, and neither does one with a NotResource that is no ARN.
func (e *PolicyEngine) excludedByNotResource(statement *Statement, evalCtx *EvaluationContext) bool {
	if statement.Effect == "Allow" && (hasUnresolvedVariable(statement.NotResource, evalCtx) ||
		slices.ContainsFunc(statement.NotResource, func(resource string) bool { return policy_engine.CheckResource(resource) != nil })) {
		return true
	}
	return e.matchesResources(statement.NotResource, evalCtx.Resource, evalCtx)
}

// namesResource reports whether a Deny names the resource without the ARN of it.
func namesResource(resources []string, evalCtx *EvaluationContext) bool {
	return slices.ContainsFunc(resources, func(resource string) bool {
		return policy_engine.NamesResource(resource, evalCtx.Resource, func(pattern, name string) bool {
			return awsIAMResourceMatch(pattern, name, evalCtx)
		})
	})
}

// hasUnresolvedVariable reports whether a pattern names a variable the request
// does not supply.
func hasUnresolvedVariable(patterns []string, evalCtx *EvaluationContext) bool {
	expand := policyVariableLookup(evalCtx)
	return slices.ContainsFunc(patterns, func(pattern string) bool { return policy_engine.HasMissingVariable(pattern, expand) })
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
	return policy_engine.MatchesResourceARN(requestedResource, func(requested string) bool {
		return slices.ContainsFunc(resources, func(resource string) bool {
			return awsIAMResourceMatch(policy_engine.CanonicalIAMResource(resource), requested, evalCtx)
		})
	})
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
		// the callers of its own type, unless every type matches. A Deny takes the "*" of
		// AWS as AWS does, for everybody.
		matchesAll := len(principalMap) > 0
		for principalType, principalValue := range principalMap {
			// Get the context key for this principal type
			contextKey := getPrincipalContextKey(principalType)

			matches := e.evaluatePrincipalValue(principalValue, evalCtx, contextKey) ||
				principalType == "AWS" && evalCtx.namedBeside(effect, func(name string) bool { return principalHasName(principalValue, name) })
			if _, ofType := evalCtx.RequestContext[contextKey]; matches && ofType {
				return true
			}
			if effect == "Deny" && principalType == "AWS" && principalHasName(principalValue, "*") {
				return true
			}
			matchesAll = matchesAll && matches
		}
		return matchesAll
	}

	// A list without a type is refused by now. One that is stored denies those it names.
	if principals, ok := principal.([]interface{}); ok && effect == "Deny" {
		return slices.ContainsFunc(principals, func(principal interface{}) bool {
			return e.matchesPrincipal(principal, effect, evalCtx) ||
				e.matchesPrincipal(map[string]interface{}{"Federated": principal}, effect, evalCtx)
		})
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
	if contextKey == FederatedProviderKey {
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

// FederatedProviderKey is the condition key with the identity provider of a
// federated principal.
const FederatedProviderKey = "aws:FederatedProvider"

// getPrincipalContextKey returns the context key for a given principal type
// Uses AWS-compatible context keys for maximum compatibility
func getPrincipalContextKey(principalType string) string {
	switch principalType {
	case "Federated":
		// For federated identity (OIDC/SAML), use the standard AWS context key
		// This is typically populated with the identity provider ARN or URL
		return FederatedProviderKey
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
		readable := withReadableValues(conditionBlock, evalCtx)
		if len(readable) != len(conditionBlock) && effect != "Deny" {
			return false
		}
		conditionBlock = readable

		if err := policy_engine.CheckOperator(conditionType); err != nil {
			glog.Warningf("%s statement: %v", effect, err)
			if effect == "Deny" {
				continue // the other conditions decide
			}
			return false
		}
		for key, value := range conditionBlock {
			values := conditionStrings(value)
			supplied, usable := policy_engine.SuppliedValues(conditionType, values, policyVariableLookup(evalCtx), effect == "Deny")
			if !usable {
				return false
			}
			if len(supplied) != len(values) {
				conditionBlock = maps.Clone(conditionBlock)
				conditionBlock[key] = supplied
			}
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

// withReadableValues leaves out the keys whose values have variables that stand for too much text.
func withReadableValues(block map[string]interface{}, evalCtx *EvaluationContext) map[string]interface{} {
	for key, value := range block {
		if policy_engine.VariablesTooLong(conditionStrings(value), policyVariableLookup(evalCtx)) {
			block = maps.Clone(block)
			delete(block, key)
		}
	}
	return block
}

// matchesCopySource checks a condition on the object that a request copies.
func (e *PolicyEngine) matchesCopySource(conditionType string, value interface{}, evalCtx *EvaluationContext, effect string) bool {
	if hasIncomparable(value) && policy_engine.UnusableValueDecides(conditionType, effect == "Deny") {
		return e.evaluateConditionBlock(conditionType, map[string]interface{}{policy_engine.CopySourceKey: value}, evalCtx)
	}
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
		if !hasIncomparable(value) || !policy_engine.UnusableValueDecides(conditionType, evalCtx.denies) {
			continue
		}
		if contextValue, _ := evalCtx.contextValue(key); conditionType == "Null" || len(conditionStrings(contextValue)) > 0 {
			if !evalCtx.denies {
				return false
			}
			block = maps.Clone(block)
			delete(block, key)
		}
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

	base, ifExists := policy_engine.CutIfExists(conditionType)
	if ifExists {
		if _, err := policy_engine.GetConditionEvaluator(base); err != nil {
			return false
		}
		conditionType = base
	}

	// A key that is missing, or has an empty list such as that of the groups of a
	// user who is in none, matches IfExists and ForAllValues, never ForAnyValue,
	// and without any of them only a negated operator.
	if conditionType != "Null" {
		_, tagsRead := evalCtx.contextValue(policy_engine.ExistingObjectTagPrefix)
		present := make(map[string]interface{}, len(block))
		for key, value := range block {
			if contextValue, _ := evalCtx.contextValue(key); len(conditionStrings(contextValue)) > 0 {
				present[key] = value
				continue
			}
			// The tags of an object are not missing before they are read.
			if ifExists && (tagsRead || !strings.HasPrefix(policy_engine.CanonicalConditionKey(key), policy_engine.ExistingObjectTagPrefix)) {
				continue
			}
			if forAnyValue || !forAllValues && !strings.Contains(conditionType, "Not") {
				return false
			}
		}
		block = present
	}

	// Without a qualifier, a negated operator needs every value to differ: one
	// that is equal is what the policy excludes.
	forAllValues = forAllValues || !forAnyValue && strings.Contains(conditionType, "Not")
	switch conditionType {
	case "StringEquals", "StringLike", "StringEqualsIgnoreCase", "StringLikeIgnoreCase", "ArnEquals", "ArnLike":
		if evalCtx.denies && !forAllValues {
			evalCtx = evalCtx.withOriginalGrants()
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

// conditionItems returns the values that a value of the policy or of the request
// holds, and none for a missing, null or empty one.
func conditionItems(value interface{}) []interface{} {
	var items []interface{}
	switch v := value.(type) {
	case nil:
	case []string:
		for _, item := range v {
			items = append(items, item)
		}
	case []interface{}:
		for _, item := range v {
			switch item.(type) {
			case nil, map[string]interface{}, []interface{}: // nothing to compare
			default:
				items = append(items, item)
			}
		}
	default:
		items = append(items, v)
	}
	return items
}

// hasIncomparable reports whether a value of a policy is, or has in its list, a null, an object
// or another list, which no value of a request can be compared with.
func hasIncomparable(value interface{}) bool {
	items, isList := value.([]interface{})
	if !isList {
		items = []interface{}{value}
	}
	return slices.ContainsFunc(items, func(item interface{}) bool {
		switch item.(type) {
		case nil, map[string]interface{}, []interface{}:
			return true
		}
		return false
	})
}

// conditionStrings returns the values of conditionItems as strings.
func conditionStrings(value interface{}) []string {
	var values []string
	for _, item := range conditionItems(value) {
		str, ok := stringifyClaimValue(item)
		if !ok {
			str = fmt.Sprintf("%v", item)
		}
		values = append(values, str)
	}
	return values
}

// valuesSatisfy checks that all values of the request satisfy an operator with
// ForAllValues, and that any of them does without.
func valuesSatisfy[T any](values []T, forAllValues bool, satisfies func(T) bool) bool {
	if forAllValues {
		return !slices.ContainsFunc(values, func(value T) bool { return !satisfies(value) })
	}
	return slices.ContainsFunc(values, satisfies)
}

// evaluateIPCondition evaluates IP address conditions
func (e *PolicyEngine) evaluateIPCondition(block map[string]interface{}, evalCtx *EvaluationContext, shouldMatch bool, forAllValues bool) bool {
	for conditionKey, conditionValue := range block {
		contextValue, _ := evalCtx.contextValue(conditionKey)
		ranges, unreadable := parseExpected(conditionValue, evalCtx, parseIPRange)
		if unreadable && shouldMatch == evalCtx.denies {
			if evalCtx.denies {
				continue
			}
			return false
		}
		if !valuesSatisfy(conditionStrings(contextValue), forAllValues, func(value string) bool {
			ip := net.ParseIP(value)
			return shouldMatch == (ip != nil && slices.ContainsFunc(ranges, func(ipRange *net.IPNet) bool { return ipRange.Contains(ip) }))
		}) {
			return false
		}
	}
	return true
}

func parseIPRange(value interface{}) (*net.IPNet, error) {
	str, _ := value.(string)
	return policy_engine.ParseIPRange(str)
}

// EvaluateStringCondition evaluates string-based conditions
func (e *PolicyEngine) EvaluateStringCondition(block map[string]interface{}, evalCtx *EvaluationContext, shouldMatch bool, useWildcard bool, forAllValues bool) bool {
	return evaluateStrings(block, evalCtx, shouldMatch, useWildcard, forAllValues, func(expected, value string) bool {
		if useWildcard {
			return awsIAMResourceMatch(expected, value, evalCtx)
		}
		return expected == value
	})
}

// serviceKeyPrefixes have the keys with what a request says of itself. The others are for claims:
// jwt:, oidc:, saml: and the name of a provider.
var serviceKeyPrefixes = []string{"aws", "s3", "s3tables", "s3vectors", "sts", "iam", "kms"}

// isSubjectKey reports whether a key has the subject of a token: sub, jwt:sub, oidc:sub or that of
// a provider, whose name can have a port. Another claim can end in :sub too, such as oidc:custom:sub.
func isSubjectKey(key string) bool {
	name, found := strings.CutSuffix(key, ":sub")
	if !found {
		return key == "sub"
	}
	_, port, found := strings.Cut(name, ":")
	return !found || port != "" && port[0] >= '0' && port[0] <= '9' && !strings.Contains(port, ":")
}

// isRoundedIn reports whether a policy has the value of a claim as a number that lost digits: one
// without quotes is a float64, and is stored as one. Other values, and the subject of a token, are text and not numbers.
func isRoundedIn(key, value string, expectedValues interface{}) bool {
	const exactBelow = 1 << 53
	key = strings.ToLower(key)
	service, _, _ := strings.Cut(key, ":")
	if slices.Contains(serviceKeyPrefixes, service) && !strings.HasPrefix(key, "aws:principaltag/") ||
		isSubjectKey(key) || strings.Trim(value, "0123456789+-.eE") != "" {
		return false
	}
	return slices.ContainsFunc(conditionItems(expectedValues), func(expected interface{}) bool {
		number, ok := expected.(float64)
		if !ok || math.Abs(number) < exactBelow {
			return false
		}
		parsed, err := strconv.ParseFloat(value, 64)
		return err == nil && parsed == number
	})
}

func evaluateStrings(block map[string]interface{}, evalCtx *EvaluationContext, shouldMatch, useWildcard, forAllValues bool, matches func(expected, value string) bool) bool {
	for key, expectedValues := range block {
		contextValue, _ := evalCtx.contextValue(key)
		expected := conditionStrings(expectedValues)
		if !useWildcard {
			// once, not for each value of the request
			for i, pattern := range expected {
				expected[i] = expandPolicyVariables(pattern, evalCtx)
			}
		}
		if !valuesSatisfy(conditionStrings(contextValue), forAllValues, func(value string) bool {
			return shouldMatch == (slices.ContainsFunc(expected, func(pattern string) bool { return matches(pattern, value) }) ||
				isRoundedIn(key, value, expectedValues))
		}) {
			return false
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
	return wildcard.MatchesExpandedWildcard(pattern, policyVariablePattern, policyVariableLookup(evalCtx), value, true)
}

// awsIAMResourceMatch matches resource ARNs case-sensitively: object keys and
// identity names that differ only in case name different resources.
func awsIAMResourceMatch(pattern, value string, evalCtx *EvaluationContext) bool {
	return wildcard.MatchesExpandedWildcard(pattern, policyVariablePattern, policyVariableLookup(evalCtx), value, false)
}

// expandPolicyVariables substitutes AWS policy variables in the pattern
func expandPolicyVariables(pattern string, evalCtx *EvaluationContext) string {
	// Use pre-compiled regexp for efficient single-pass substitution
	return policyVariablePattern.ReplaceAllStringFunc(pattern, policyVariableLookup(evalCtx))
}

// policyVariableLookup returns the function that gives the value of one ${variable}.
func policyVariableLookup(evalCtx *EvaluationContext) func(string) string {
	return func(match string) string {
		// Extract variable name from ${variable}
		variable, fallback := policy_engine.CutVariableDefault(match)
		variable = policy_engine.CanonicalConditionKey(variable)
		if policy_engine.IsEscapedCharacter(variable) {
			return variable
		}

		// Only substitute if the variable is in the allowlist or is a dynamic
		// identity-claim variable (jwt:/saml:/oidc:)
		if evalCtx == nil || !isSafePolicyVariable(variable) {
			return fallback // Leave unrecognised variables as-is
		}

		// Get value from request context
		value, exists := evalCtx.RequestContext[variable]
		if !exists {
			return fallback // Variable not supplied: leave placeholder so statement won't match
		}

		if str, ok := stringifyClaimValue(value); ok {
			return str
		}
		// Of a tag with several values it is the first, as in bucket policies.
		if values := conditionStrings(value); len(values) > 0 && strings.HasPrefix(variable, "aws:PrincipalTag/") {
			return values[0]
		}

		// Value is a non-scalar (array/object) we can't meaningfully substitute
		return match
	}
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
	return evaluateStrings(block, evalCtx, shouldMatch, useWildcard, forAllValues, func(expected, value string) bool {
		if useWildcard {
			return awsIAMMatch(expected, value, evalCtx)
		}
		return strings.EqualFold(expected, value)
	})
}

// evaluateNumericCondition evaluates numeric conditions
func (e *PolicyEngine) evaluateNumericCondition(block map[string]interface{}, evalCtx *EvaluationContext, operator string, forAllValues bool) bool {
	return evaluateParsed(block, evalCtx, operator, forAllValues, parseNumeric, compareNumbers)
}

// evaluateDateCondition evaluates date conditions
func (e *PolicyEngine) evaluateDateCondition(block map[string]interface{}, evalCtx *EvaluationContext, operator string, forAllValues bool) bool {
	return evaluateParsed(block, evalCtx, operator, forAllValues, parseDateTime, compareDates)
}

// evaluateBoolCondition evaluates boolean conditions
func (e *PolicyEngine) evaluateBoolCondition(block map[string]interface{}, evalCtx *EvaluationContext, forAllValues bool) bool {
	return evaluateParsed(block, evalCtx, "==", forAllValues, parseBool, func(a, b bool, _ string) bool { return a == b })
}

// evaluateParsed evaluates conditions that compare more than text. A value that
// does not parse is in no relation to another one, so only "!=" holds for it.
func evaluateParsed[T any](block map[string]interface{}, evalCtx *EvaluationContext, operator string, forAllValues bool, parse func(interface{}) (T, error), compare func(a, b T, operator string) bool) bool {
	negated := operator == "!="
	if negated {
		operator = "=="
	}
	for key, expectedValues := range block {
		contextValue, _ := evalCtx.contextValue(key)
		expected, unreadable := parseExpected(expectedValues, evalCtx, parse)
		if unreadable && negated != evalCtx.denies {
			if evalCtx.denies {
				continue
			}
			return false
		}
		if !valuesSatisfy(conditionItems(contextValue), forAllValues, func(item interface{}) bool {
			value, err := parse(item)
			return negated != (err == nil && slices.ContainsFunc(expected, func(expectedValue T) bool {
				return compare(value, expectedValue, operator)
			}))
		}) {
			return false
		}
	}
	return true
}

// parseExpected parses the values of a policy, and reports whether one does not parse. Left
// out, that one would make a Deny apply to less, and an Allow with a negated operator to more.
func parseExpected[T any](expectedValues interface{}, evalCtx *EvaluationContext, parse func(interface{}) (T, error)) (parsed []T, unreadable bool) {
	for _, text := range conditionStrings(expectedValues) {
		value, err := parse(expandPolicyVariables(text, evalCtx))
		if err != nil {
			unreadable = true
			continue
		}
		parsed = append(parsed, value)
	}
	return parsed, unreadable
}

// evaluateNullCondition evaluates null conditions
func (e *PolicyEngine) evaluateNullCondition(block map[string]interface{}, evalCtx *EvaluationContext) bool {
	for key, expectedValues := range block {
		value, _ := evalCtx.contextValue(key)
		exists := len(conditionStrings(value)) > 0

		// As for the other operators, one of the values has to match: "true" a missing
		// key, "false" one that the request has.
		expected, unreadable := parseExpected(expectedValues, evalCtx, parseBool)
		if unreadable && evalCtx.denies {
			continue
		}
		if !slices.Contains(expected, !exists) {
			return false
		}
	}
	return true
}

// Helper functions for parsing and comparing values

// parseNumeric parses a value as a float64
func parseNumeric(value interface{}) (float64, error) {
	str, ok := stringifyClaimValue(value)
	if !ok {
		return 0, fmt.Errorf("cannot parse %T as numeric", value)
	}
	return policy_engine.ParseNumber(str)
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
	if t, ok := value.(time.Time); ok {
		return t, nil
	}
	str, ok := stringifyClaimValue(value)
	if !ok {
		return time.Time{}, fmt.Errorf("cannot parse %T as date", value)
	}
	return policy_engine.ParseDate(str)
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
		return policy_engine.ParseBool(v)
	default:
		return false, fmt.Errorf("cannot parse %T as boolean", value)
	}
}
