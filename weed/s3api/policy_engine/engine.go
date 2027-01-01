package policy_engine

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
)

// PolicyEvaluationResult represents the result of policy evaluation
type PolicyEvaluationResult int

const (
	PolicyResultDeny PolicyEvaluationResult = iota
	PolicyResultAllow
	PolicyResultIndeterminate
)

// PolicyEvaluationContext manages policy evaluation for a bucket
type PolicyEvaluationContext struct {
	bucketName string
	policy     *CompiledPolicy
	cache      *PolicyCache
}

// PolicyEngine is the main policy evaluation engine
type PolicyEngine struct {
	contexts       map[string]*PolicyEvaluationContext
	mutex          sync.RWMutex
	trustedProxies atomic.Pointer[TrustedProxies]
}

// NewPolicyEngine creates a new policy evaluation engine
func NewPolicyEngine() *PolicyEngine {
	return &PolicyEngine{
		contexts: make(map[string]*PolicyEvaluationContext),
	}
}

// SetTrustedProxies configures the allowlist used to decide whether
// forwarded headers are honored when extracting aws:SourceIp.
func (engine *PolicyEngine) SetTrustedProxies(tp *TrustedProxies) {
	engine.trustedProxies.Store(tp)
}

// SetBucketPolicy sets the policy for a bucket
func (engine *PolicyEngine) SetBucketPolicy(bucketName string, policyJSON string) error {
	policy, err := ParsePolicy(policyJSON)
	if err != nil {
		return fmt.Errorf("invalid policy: %w", err)
	}

	compiled, err := CompilePolicy(policy)
	if err != nil {
		return fmt.Errorf("failed to compile policy: %w", err)
	}

	engine.mutex.Lock()
	defer engine.mutex.Unlock()

	context := &PolicyEvaluationContext{
		bucketName: bucketName,
		policy:     compiled,
		cache:      NewPolicyCache(),
	}

	engine.contexts[bucketName] = context
	glog.V(4).Infof("SetBucketPolicy: Successfully cached policy for bucket=%s, statements=%d", bucketName, len(compiled.Statements))
	return nil
}

// GetBucketPolicy gets the policy for a bucket
func (engine *PolicyEngine) GetBucketPolicy(bucketName string) (*PolicyDocument, error) {
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()

	context, exists := engine.contexts[bucketName]
	if !exists {
		return nil, fmt.Errorf("no policy found for bucket %s", bucketName)
	}

	return context.policy.Document, nil
}

// DeleteBucketPolicy deletes the policy for a bucket
func (engine *PolicyEngine) DeleteBucketPolicy(bucketName string) error {
	engine.mutex.Lock()
	defer engine.mutex.Unlock()

	delete(engine.contexts, bucketName)
	glog.V(2).Infof("Deleted bucket policy for %s", bucketName)
	return nil
}

// HasPolicyForBucket checks if a bucket has a policy configured
func (engine *PolicyEngine) HasPolicyForBucket(bucketName string) bool {
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()
	_, exists := engine.contexts[bucketName]
	return exists
}

// HasExistingObjectTagCondition reports whether the bucket policy has a
// statement of this effect conditioned on s3:ExistingObjectTag/<key>.
func (engine *PolicyEngine) HasExistingObjectTagCondition(bucketName string, effect PolicyEffect) bool {
	engine.mutex.RLock()
	context, exists := engine.contexts[bucketName]
	engine.mutex.RUnlock()
	if !exists {
		return false
	}
	for _, stmt := range context.policy.Statements {
		if stmt.Statement.Effect == effect && HasExistingObjectTagKey(stmt.Statement.Condition) {
			return true
		}
	}
	return false
}

// IsExistingObjectTagAction reports whether an Allow can grant this S3 action
// by a condition on s3:ExistingObjectTag.
func IsExistingObjectTagAction(action string) bool {
	return existingObjectTagActions[action]
}

// HasExistingObjectTagKey reports whether conditions name s3:ExistingObjectTag/<key>.
func HasExistingObjectTagKey[V any](conditions map[string]map[string]V) bool {
	for _, conditionMap := range conditions {
		for key := range conditionMap {
			if strings.HasPrefix(CanonicalConditionKey(key), ExistingObjectTagPrefix) {
				return true
			}
		}
	}
	return false
}

// EvaluatePolicy evaluates a policy for the given arguments
func (engine *PolicyEngine) EvaluatePolicy(bucketName string, args *PolicyEvaluationArgs) PolicyEvaluationResult {
	engine.mutex.RLock()
	context, exists := engine.contexts[bucketName]
	engine.mutex.RUnlock()

	if !exists {
		glog.V(4).Infof("EvaluatePolicy: No policy found for bucket=%s (PolicyResultIndeterminate)", bucketName)
		return PolicyResultIndeterminate
	}

	glog.V(4).Infof("EvaluatePolicy: Found policy for bucket=%s, evaluating with action=%s resource=%s principal=%s",
		bucketName, args.Action, args.Resource, args.Principal)
	return engine.evaluateCompiledPolicy(context.policy, args)
}

// evaluateCompiledPolicy evaluates a compiled policy
func (engine *PolicyEngine) evaluateCompiledPolicy(policy *CompiledPolicy, args *PolicyEvaluationArgs) PolicyEvaluationResult {
	// AWS Policy evaluation logic:
	// 1. Check for explicit Deny - if found, return Deny
	// 2. Check for explicit Allow - if found, return Allow
	// 3. If no matching statements, return Indeterminate (fall through to IAM)

	hasExplicitAllow := false

	for _, stmt := range policy.Statements {
		if engine.evaluateStatement(stmt, args) {
			if stmt.Statement.Effect == PolicyEffectDeny {
				return PolicyResultDeny // Explicit deny trumps everything
			}
			if stmt.Statement.Effect == PolicyEffectAllow {
				hasExplicitAllow = true
			}
		}
	}

	if hasExplicitAllow {
		return PolicyResultAllow
	}

	// No matching statements - return Indeterminate to fall through to IAM
	// This allows IAM policies to grant access even when bucket policy doesn't mention the action
	return PolicyResultIndeterminate
}

// matchesDynamicPatterns checks if a value matches any of the dynamic patterns after variable substitution
func (engine *PolicyEngine) matchesDynamicPatterns(patterns []string, value string, args *PolicyEvaluationArgs) bool {
	expand := policyVariableLookup(args.Conditions, args.Claims)
	for _, pattern := range patterns {
		if wildcard.MatchesExpandedWildcard(pattern, PolicyVariableRegex, expand, value, false) {
			return true
		}
	}
	return false
}

// matchesAction reports whether a statement names an action, in whatever case.
func (engine *PolicyEngine) matchesAction(stmt *CompiledStatement, action string, args *PolicyEvaluationArgs) bool {
	if engine.matchesPatterns(stmt.ActionMatchers, strings.ToLower(action)) {
		return true
	}
	expand := policyVariableLookup(args.Conditions, args.Claims)
	return slices.ContainsFunc(stmt.DynamicActionPatterns, func(pattern string) bool {
		return wildcard.MatchesExpandedWildcard(pattern, PolicyVariableRegex, expand, action, true)
	})
}

// hasUnresolvedVariable reports whether a pattern names a variable the request
// does not supply.
func hasUnresolvedVariable(patterns []string, args *PolicyEvaluationArgs) bool {
	expand := policyVariableLookup(args.Conditions, args.Claims)
	return slices.ContainsFunc(patterns, func(pattern string) bool { return HasMissingVariable(pattern, expand) })
}

// evaluateStatement evaluates a single policy statement
func (engine *PolicyEngine) evaluateStatement(stmt *CompiledStatement, args *PolicyEvaluationArgs) bool {
	// Check if action matches
	matchedAction := engine.matchesAction(stmt, args.Action, args)
	// Multipart upload actions (CreateMultipartUpload, UploadPart, CompleteMultipartUpload, etc.)
	// are implicitly allowed by s3:PutObject, since multipart upload is an implementation
	// detail of putting objects. Check if this is a multipart action and the statement
	// grants s3:PutObject.
	if !matchedAction && multipartActionSet[args.Action] {
		matchedAction = engine.matchesAction(stmt, "s3:PutObject", args)
	}
	if !matchedAction {
		return false
	}

	// Check if resource matches
	hasResource := len(stmt.ResourceMatchers) > 0 || len(stmt.DynamicResourcePatterns) > 0
	hasNotResource := len(stmt.NotResourceMatchers) > 0 || len(stmt.DynamicNotResourcePatterns) > 0
	if hasResource {
		matchedResource := MatchesResourceARN(args.Resource, func(resource string) bool {
			return engine.matchesPatterns(stmt.ResourceMatchers, resource) ||
				engine.matchesDynamicPatterns(stmt.DynamicResourcePatterns, resource, args)
		})
		if !matchedResource && stmt.Statement.Effect == PolicyEffectDeny {
			matchedResource = slices.ContainsFunc(stmt.MisspeltResources, func(misspelt string) bool {
				return NamesResource(misspelt, args.Resource, func(pattern, name string) bool {
					return engine.matchesDynamicPatterns([]string{pattern}, name, args)
				})
			})
		}
		if !matchedResource {
			return false
		}
	}

	if hasNotResource {
		matchedNotResource := MatchesResourceARN(args.Resource, func(resource string) bool {
			return engine.matchesPatterns(stmt.NotResourceMatchers, resource) ||
				engine.matchesDynamicPatterns(stmt.DynamicNotResourcePatterns, resource, args)
		})
		if !matchedNotResource && stmt.Statement.Effect == PolicyEffectAllow {
			matchedNotResource = stmt.MisspeltNotResource || hasUnresolvedVariable(stmt.DynamicNotResourcePatterns, args)
		}

		if matchedNotResource {
			return false
		}
	}

	// Check if the statement is for the principal
	if len(stmt.PrincipalMatchers) > 0 || len(stmt.DynamicPrincipalPatterns) > 0 {
		matches := func(principal string) bool {
			return engine.matchesPatterns(stmt.PrincipalMatchers, principal) ||
				engine.matchesDynamicPatterns(stmt.DynamicPrincipalPatterns, principal, args)
		}
		if !args.namedIn(stmt.Statement.Effect, matches) {
			return false
		}
	} else if stmt.Statement.Principal != nil && stmt.Statement.Effect == PolicyEffectAllow {
		return false // stored with an empty Principal, which names nobody
	}

	// Check NotPrincipal (statement applies to everyone EXCEPT these principals).
	// As in AWS, it has to name the session: the role of it alone does not except it.
	if len(stmt.NotPrincipalMatchers) > 0 || len(stmt.DynamicNotPrincipalPatterns) > 0 {
		matches := func(principal string) bool {
			return engine.matchesPatterns(stmt.NotPrincipalMatchers, principal) ||
				engine.matchesDynamicPatterns(stmt.DynamicNotPrincipalPatterns, principal, args)
		}
		if args.exceptedIn(stmt.Statement.Effect, matches) ||
			stmt.Statement.Effect == PolicyEffectAllow && hasUnresolvedVariable(stmt.DynamicNotPrincipalPatterns, args) {
			return false
		}
	}

	if args.ObjectUnread && stmt.Statement.Effect == PolicyEffectAllow && HasExistingObjectTagKey(stmt.Statement.Condition) {
		return false
	}

	// Check conditions
	if len(stmt.Statement.Condition) > 0 {
		if args.ObjectTagUse != nil && HasExistingObjectTagKey(stmt.Statement.Condition) {
			args.ObjectTagUse()
		}
		conditions := stmt.Statement.Condition
		if args.Principal == AnonymousPrincipal {
			var satisfied bool
			if conditions, satisfied = args.anonymousConditions(conditions, stmt.Statement.Effect); !satisfied {
				return false
			}
		}
		match := evaluateConditions(conditions, args.Conditions, args.ObjectEntry, args.Claims, nil, stmt.Statement.Effect)
		// Preserve positive string denies on the original complete list; allows, negative conditions, and variables remain canonical.
		if !match && stmt.Statement.Effect == PolicyEffectDeny && len(args.OriginalGrantConditions) != 0 {
			match = evaluateConditions(conditions, args.Conditions, args.ObjectEntry, args.Claims, args.OriginalGrantConditions, stmt.Statement.Effect)
		}
		if !match {
			return false
		}
	}

	// The tags of an object do not grant s3:PutObject and others that
	// IsExistingObjectTagAction leaves out: an Allow has to hold for an object
	// without tags too. They can keep the caller from any action.
	if stmt.Statement.Effect == PolicyEffectAllow && !IsExistingObjectTagAction(args.Action) && args.hasObjectTags() {
		return engine.evaluateStatement(stmt, args.withoutObjectTags())
	}

	return true
}

// matchesPatterns checks if a value matches any of the compiled patterns
func (engine *PolicyEngine) matchesPatterns(patterns []*wildcard.WildcardMatcher, value string) bool {
	for _, pattern := range patterns {
		if pattern.Match(value) {
			return true
		}
	}
	return false
}

// IsEscapedCharacter reports whether the name of a policy variable is a character that is
// special in a pattern: ${*}, ${?} and ${$} stand for the character itself.
func IsEscapedCharacter(variable string) bool {
	return variable == "*" || variable == "?" || variable == "$"
}

// SubstituteVariables replaces ${variable} in a pattern with values from context and claims
// Supports:
//   - Standard context variables (aws:SourceIp, s3:prefix, etc.)
//   - JWT claims (jwt:preferred_username, jwt:sub, jwt:*)
//   - LDAP claims (ldap:username, ldap:dn, ldap:*)
func SubstituteVariables(pattern string, context map[string][]string, claims map[string]interface{}) string {
	return PolicyVariableRegex.ReplaceAllStringFunc(pattern, policyVariableLookup(context, claims))
}

// policyVariableLookup returns the function that gives the value of one ${variable}.
func policyVariableLookup(context map[string][]string, claims map[string]interface{}) func(string) string {
	return func(match string) string {
		// match is like "${aws:username}", or "${aws:username, 'nobody'}"
		variable, fallback := CutVariableDefault(match)
		if IsEscapedCharacter(variable) {
			return variable
		}

		// Check standard context first. A claim can be a list there, which is no value of a variable.
		if values, ok := context[CanonicalConditionKey(variable)]; ok && len(values) > 0 && !strings.HasPrefix(variable, "jwt:") {
			return values[0]
		}

		// Check JWT claims for jwt:* variables
		if strings.HasPrefix(variable, "jwt:") {
			claimName := variable[4:] // Remove "jwt:" prefix
			if claimValue, ok := claims[claimName]; ok {
				return claimVariable(claimValue, match)
			}
		}

		// Check LDAP claims for ldap:* variables
		// FALLBACK MECHANISM: Try both prefixed and unprefixed keys
		// Some LDAP providers store claims with the "ldap:" prefix (e.g., "ldap:username")
		// while others store them without the prefix (e.g., "username").
		// We check the prefixed key first for consistency, then fall back to unprefixed.
		if strings.HasPrefix(variable, "ldap:") {
			claimName := variable[5:] // Remove "ldap:" prefix
			// Try prefixed key first (e.g., "ldap:username"), then unprefixed
			var claimValue interface{}
			var ok bool
			if CanonicalConditionKey(variable) == LDAPUsernameKey {
				claimValue, ok = claims[LDAPUsernameKey] // a claim username can be one of OIDC
			} else if claimValue, ok = claims[variable]; !ok {
				claimValue, ok = claims[claimName]
			}
			if ok {
				return claimVariable(claimValue, match)
			}
		}

		// Variable not found, leave as-is, which the callers take as no value
		return fallback
	}
}

// claimVariable returns the text of a claim for a variable. A list is no value of one, as in AWS,
// so the variable stays as it is.
func claimVariable(claim interface{}, variable string) string {
	switch claim.(type) {
	case []string, []interface{}:
		return variable
	}
	return claimString(claim)
}

// ExtractPrincipalVariables extracts policy variables from a principal ARN
func ExtractPrincipalVariables(principal string) map[string][]string {
	vars := make(map[string][]string)

	// Handle non-ARN principals (e.g., "*" or simple usernames)
	if !strings.HasPrefix(principal, "arn:aws:") {
		return vars
	}
	vars["aws:PrincipalArn"] = []string{principal}

	// Parse ARN: arn:aws:service::account:resource or arn:aws:service::resource, where the resource may hold colons
	parts := strings.SplitN(principal, ":", 5)
	if len(parts) < 5 {
		return vars
	}

	// user/username or assumed-role/role/session, which an account ID can be in front of
	account, resourcePart := "", parts[4]
	if id, rest, ok := strings.Cut(parts[4], ":"); ok && !strings.Contains(id, "/") {
		account, resourcePart = id, rest
	}

	// Set aws:PrincipalAccount if account is present
	if account != "" {
		vars["aws:PrincipalAccount"] = []string{account}
	}

	resourceParts := strings.Split(resourcePart, "/")
	if len(resourceParts) < 2 {
		return vars
	}

	resourceType := resourceParts[0] // "user", "role", "assumed-role"

	// Set aws:principaltype and extract username/userid based on resource type
	switch resourceType {
	case "user":
		vars["aws:principaltype"] = []string{"IAMUser"}
		// For users with paths like "user/path/to/username", use the last segment
		username := resourceParts[len(resourceParts)-1]
		vars["aws:username"] = []string{username}
		vars["aws:userid"] = []string{username} // In SeaweedFS, userid is same as username
	case "role":
		vars["aws:principaltype"] = []string{"IAMRole"}
		// For roles with paths like "role/path/to/rolename", use the last segment
		// Note: IAM Roles do NOT have aws:userid, but aws:PrincipalAccount is kept for condition evaluations
		if len(resourceParts) >= 2 {
			roleName := resourceParts[len(resourceParts)-1]
			vars["aws:username"] = []string{roleName}
		}
	case "assumed-role":
		// The last segment is the session name, which the caller chose, so it
		// names no user.
		vars["aws:principaltype"] = []string{"AssumedRole"}
	}

	// Note: principaltype is already set correctly in the switch above based on resource type

	return vars
}

// ExtractConditionValuesFromRequest extracts condition values from HTTP request.
// Only the caller knows whether it is a listing, so it adds the keys of those.
func (engine *PolicyEngine) ExtractConditionValuesFromRequest(r *http.Request) map[string][]string {
	values := RequestConditionValues(r)
	values["aws:SourceIp"] = []string{engine.extractSourceIP(r)}
	return values
}

type requestTimeKey struct{}

// WithRequestTime makes aws:CurrentTime and aws:RequestTime read t instead of
// the current time, so a request checked again while it runs is judged as of
// when it was admitted.
func WithRequestTime(ctx context.Context, t time.Time) context.Context {
	return context.WithValue(ctx, requestTimeKey{}, t)
}

// RequestTime is the time that r is judged at: now, unless WithRequestTime set another.
func RequestTime(r *http.Request) time.Time {
	if t, ok := r.Context().Value(requestTimeKey{}).(time.Time); ok {
		return t
	}
	return time.Now()
}

type existingObjectTagsKey struct{}

// WithExistingObjectTags makes RequestConditionValues report the tags held in
// an object entry's extended attributes as s3:ExistingObjectTag/<key>, and the
// prefix alone to say that they were read.
func WithExistingObjectTags(ctx context.Context, extended map[string][]byte) context.Context {
	return context.WithValue(ctx, existingObjectTagsKey{}, extended)
}

// ExistingObjectTags returns the extended attributes WithExistingObjectTags
// put in ctx, and whether it did.
func ExistingObjectTags(ctx context.Context) (map[string][]byte, bool) {
	extended, ok := ctx.Value(existingObjectTagsKey{}).(map[string][]byte)
	return extended, ok
}

type objectTagUseKey struct{}

type objectTagUse struct {
	parent *objectTagUse
	used   atomic.Bool
}

// WithObjectTagUse makes the identity policy evaluations under ctx note a
// statement that applies to the request and has a condition on
// s3:ExistingObjectTag. The returned function reports whether one did since.
// The note reaches the WithObjectTagUse contexts ctx derives from too.
func WithObjectTagUse(ctx context.Context) (context.Context, func() bool) {
	parent, _ := ctx.Value(objectTagUseKey{}).(*objectTagUse)
	use := &objectTagUse{parent: parent}
	return context.WithValue(ctx, objectTagUseKey{}, use), use.used.Load
}

// NoteObjectTagUse records in ctx that a statement for the request has a
// condition on s3:ExistingObjectTag.
func NoteObjectTagUse(ctx context.Context) {
	use, _ := ctx.Value(objectTagUseKey{}).(*objectTagUse)
	for ; use != nil; use = use.parent {
		use.used.Store(true)
	}
}

// ObjectTagUseNoted reports whether NoteObjectTagUse was called under ctx.
func ObjectTagUseNoted(ctx context.Context) bool {
	use, _ := ctx.Value(objectTagUseKey{}).(*objectTagUse)
	return use != nil && use.used.Load()
}

type requestObjectTagsKey struct{}

// WithRequestObjectTags makes RequestConditionValues report tags as the ones
// the request sets, for an operation that carries them in its body.
func WithRequestObjectTags(ctx context.Context, tags map[string]string) context.Context {
	return context.WithValue(ctx, requestObjectTagsKey{}, tags)
}

type copiedHeadersKey struct{}

// WithCopiedHeaders makes RequestConditionValues report header as if it was sent, for
// the settings that a copy takes from its source.
func WithCopiedHeaders(ctx context.Context, header http.Header) context.Context {
	return context.WithValue(ctx, copiedHeadersKey{}, header)
}

type requestVersionIdKey struct{}

// WithRequestVersionId makes RequestVersionId return versionId, for a key that
// the request does not name in its URL. It is empty if no version is named.
func WithRequestVersionId(ctx context.Context, versionId string) context.Context {
	return context.WithValue(ctx, requestVersionIdKey{}, versionId)
}

// RequestVersionId returns the object version that the request is for. The
// uploads, what reads or aborts an open one, and requests for a bucket ignore a
// versionId in the query, which must not satisfy a policy.
func RequestVersionId(r *http.Request) string {
	if versionId, ok := r.Context().Value(requestVersionIdKey{}).(string); ok {
		return versionId
	}
	if !namesObject(r) {
		return ""
	}
	query := r.URL.Query()
	switch r.Method {
	case http.MethodPost:
		return ""
	case http.MethodPut:
		if !query.Has("tagging") && !query.Has("acl") && !query.Has("retention") && !query.Has("legal-hold") {
			return ""
		}
	case http.MethodGet, http.MethodDelete:
		if query.Has("uploadId") {
			return ""
		}
	}
	return query.Get("versionId")
}

// RequestConditionValues returns the condition keys read from the request
// itself, leaving out aws:SourceIp and the bucket-listing keys, which depend
// on the caller's proxy and listing handling.
func RequestConditionValues(r *http.Request) map[string][]string {
	values := make(map[string][]string)

	now := RequestTime(r)
	// AWS condition keys
	values["aws:SecureTransport"] = []string{fmt.Sprintf("%t", r.TLS != nil)}
	// Use AWS standard condition key for current time
	values["aws:CurrentTime"] = []string{now.Format(time.RFC3339)}
	// Keep RequestTime for backward compatibility
	values["aws:RequestTime"] = []string{now.Format(time.RFC3339)}

	// S3 specific condition keys
	if userAgent := r.Header.Get("User-Agent"); userAgent != "" {
		values["aws:UserAgent"] = []string{userAgent}
	}

	if referer := r.Header.Get("Referer"); referer != "" {
		values["aws:Referer"] = []string{referer}
	}

	if extended, ok := r.Context().Value(existingObjectTagsKey{}).(map[string][]byte); ok {
		values[ExistingObjectTagPrefix] = nil
		for key, value := range extended {
			if tagKey, found := strings.CutPrefix(key, s3_constants.AmzObjectTaggingPrefix); found && tagKey != "" {
				values[ExistingObjectTagPrefix+tagKey] = []string{string(value)}
			}
		}
	}

	if tags := RequestObjectTags(r); len(tags) > 0 {
		for key, value := range tags {
			values[RequestObjectTagPrefix+key] = []string{value}
		}
		values[RequestObjectTagKeys] = slices.Sorted(maps.Keys(tags))
	}

	addObjectLockValues(values, r, now)

	if versionId := RequestVersionId(r); versionId != "" {
		values["s3:VersionId"] = []string{versionId}
	}

	addSignatureValues(values, r, now)

	// HTTP method
	values["s3:RequestMethod"] = []string{r.Method}

	// Extract custom headers with s3: prefix for AWS-compatible condition keys
	used := UsedHeaders(r)
	for key, headerValues := range r.Header {
		lowerKey := strings.ToLower(key)
		if strings.HasPrefix(lowerKey, "x-amz-") && used(lowerKey) {
			isGrant := IsGrantConditionKey("s3:" + lowerKey)
			if (isGrant || lowerKey == "x-amz-acl") && strings.Join(headerValues, "") == "" {
				continue // sets no ACL
			}
			if strings.HasPrefix(lowerKey, "x-amz-server-side-encryption") && strings.Join(headerValues, "") == "" {
				continue // encrypts nothing
			}
			if isGrant {
				// The same grantees can be written in several ways, on one line or more.
				headerValues = []string{CanonicalGrants(strings.Join(headerValues, ","))}
			}
			values["s3:"+lowerKey] = headerValues
		}
	}

	if copied, ok := r.Context().Value(copiedHeadersKey{}).(http.Header); ok {
		for key, headerValues := range copied {
			values["s3:"+strings.ToLower(key)] = headerValues
		}
	}

	// The copy source is compared as the object that is copied. A client can
	// write it with or without a leading slash, percent-encoded or not, and
	// with a version.
	if source := r.Header.Get("X-Amz-Copy-Source"); source != "" && copiesObject(r) {
		bucket, object, versionId := s3_constants.ParseCopySource(source)
		values[CopySourceKey] = []string{bucket + "/" + object}
		values[CopySourceHeaderKey] = r.Header.Values("X-Amz-Copy-Source")
		if versionId != "" {
			values[CopySourceVersionKey] = []string{versionId}
		}
	}

	// Normalize s3:x-amz-server-side-encryption value to canonical form.
	// AWS accepts "AES256" case-insensitively; normalise so that policy
	// StringEquals conditions work regardless of client capitalisation.
	const sseKey = "s3:x-amz-server-side-encryption"
	if sseVals, ok := values[sseKey]; ok {
		normalized := make([]string, len(sseVals))
		for i, v := range sseVals {
			switch strings.ToUpper(v) {
			case "AES256":
				normalized[i] = "AES256"
			case "AWS:KMS":
				normalized[i] = "aws:kms"
			default:
				normalized[i] = v
			}
		}
		values[sseKey] = normalized
	}

	return values
}

// RequestObjectTags returns the tags that X-Amz-Tagging will store on the
// object, or nil when the handler ignores the header — otherwise a tag
// attached to a read or to a write that never stores it would satisfy a
// tag-conditioned policy the object cannot meet.
func RequestObjectTags(r *http.Request) map[string]string {
	if tags, ok := r.Context().Value(requestObjectTagsKey{}).(map[string]string); ok {
		return tags
	}
	tagging := r.Header.Get(s3_constants.AmzObjectTagging)
	if tagging == "" {
		return nil
	}
	if !storesRequestObjectTags(r) {
		return nil
	}
	// Parse the same non-empty segments the tag handlers store: url.ParseQuery
	// caps at 10,000 parameters, so a header padded with "&" segments would
	// hide stored tag keys from every s3:RequestObjectTag* condition. A
	// malformed pair is rejected by the handler with InvalidTag.
	tags := make(map[string]string)
	for _, segment := range strings.Split(tagging, "&") {
		if segment == "" {
			continue
		}
		rawKey, rawValue, _ := strings.Cut(segment, "=")
		key, errKey := url.QueryUnescape(rawKey)
		value, errValue := url.QueryUnescape(rawValue)
		if errKey != nil || errValue != nil {
			return nil
		}
		// putToFiler rejects a repeated key, but CopyObject stores its last
		// value, so that is the one the policy has to see.
		tags[key] = value
	}
	return tags
}

// storesRequestObjectTags reports whether the request's handler saves the
// X-Amz-Tagging header on the object: PutObject, a mount SSE-S3 write, a
// copy under X-Amz-Tagging-Directive: REPLACE, and CreateMultipartUpload do.
func storesRequestObjectTags(r *http.Request) bool {
	if writesForMount(r) {
		return true
	}
	if r.Method == http.MethodPut && r.Header.Get("X-Amz-Copy-Source") != "" &&
		r.Header.Get(s3_constants.AmzObjectTaggingDirective) != "REPLACE" {
		return false
	}
	return storesObjectHeaders(r)
}

// storesObjectHeaders reports whether the request's handler saves the headers
// about the object on it: PutObject, CopyObject and CreateMultipartUpload do;
// every other operation — reads, deletes, part uploads, completion,
// subresources, those on a bucket — does not.
func storesObjectHeaders(r *http.Request) bool {
	query := r.URL.Query()
	if r.Method == http.MethodPost {
		return query.Has("uploads") && !query.Has("uploadId")
	}
	if r.Method != http.MethodPut || !namesObject(r) {
		return false
	}
	if uploadsPart(r) || objectSubresource(r) != "" {
		return false
	}
	return r.Header.Get("X-Amz-Copy-Source") != "" || (!query.Has("partNumber") && !query.Has("uploadId"))
}

// objectSubresource returns the subresource that a PUT of an object is for, if any.
// The order is that of the routes: parts come first, then these, then CopyObject and
// PutObject, which any other query key, presign parameters included, still reaches.
func objectSubresource(r *http.Request) string {
	if r.Method != http.MethodPut || !namesObject(r) || uploadsPart(r) {
		return ""
	}
	query := r.URL.Query()
	for _, subresource := range []string{"tagging", "renameObject", "acl", "retention", "legal-hold"} {
		if query.Has(subresource) {
			return subresource
		}
	}
	return ""
}

// writesForMount reports whether r is a mount SSE-S3 write, a PutObject sent as POST.
func writesForMount(r *http.Request) bool {
	return r.Method == http.MethodPost && r.URL.Query().Has(s3_constants.MountSSES3CollectionQuery)
}

// uploadsPart reports whether r is for UploadPart or UploadPartCopy, which read
// no headers about the object but a customer key.
func uploadsPart(r *http.Request) bool {
	query := r.URL.Query()
	return r.Method == http.MethodPut && namesObject(r) && query.Has("uploadId") && isDigits(query.Get("partNumber"))
}

// copiesObject reports whether r is for an operation that reads X-Amz-Copy-Source.
func copiesObject(r *http.Request) bool {
	return r.Method == http.MethodPut && namesObject(r) && r.Header.Get("X-Amz-Copy-Source") != "" && objectSubresource(r) == ""
}

// createsBucket reports whether r is for CreateBucket, whose handler refuses any
// query but signatures and the "x-" parameters that S3 ignores.
func createsBucket(r *http.Request) bool {
	if r.Method != http.MethodPut || namesObject(r) {
		return false
	}
	for key := range r.URL.Query() {
		switch {
		case key == "AWSAccessKeyId", key == "Signature", key == "Expires", strings.HasPrefix(strings.ToLower(key), "x-"):
		default:
			return false
		}
	}
	return true
}

// setsACL reports whether the ACL headers have an effect on r.
func setsACL(r *http.Request) bool {
	return storesObjectHeaders(r) || writesForMount(r) || createsBucket(r) || objectSubresource(r) == "acl" ||
		r.Method == http.MethodPut && !namesObject(r) && r.URL.Query().Has("acl")
}

// namesObject reports whether r is for an object, by its route or, if it did not
// come through the router, by its path.
func namesObject(r *http.Request) bool {
	bucket, object := s3_constants.GetBucketAndObject(r)
	if bucket == "" {
		_, object, _ = strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	}
	return object != "" && object != "/"
}

// UsedHeaders returns whether the operation that r is for uses an x-amz- header. A
// client can send it with any other one too, where it must not satisfy a policy.
// Headers that no condition key of S3 is about always count. What the operation is
// takes a parse of the query, so it is found out once for all headers.
func UsedHeaders(r *http.Request) func(lowerKey string) bool {
	stores := sync.OnceValue(func() bool { return storesObjectHeaders(r) || writesForMount(r) })
	takesKey := sync.OnceValue(func() bool { return stores() || uploadsPart(r) })
	acl := sync.OnceValue(func() bool { return setsACL(r) })
	creates := sync.OnceValue(func() bool { return createsBucket(r) })
	copies := sync.OnceValue(func() bool { return copiesObject(r) })
	// A copy takes these from its source unless told to replace them.
	replaces := func(directive string) bool { return !copies() || r.Header.Get(directive) == "REPLACE" }
	return func(lowerKey string) bool {
		switch {
		case lowerKey == "x-amz-acl", IsGrantConditionKey("s3:" + lowerKey):
			return acl()
		case lowerKey == "x-amz-object-ownership", lowerKey == "x-amz-bucket-object-lock-enabled":
			return creates()
		case lowerKey == "x-amz-metadata-directive", lowerKey == "x-amz-tagging-directive", strings.HasPrefix(lowerKey, "x-amz-copy-source"):
			return copies()
		case strings.HasPrefix(lowerKey, "x-amz-server-side-encryption-customer-"):
			return takesKey()
		case strings.HasPrefix(lowerKey, "x-amz-meta-"):
			return stores() && replaces(s3_constants.AmzUserMetaDirective)
		case lowerKey == "x-amz-tagging":
			return stores() && replaces(s3_constants.AmzObjectTaggingDirective)
		case lowerKey == "x-amz-storage-class", lowerKey == "x-amz-website-redirect-location",
			strings.HasPrefix(lowerKey, "x-amz-server-side-encryption"), strings.HasPrefix(lowerKey, "x-amz-object-lock-"):
			return stores()
		}
		return true
	}
}

// isDigits reports whether s is non-empty and all ASCII digits, matching the
// partNumber route constraint.
func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// IsMultipartContinuationAction returns true for actions that do not carry
// the settings of the object, which come from CreateMultipartUpload.
func IsMultipartContinuationAction(action string) bool {
	return action == "s3:UploadPart" || action == "s3:UploadPartCopy" || action == "s3:CompleteMultipartUpload"
}

// extractSourceIP returns the client IP for aws:SourceIp condition
// evaluation, honoring forwarded headers only when the direct TCP peer is in
// the configured trusted-proxy allowlist (see SetTrustedProxies).
func (engine *PolicyEngine) extractSourceIP(r *http.Request) string {
	return engine.trustedProxies.Load().ExtractSourceIP(r)
}

// BuildResourceArn builds an ARN for the given bucket and object
func BuildResourceArn(bucketName, objectName string) string {
	if objectName == "" {
		return fmt.Sprintf("arn:aws:s3:::%s", bucketName)
	}
	return fmt.Sprintf("arn:aws:s3:::%s/%s", bucketName, objectName)
}

// BuildActionName builds a standardized action name
func BuildActionName(action string) string {
	if strings.HasPrefix(action, "s3:") {
		return action
	}
	return fmt.Sprintf("s3:%s", action)
}

// GetPolicyStatements returns all policy statements for a bucket
func (engine *PolicyEngine) GetPolicyStatements(bucketName string) []PolicyStatement {
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()

	context, exists := engine.contexts[bucketName]
	if !exists {
		return nil
	}

	return context.policy.Document.Statement
}

// BucketsAllowedForAction returns the buckets a policy names in the Allow
// statements that can match the action, and whether those names cover every
// bucket the policy can allow it on. A statement reaching buckets it does not
// name -- a wildcard resource, a policy variable, a NotResource -- leaves the
// set incomplete, as does an unknown policy name.
func (engine *PolicyEngine) BucketsAllowedForAction(policyName string, action string) (buckets []string, complete bool) {
	engine.mutex.RLock()
	context, exists := engine.contexts[policyName]
	engine.mutex.RUnlock()

	if !exists {
		return nil, false
	}

	for _, statement := range context.policy.Document.Statement {
		// A Deny only narrows what an Allow named.
		if statement.Effect != PolicyEffectAllow || !statementMayAllowAction(statement.Action.Strings(), action) {
			continue
		}
		if statement.Resource == nil || statement.NotResource != nil {
			return nil, false
		}
		resources := statement.Resource.Strings()
		if len(resources) == 0 {
			return nil, false
		}
		for _, resource := range resources {
			if PolicyVariableRegex.MatchString(resource) {
				return nil, false
			}
			bucket := GetBucketFromResource(resource)
			if bucket == "" || strings.ContainsAny(bucket, "*?") {
				return nil, false
			}
			buckets = append(buckets, bucket)
		}
	}
	return buckets, true
}

// ValidatePolicyForBucket validates if a policy is valid for a bucket
func (engine *PolicyEngine) ValidatePolicyForBucket(bucketName string, policyJSON string) error {
	policy, err := ParsePolicy(policyJSON)
	if err != nil {
		return err
	}

	// Additional validation specific to the bucket
	for _, stmt := range policy.Statement {
		resources := normalizeToStringSlice(stmt.Resource)
		for _, resource := range resources {
			if resourceBucket := GetBucketFromResource(resource); resourceBucket != "" {
				if resourceBucket != bucketName {
					return fmt.Errorf("policy resource %s does not match bucket %s", resource, bucketName)
				}
			}
		}
	}

	return nil
}

// ClearAllPolicies clears all bucket policies
func (engine *PolicyEngine) ClearAllPolicies() {
	engine.mutex.Lock()
	defer engine.mutex.Unlock()

	engine.contexts = make(map[string]*PolicyEvaluationContext)
	glog.V(2).Info("Cleared all bucket policies")
}

// GetAllBucketsWithPolicies returns all buckets that have policies
func (engine *PolicyEngine) GetAllBucketsWithPolicies() []string {
	engine.mutex.RLock()
	defer engine.mutex.RUnlock()

	buckets := make([]string, 0, len(engine.contexts))
	for bucketName := range engine.contexts {
		buckets = append(buckets, bucketName)
	}
	return buckets
}

// EvaluatePolicyForRequest evaluates policy for an HTTP request
func (engine *PolicyEngine) EvaluatePolicyForRequest(bucketName, objectName, action, principal string, r *http.Request) PolicyEvaluationResult {
	resource := BuildResourceArn(bucketName, objectName)
	actionName := BuildActionName(action)
	conditions := engine.ExtractConditionValuesFromRequest(r)

	// Extract principal information for variables
	principalVars := ExtractPrincipalVariables(principal)
	for k, v := range principalVars {
		conditions[k] = v
	}

	args := &PolicyEvaluationArgs{
		Action:     actionName,
		Resource:   resource,
		Principal:  principal,
		Conditions: conditions,
	}

	return engine.EvaluatePolicy(bucketName, args)
}
