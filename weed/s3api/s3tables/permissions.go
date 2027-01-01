package s3tables

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/iam/utils"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
)

// Permission represents a specific action permission
type Permission string

// IAM Policy structures for evaluation
type PolicyDocument struct {
	Version   string      `json:"Version"`
	Statement []Statement `json:"Statement"`
}

// UnmarshalJSON handles both single statement object and array of statements
// AWS allows {"Statement": {...}} or {"Statement": [{...}]}
func (pd *PolicyDocument) UnmarshalJSON(data []byte) error {
	type Alias PolicyDocument
	aux := &struct {
		Statement json.RawMessage `json:"Statement"`
		*Alias
	}{
		Alias: (*Alias)(pd),
	}

	if err := json.Unmarshal(data, aux); err != nil {
		return err
	}
	if string(data) == "null" {
		return errors.New("a policy must be an object")
	}
	var statement interface{}
	if len(aux.Statement) > 0 {
		if err := json.Unmarshal(aux.Statement, &statement); err != nil {
			return err
		}
	}

	// Handle Statement as either a single object or array
	raws := []json.RawMessage{aux.Statement}
	switch s := statement.(type) {
	case map[string]interface{}:
		// Single statement object - unmarshal to one Statement
		stmtData, err := json.Marshal(s)
		if err != nil {
			return fmt.Errorf("failed to marshal single statement: %w", err)
		}
		var stmt Statement
		if err := json.Unmarshal(stmtData, &stmt); err != nil {
			return fmt.Errorf("failed to unmarshal single statement: %w", err)
		}
		pd.Statement = []Statement{stmt}
	case []interface{}:
		// Array of statements - normal handling
		stmtData, err := json.Marshal(s)
		if err != nil {
			return fmt.Errorf("failed to marshal statement array: %w", err)
		}
		if err := json.Unmarshal(stmtData, &pd.Statement); err != nil {
			return fmt.Errorf("failed to unmarshal statement array: %w", err)
		}
		if err := json.Unmarshal(aux.Statement, &raws); err != nil {
			return err
		}
	case nil:
		// No statements
		pd.Statement = []Statement{}
	default:
		return fmt.Errorf("Statement must be an object or array, got %T", statement)
	}

	// The re-marshal above keeps only the last of a repeated key, so the
	// Condition keys are counted from the original bytes.
	for i := range pd.Statement {
		if i < len(raws) {
			pd.Statement[i].nullCondition, pd.Statement[i].splitCondition = conditionKeys(raws[i])
		}
		pd.Statement[i].replaceVariables()
	}
	return nil
}

type Statement struct {
	Effect    string                            `json:"Effect"`    // "Allow" or "Deny"
	Principal interface{}                       `json:"Principal"` // Can be string, []string, or map
	Action    interface{}                       `json:"Action"`    // Can be string or []string
	Resource  interface{}                       `json:"Resource"`  // Can be string or []string
	Condition map[string]map[string]interface{} `json:"Condition,omitempty"`
	// These are refused in a submitted policy, and read for the stored ones.
	NotPrincipal interface{} `json:"NotPrincipal,omitempty"`
	NotAction    interface{} `json:"NotAction,omitempty"`
	NotResource  interface{} `json:"NotResource,omitempty"`
	// nullCondition records a literal "Condition": null, which decodes the
	// same as no Condition.
	nullCondition bool
	// splitCondition records more than one Condition key, in any spelling.
	// Those objects decode into one map in which an operator they share keeps
	// only the last one's keys.
	splitCondition bool
	// variable is a policy variable in the statement, which has no value here.
	variable string
}

// replaceVariables leaves the principals and resources with a policy variable out of an Allow.
// In a Deny, a variable stands for any text. A condition with one cannot be evaluated.
func (s *Statement) replaceVariables() {
	for _, element := range []*interface{}{&s.Principal, &s.Action, &s.Resource} {
		*element = replaceStrings(*element, func(text string) interface{} {
			variable := policy_engine.PolicyVariableRegex.FindString(text)
			if variable == "" {
				return text
			}
			s.variable = variable
			switch {
			case s.Effect == "Deny":
				return policy_engine.PolicyVariableRegex.ReplaceAllLiteralString(text, "*")
			case element == &s.Action:
				return text // matches no operation, and its service tells whose policy this is
			}
			return []interface{}{}
		})
	}
	for _, keys := range s.Condition {
		for key, value := range keys {
			if values := statementActions(value); slices.ContainsFunc(values, policy_engine.PolicyVariableRegex.MatchString) {
				s.variable = policy_engine.PolicyVariableRegex.FindString(strings.Join(values, " "))
				keys[key] = nil
			}
		}
	}
}

func replaceStrings(element interface{}, replace func(string) interface{}) interface{} {
	switch v := element.(type) {
	case string:
		return replace(v)
	case []interface{}:
		for i, item := range v {
			v[i] = replaceStrings(item, replace)
		}
	case map[string]interface{}:
		for key, item := range v {
			v[key] = replaceStrings(item, replace)
		}
	}
	return element
}

// conditionKeys walks a statement object's keys, which a map would collapse,
// and reports a null Condition and a Condition under more than one key.
func conditionKeys(data []byte) (null, split bool) {
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return false, false
	}
	conditions := 0
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			break
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			break
		}
		if name, _ := key.(string); strings.EqualFold(name, "Condition") {
			conditions++
			null = null || string(raw) == "null"
		}
	}
	return null, conditions > 1
}

// SplitCondition reports a statement with more than one Condition key, which
// the evaluator never grants on and always vetoes with.
func (s *Statement) SplitCondition() bool {
	return s.splitCondition
}

// absent reports whether an element has no value that a request can match.
func absent(element interface{}) bool {
	return !slices.ContainsFunc(statementActions(element), func(value string) bool { return value != "" })
}

// principalAbsent is absent for a Principal.
func principalAbsent(principal interface{}) bool {
	return !slices.ContainsFunc(principalValues(principal), func(value string) bool { return value != "" })
}

// principalValues returns the values of a Principal, which can be a map with them under AWS.
func principalValues(principal interface{}) []string {
	for {
		types, ok := principal.(map[string]interface{})
		if !ok {
			return statementActions(principal)
		}
		principal = types["AWS"]
	}
}

// deniesCaller reports whether the statement, as a Deny, is for the caller: one that
// Principal names or, without a Principal, one that NotPrincipal does not name.
func (s *Statement) deniesCaller(principal string, ctx *PolicyContext) bool {
	if !principalAbsent(s.Principal) || s.NotPrincipal == nil {
		return matchesDenyCaller(s.Principal, principal, ctx)
	}
	// As in bucket policies, the role of a session does not except it from a Deny.
	if ctx != nil && len(ctx.CallerArns) > 1 {
		own := *ctx
		own.CallerArns = ctx.CallerArns[:1]
		ctx = &own
	}
	return !matchesCaller(s.NotPrincipal, principal, ctx)
}

// deniesAction is deniesCaller for Action and NotAction.
func (s *Statement) deniesAction(action string) bool {
	if !absent(s.Action) || s.NotAction == nil {
		return matchesAction(s.Action, action)
	}
	return !matchesAction(s.NotAction, action)
}

// CheckApplies fails for a statement that the evaluator skips for every request: one
// with another Effect than Allow or Deny, and a Deny without a Principal or an Action.
// It also fails for one with a policy variable.
func (s *Statement) CheckApplies() error {
	if s.Effect != "Allow" && s.Effect != "Deny" {
		return fmt.Errorf("invalid policy document: Effect %q must be Allow or Deny", s.Effect)
	}
	if s.variable != "" {
		return fmt.Errorf("invalid policy document: policy variables such as %s are not supported in the policy of a table or a vector bucket", s.variable)
	}
	if s.Effect == "Deny" && principalAbsent(s.Principal) {
		return errors.New("invalid policy document: a Deny statement needs a Principal")
	}
	if s.Effect == "Deny" && absent(s.Action) {
		return errors.New("invalid policy document: a Deny statement needs an Action")
	}
	return nil
}

type PolicyContext struct {
	Namespace       string
	TableName       string
	TableBucketName string
	IdentityActions []string
	// ActionBoundary caps a restricted service account key, whatever its parent
	// owns or is granted; empty means no cap.
	ActionBoundary  []string
	RequestTags     map[string]string
	ResourceTags    map[string]string
	TableBucketTags map[string]string
	TagKeys         []string
	SSEAlgorithm    string
	KMSKeyArn       string
	StorageClass    string
	DefaultAllow    bool
	// anyRequestTags takes the conditions on request tags as met: the question is
	// whether a Deny can apply to a later request, with tags that are not known.
	anyRequestTags bool
	// TrustedIssuers lists the OIDC issuers the deployment is configured to
	// trust, used to re-anchor owners/principals written before issuer-scoped
	// account IDs. A bare subject is only resolvable when exactly one issuer
	// is configured; more than one leaves it ambiguous, so it must not match.
	TrustedIssuers []string
	// IsLocalAccountID reports whether an account ID belongs to a configured
	// local identity. Such owner strings were never OIDC subjects and must not
	// be re-anchored; a nil predicate exempts nothing beyond the built-in
	// reserved, ARN, and scoped-id checks.
	IsLocalAccountID func(string) bool
	// CallerArns are the caller's ARN, which is first, and, for a session, those of the
	// role or the user whose session it is. A policy that names one of them names the caller.
	CallerArns []string
	// Subject is the caller's OIDC subject, matched against subject patterns
	// written before issuer scoping once it is shown to hash to the principal.
	Subject string
	// IdentityPolicy judges an action on a resource under the IAM policies
	// attached to the caller and its groups; nil when none can apply.
	IdentityPolicy func(action, resource string, ctx *PolicyContext) (allowed, denied bool)
	// StatedDenyOnly makes only a Deny statement count as denied in
	// IdentityPolicy, and not a session policy that leaves the action out.
	StatedDenyOnly bool
	// isOwner tells the owner of the table bucket from the other identities of
	// its account; nil when the principal stands for the caller alone.
	isOwner func(principal string) bool
}

// CheckPermissionWithContext checks permission with optional resource and condition context.
func CheckPermissionWithContext(operation, principal, owner, resourcePolicy, resourceARN string, ctx *PolicyContext) bool {
	// Deny access if identities are empty
	if principal == "" || owner == "" {
		return false
	}

	// Admin always has permission, short of a Deny in its own IAM policies.
	if principal == s3_constants.AccountAdminId && adminCaller(operation, ctx) {
		return !identityPolicyDenies(operation, resourceARN, ctx)
	}

	glog.V(2).Infof("S3Tables: CheckPermission operation=%s principal=%s owner=%s", operation, principal, owner)

	return checkPermission(operation, principal, owner, resourcePolicy, resourceARN, ctx)
}

// checkCreatePermission is CheckTableOrBucketPermission for adding a table or
// view at entryARN. The bucket grants the create, and a Deny may name either.
// entryTags are the aws:ResourceTag values for the Deny on entryARN.
func checkCreatePermission(operation, principal, namespaceOwner, namespacePolicy, entryARN string, entryTags map[string]string, bucketOwner, bucketPolicy, bucketARN string, ctx *PolicyContext) bool {
	entryCtx := *ctx
	entryCtx.ResourceTags = entryTags
	return !deniedByPolicy(operation, principal, bucketPolicy, entryARN, &entryCtx) &&
		CheckTableOrBucketPermission(operation, principal, namespaceOwner, namespacePolicy, bucketARN,
			bucketOwner, bucketPolicy, bucketARN, ctx)
}

// CheckTableOrBucketPermission combines a table or namespace policy with its
// table bucket's policy into one decision: a matching Deny on either policy
// vetoes the request even when the other policy would allow it. A Deny in the
// bucket policy may name the bucket or the resource in it.
func CheckTableOrBucketPermission(operation, principal, resourceOwner, resourcePolicy, resourceARN, bucketOwner, bucketPolicy, bucketARN string, ctx *PolicyContext) bool {
	if principal == "" {
		return false
	}
	if identityPolicyDenies(operation, resourceARN, ctx) ||
		identityPolicyDenies(operation, bucketARN, ctx) {
		return false
	}
	if principal == s3_constants.AccountAdminId && adminCaller(operation, ctx) {
		return true
	}
	if matchesDenyStatement(operation, principal, resourcePolicy, resourceARN, ctx) ||
		matchesDenyStatement(operation, principal, bucketPolicy, bucketARN, ctx) ||
		matchesDenyStatement(operation, principal, bucketPolicy, resourceARN, ctx) {
		return false
	}
	// Each side fails closed when its owner is unknown, matching
	// CheckPermissionWithContext; an ownerless side contributes nothing.
	resourceOK := resourceOwner != "" &&
		checkPermission(operation, principal, resourceOwner, resourcePolicy, resourceARN, ctx)
	bucketOK := bucketOwner != "" &&
		checkPermission(operation, principal, bucketOwner, bucketPolicy, bucketARN, ctx)
	return resourceOK || bucketOK
}

// CheckPolicyElements fails at an element of a submitted policy that is not
// supported: without a misspelt Condition or a NotPrincipal, a rule could allow
// more than its author wrote.
func CheckPolicyElements(raw string) error {
	var doc struct {
		Version, Id json.RawMessage
		Statement   policy_engine.Occurrences
	}
	if err := policy_engine.UnmarshalKnownFields([]byte(raw), &doc); err != nil {
		return err
	}
	if len(doc.Statement) == 0 {
		return nil
	}
	if len(doc.Statement) > 1 {
		return errors.New("a policy must have one Statement element")
	}
	var statements []json.RawMessage
	if err := json.Unmarshal(doc.Statement[0], &statements); err != nil {
		statements = doc.Statement // a single one without a list
	}
	for i, statement := range statements {
		var elements struct {
			Sid, Effect, Principal, Action, Resource, Condition json.RawMessage
		}
		if err := policy_engine.UnmarshalKnownFields(statement, &elements); err != nil {
			return fmt.Errorf("statement %d: %w", i, err)
		}
	}
	return nil
}

// validatePolicyDocument rejects a policy the evaluator could not honor: one
// that does not parse, whose actions and resources name the vector service,
// whose conditions the evaluator cannot compare, or whose Allow carries a null
// Condition. Any of them stored here would be a rule the writer believes is
// enforced — vector requests authorize their s3tables action on a s3tables
// ARN, an unusable condition is skipped on an Allow and vetoes everything on a
// Deny, and a null Condition reads as none, so the Allow grants unconditionally.
func validatePolicyDocument(raw string) error {
	if len(raw) > policy_engine.MaxBucketPolicySize {
		return fmt.Errorf("invalid policy document: %d bytes exceeds the %d byte limit", len(raw), policy_engine.MaxBucketPolicySize)
	}
	var doc PolicyDocument
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return fmt.Errorf("invalid policy document: %w", err)
	}
	if err := CheckPolicyElements(raw); err != nil {
		return fmt.Errorf("invalid policy document: %w", err)
	}
	for _, stmt := range doc.Statement {
		if err := stmt.CheckApplies(); err != nil {
			return err
		}
		// A null Condition on a Deny only widens the veto, so it stays allowed.
		if stmt.Effect == "Allow" && stmt.nullCondition {
			return fmt.Errorf("invalid policy document: an Allow statement's Condition must not be null")
		}
		if stmt.splitCondition {
			return fmt.Errorf("invalid policy document: a statement's Condition must be under one key, spelled Condition")
		}
		for operator, keys := range stmt.Condition {
			base, _ := policy_engine.CutIfExists(operator)
			if _, err := policy_engine.GetConditionEvaluator(base); err != nil {
				return fmt.Errorf("invalid policy document: condition operator %q is not supported", operator)
			}
			// An operator with no keys holds for every request.
			if len(keys) == 0 {
				return fmt.Errorf("invalid policy document: condition %s needs at least one key", operator)
			}
			for key, value := range keys {
				if !tableConditionKey(key) {
					return fmt.Errorf("invalid policy document: condition key %q is not supported in a table policy", key)
				}
				if !ConditionValue(operator, value) {
					return fmt.Errorf("invalid policy document: condition %s on %q needs values %s can read (a number for Numeric*, an ISO 8601 date or the seconds since 1970 for Date*, true or false for Bool and Null, an IP or CIDR for IpAddress)", operator, key, operator)
				}
			}
		}
		for _, action := range statementActions(stmt.Action) {
			if strings.HasPrefix(strings.ToLower(action), "s3vectors:") {
				return fmt.Errorf("action %q is not enforceable in a resource policy", action)
			}
		}
		for _, resource := range statementActions(stmt.Resource) {
			if strings.EqualFold(arnService(resource), "s3vectors") {
				return fmt.Errorf("resource %q is not enforceable in a resource policy", resource)
			}
			if err := policy_engine.CheckResource(resource); err != nil {
				return fmt.Errorf("invalid policy document: %w", err)
			}
		}
	}
	return nil
}

// ConditionValue reports whether operator's evaluator can read v: a JSON
// type it can compare, and a value it parses rather than skips. A null
// value would panic it, an empty list never matches, and an unreadable
// value is skipped — dropping a Deny or matching a negated Allow.
func ConditionValue(operator string, v interface{}) bool {
	list, ok := v.([]interface{})
	if !ok {
		list = []interface{}{v}
	}
	operator, _ = policy_engine.CutIfExists(operator)
	base, qualified := strings.CutPrefix(operator, "ForAllValues:")
	if !qualified {
		base, _ = strings.CutPrefix(operator, "ForAnyValue:")
	}
	for _, item := range list {
		switch item.(type) {
		case string, float64, bool:
		default:
			return false
		}
		if !conditionValueReadable(base, item) {
			return false
		}
	}
	return len(list) > 0
}

// conditionValueReadable reports whether the evaluator for base parses item
// the way it reads it. An operator without a case here is refused, so one
// added to the policy engine cannot be accepted before it is checked.
func conditionValueReadable(base string, item interface{}) bool {
	switch base {
	case "StringEquals", "StringNotEquals", "StringLike", "StringNotLike",
		"StringEqualsIgnoreCase", "StringNotEqualsIgnoreCase",
		"ArnEquals", "ArnNotEquals", "ArnLike", "ArnNotLike":
		return true
	case "NumericEquals", "NumericNotEquals", "NumericLessThan", "NumericLessThanEquals",
		"NumericGreaterThan", "NumericGreaterThanEquals":
		switch v := item.(type) {
		case float64:
			return true
		case string:
			f, err := strconv.ParseFloat(v, 64)
			return err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
		}
	case "DateEquals", "DateNotEquals", "DateLessThan", "DateLessThanEquals",
		"DateGreaterThan", "DateGreaterThanEquals":
		switch v := item.(type) {
		case float64:
			_, err := policy_engine.ParseDate(strconv.FormatFloat(v, 'f', -1, 64))
			return err == nil
		case string:
			_, err := policy_engine.ParseDate(v)
			return err == nil
		}
	case "Bool", "Null":
		switch v := item.(type) {
		case bool:
			return true
		case string:
			return strings.EqualFold(v, "true") || strings.EqualFold(v, "false")
		}
	case "IpAddress", "NotIpAddress":
		if v, ok := item.(string); ok {
			if _, _, err := net.ParseCIDR(v); err == nil {
				return true
			}
			return net.ParseIP(v) != nil
		}
	}
	return false
}

// arnService returns the service field of an ARN in any partition, so a
// resource naming s3vectors is caught for aws-cn, aws-us-gov, and friends —
// not just the commercial partition.
func arnService(resource string) string {
	parts := strings.SplitN(resource, ":", 4)
	if len(parts) == 4 && parts[0] == "arn" {
		return parts[2]
	}
	return ""
}

func statementActions(spec interface{}) []string {
	switch a := spec.(type) {
	case string:
		return []string{a}
	case []interface{}:
		var actions []string
		for _, item := range a {
			if str, ok := item.(string); ok {
				actions = append(actions, str)
			}
		}
		return actions
	}
	return nil
}

// deniedByPolicy reports whether the caller's IAM policies or another applicable
// resource policy veto the request. The admin account is exempt from resource
// policies, matching CheckPermissionWithContext.
func deniedByPolicy(operation, principal, resourcePolicy, resourceARN string, ctx *PolicyContext) bool {
	return identityPolicyDenies(operation, resourceARN, ctx) ||
		((principal != s3_constants.AccountAdminId || !adminCaller(operation, ctx)) &&
			matchesDenyStatement(operation, principal, resourcePolicy, resourceARN, ctx))
}

// identityPolicy is the verdict of the caller's attached IAM policies on
// operation against resourceARN.
func identityPolicy(operation, resourceARN string, ctx *PolicyContext) (allowed, denied bool) {
	if ctx == nil || ctx.IdentityPolicy == nil || resourceARN == "" {
		return false, false
	}
	if !strings.Contains(operation, ":") {
		operation = "s3tables:" + operation
	}
	return ctx.IdentityPolicy(operation, resourceARN, ctx)
}

func identityPolicyDenies(operation, resourceARN string, ctx *PolicyContext) bool {
	_, denied := identityPolicy(operation, resourceARN, ctx)
	return denied
}

// adminCaller reports whether the admin principal bypass applies. Trusted
// transports carry no action list, while an identified caller always has one
// — possibly empty — and holds the bypass only when the identity administers
// the operation's service: a principal that merely normalizes to the admin
// id does not bypass policy denies. A restricted key needs Admin itself in its
// boundary; a service wildcard there only grants operations.
func adminCaller(operation string, ctx *PolicyContext) bool {
	if ctx == nil {
		return true
	}
	if len(ctx.ActionBoundary) > 0 && !slices.Contains(ctx.ActionBoundary, s3_constants.ACTION_ADMIN) {
		return false
	}
	return ctx.IdentityActions == nil || hasAdminActionFor(operation, ctx.IdentityActions)
}

// withinActionBoundary reports whether the caller's ActionBoundary, read the
// way identity actions are, covers operation.
func withinActionBoundary(operation string, ctx *PolicyContext) bool {
	return ctx == nil || len(ctx.ActionBoundary) == 0 ||
		hasIdentityPermission(operation, &PolicyContext{IdentityActions: ctx.ActionBoundary, TableBucketName: ctx.TableBucketName})
}

// matchesDenyStatement reports whether the JSON policy carries a statement
// matching this request with Effect Deny. So does a policy that cannot be
// read: what it denies is not known. A Deny whose condition
// cannot be evaluated applies: it was written to protect the resource, and
// dropping it would widen access. So does one with a NotResource, to every
// resource: a bucket policy is matched on the bucket for its tables, too.
func matchesDenyStatement(operation, principal, resourcePolicy, resourceARN string, ctx *PolicyContext) bool {
	if resourcePolicy == "" {
		return false
	}
	fullAction := operation
	if !strings.Contains(operation, ":") {
		fullAction = "s3tables:" + operation
	}
	var policy PolicyDocument
	if err := json.Unmarshal([]byte(resourcePolicy), &policy); err != nil {
		glog.Warningf("S3Tables: policy on %q cannot be read; denying %s for %s until the policy is replaced: %v", resourceARN, fullAction, principal, err)
		return true
	}
	for _, stmt := range policy.Statement {
		if stmt.Effect != "Deny" ||
			!stmt.deniesCaller(principal, ctx) ||
			!stmt.deniesAction(fullAction) ||
			(resourceARN != "" && !deniesResource(stmt.Resource, resourceARN)) {
			continue
		}
		matched, usable := matchesConditions(stmt.Condition, ctx)
		if !usable || stmt.splitCondition {
			glog.Warningf("S3Tables: policy on %q has a Deny condition that cannot be evaluated; denying %s for %s until the policy is replaced", resourceARN, fullAction, principal)
			return true
		}
		if matched {
			return true
		}
	}
	return false
}

// movedPolicy returns the policy of a table or view with its ARN in the Resource
// elements replaced by the one it is renamed to, whatever region and account they
// give. The rest of the text stays as it was put.
func movedPolicy(policy, srcARN, destARN string) string {
	src, dest := srcARN[strings.LastIndex(srcARN, ":bucket/"):], destARN[strings.LastIndex(destARN, ":bucket/"):]
	moved := func(value interface{}) (interface{}, bool) {
		if arn, ok := value.(string); ok && strings.HasSuffix(arn, src) {
			return strings.TrimSuffix(arn, src) + dest, true
		}
		return value, false
	}
	moveResource := func(raw []byte) []byte {
		var resource interface{}
		if json.Unmarshal(raw, &resource) != nil {
			return raw
		}
		resource, changed := moved(resource)
		if list, ok := resource.([]interface{}); ok {
			for i := range list {
				var ok bool
				list[i], ok = moved(list[i])
				changed = changed || ok
			}
		}
		if !changed {
			return raw
		}
		data, err := json.Marshal(resource)
		if err != nil {
			return raw
		}
		return data
	}
	moveStatement := func(raw []byte) []byte { return replaceValues(raw, "Resource", moveResource) }
	return string(replaceValues([]byte(policy), "Statement", func(raw []byte) []byte {
		if raw[0] == '[' {
			return replaceValues(raw, "", moveStatement)
		}
		return moveStatement(raw)
	}))
}

// replaceValues returns the JSON in data with replace applied to the values under
// name, or to every element if data is an array, and with no other byte changed.
func replaceValues(data []byte, name string, replace func([]byte) []byte) []byte {
	dec := json.NewDecoder(bytes.NewReader(data))
	open, err := dec.Token()
	if err != nil || (open != json.Delim('{') && open != json.Delim('[')) {
		return data
	}
	var out []byte
	copied := 0
	for dec.More() {
		selected := true
		if open == json.Delim('{') {
			key, err := dec.Token()
			if err != nil {
				return data
			}
			spelling, _ := key.(string)
			selected = strings.EqualFold(spelling, name) // as json.Unmarshal reads it
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return data
		}
		if selected {
			end := int(dec.InputOffset())
			out = append(append(out, data[copied:end-len(value)]...), replace(value)...)
			copied = end
		}
	}
	return append(out, data[copied:]...)
}

// denyLeftBehind reports whether a Deny in the policy of a table or view, for any
// caller, covers it under the name in src but, in destPolicy, not under the one in dest.
func denyLeftBehind(srcPolicy, srcARN string, src *PolicyContext, destPolicy, destARN string, dest *PolicyContext) bool {
	var before, after PolicyDocument
	if json.Unmarshal([]byte(srcPolicy), &before) != nil || json.Unmarshal([]byte(destPolicy), &after) != nil {
		return false // the same under either name
	}
	for i, stmt := range before.Statement {
		if stmt.Effect == "Deny" && coversName(stmt, srcARN, src) && !coversName(after.Statement[i], destARN, dest) {
			return true
		}
	}
	return false
}

// coversName reports whether a Deny can apply to the table or view that ctx names,
// going by its Resource and its conditions on the namespace and the name.
func coversName(stmt Statement, resourceARN string, ctx *PolicyContext) bool {
	if !deniesResource(stmt.Resource, resourceARN) {
		return false
	}
	if _, usable := matchesConditions(stmt.Condition, ctx); !usable || stmt.splitCondition {
		return true // matchesDenyStatement applies it, too
	}
	for operator, values := range stmt.Condition {
		for key, value := range values {
			switch policy_engine.CanonicalConditionKey(key) {
			case "s3tables:namespace", "s3tables:tableName":
				if matched, _ := matchesConditionOperator(operator, map[string]interface{}{key: value}, ctx); !matched {
					return false
				}
			}
		}
	}
	return true
}

func checkPermission(operation, principal, owner, resourcePolicy, resourceARN string, ctx *PolicyContext) bool {
	if !withinActionBoundary(operation, ctx) {
		return false
	}

	// An explicit Deny in the resource policy vetoes owner and identity
	// grants as well as allows within the same document.
	if matchesDenyStatement(operation, principal, resourcePolicy, resourceARN, ctx) {
		return false
	}
	iamAllowed, iamDenied := identityPolicy(operation, resourceARN, ctx)
	if iamDenied {
		return false
	}

	// Owner always has permission.
	if isOwner(principal, owner, ctx) {
		return true
	}

	if iamAllowed || hasIdentityPermission(operation, ctx) {
		return true
	}

	// If no policy is provided, use default allow if enabled
	if resourcePolicy == "" {
		if ctx != nil && ctx.DefaultAllow {
			return true
		}
		return false
	}

	// Normalize operation to full IAM-style action name (e.g., "s3tables:CreateTableBucket")
	// if not already prefixed
	fullAction := operation
	if !strings.Contains(operation, ":") {
		fullAction = "s3tables:" + operation
	}

	// Parse and evaluate policy
	var policy PolicyDocument
	if err := json.Unmarshal([]byte(resourcePolicy), &policy); err != nil {
		return false
	}

	// Evaluate policy statements
	// Default is deny, so we need an explicit allow
	hasAllow := false

	for _, stmt := range policy.Statement {
		// Check if principal matches
		if !matchesCaller(stmt.Principal, principal, ctx) {
			continue
		}

		// Check if action matches (using normalized full action name)
		if !matchesAction(stmt.Action, fullAction) {
			continue
		}

		// Check if resource matches (if resourceARN specified and Resource field exists)
		if resourceARN != "" && !matchesResource(stmt.Resource, resourceARN) {
			continue
		}

		// A condition that cannot be evaluated never grants, nor does a null or
		// split one or a NotPrincipal, NotAction or NotResource stored before
		// validatePolicyDocument refused it.
		if stmt.Effect == "Allow" && (stmt.nullCondition || stmt.splitCondition ||
			stmt.NotPrincipal != nil || stmt.NotAction != nil || stmt.NotResource != nil) {
			continue
		}
		if matched, usable := matchesConditions(stmt.Condition, ctx); !usable || !matched {
			continue
		}

		// Statement matches - check effect
		switch stmt.Effect {
		case "Allow":
			hasAllow = true
		case "Deny":
			// Explicit deny always wins
			return false
		}
	}

	if hasAllow {
		return true
	}

	// If no statement matched, use default allow if enabled
	if ctx != nil && ctx.DefaultAllow {
		return true
	}

	return false
}

func hasIdentityPermission(operation string, ctx *PolicyContext) bool {
	if ctx == nil || len(ctx.IdentityActions) == 0 {
		return false
	}
	fullAction := operation
	if !strings.Contains(operation, ":") {
		fullAction = "s3tables:" + operation
	}
	if hasAdminActionFor(operation, ctx.IdentityActions) {
		return true
	}
	candidates := []string{operation, fullAction}
	if ctx.TableBucketName != "" {
		candidates = append(candidates, operation+":"+ctx.TableBucketName, fullAction+":"+ctx.TableBucketName)
	}
	for _, action := range ctx.IdentityActions {
		for _, candidate := range candidates {
			if action == candidate {
				return true
			}
			if strings.ContainsAny(action, "*?") && wildcard.MatchesWildcard(action, candidate) {
				return true
			}
		}
	}
	return false
}

// hasAdminAction reports whether the action list grants blanket admin access.
// Legacy static identities may use broad markers or s3 wildcards; s3:* is treated
// as s3tables:* so shared admin policies still permit table access.
func hasAdminAction[A ~string](actions []A) bool {
	for _, action := range actions {
		if action == "*" || action == s3_constants.ACTION_ADMIN || action == "s3:*" || action == "s3tables:*" {
			return true
		}
	}
	return false
}

// hasAdminActionFor reports whether the action list administers the
// operation's own service: the global admin markers always apply, while a
// service wildcard covers only that service — s3tables:* never reaches an
// s3vectors operation.
func hasAdminActionFor(operation string, actions []string) bool {
	if !strings.Contains(operation, ":") {
		operation = "s3tables:" + operation
	}
	serviceWildcard := operation[:strings.Index(operation, ":")] + ":*"
	for _, action := range actions {
		if action == "*" || action == s3_constants.ACTION_ADMIN || action == "s3:*" || action == serviceWildcard {
			return true
		}
	}
	return false
}

// matchesCaller matches a statement's Principal against the caller's scoped
// principal or, for policies written before issuer scoping, a bare subject
// that resolves to it under the deployment's single trusted issuer.
func matchesCaller(principalSpec interface{}, principal string, ctx *PolicyContext) bool {
	return matchCaller(principalSpec, principal, ctx, false)
}

// matchesDenyCaller is matchesCaller for deny evaluation: an ARN-scoped
// statement also reaches a caller stored under the ARN's trailing name, so a
// deny cannot be ducked through normalization the way an allow must not grant
// through it.
func matchesDenyCaller(principalSpec interface{}, principal string, ctx *PolicyContext) bool {
	return matchCaller(principalSpec, principal, ctx, true)
}

// namesCaller reports whether the principal element has an ARN or an account of the caller,
// by the rules for bucket policies, or for a Deny the bare name of the user.
func namesCaller(principalSpec interface{}, principal string, ctx *PolicyContext, forDeny bool) bool {
	if ctx == nil || len(ctx.CallerArns) == 0 {
		return false
	}
	// A pattern without an ARN is for names, and must not match all ARNs.
	names := slices.DeleteFunc(principalValues(principalSpec), func(name string) bool {
		return !strings.HasPrefix(name, "arn:") && strings.ContainsAny(name, "*?")
	})
	caller := &policy_engine.PolicyEvaluationArgs{
		Principal:     ctx.CallerArns[0],
		SessionOwners: ctx.CallerArns[1:],
		Accounts:      utils.AccountNames(ctx.CallerArns[0], DefaultAccountID, principal),
	}
	if !forDeny {
		return caller.NamedBy(policy_engine.PolicyEffectAllow, names)
	}
	return caller.NamedBy(policy_engine.PolicyEffectDeny, names) ||
		slices.ContainsFunc(ctx.CallerArns, func(arn string) bool {
			user := utils.ExtractUserNameFromPrincipal(arn)
			return user != "" && matchesPrincipal(principalSpec, user)
		})
}

func matchCaller(principalSpec interface{}, principal string, ctx *PolicyContext, forDeny bool) bool {
	// Unwrapped before matching: the matchers follow AWS keys themselves, so
	// calling them at every level is quadratic in the depth.
	if p, ok := principalSpec.(map[string]interface{}); ok {
		return matchCaller(p["AWS"], principal, ctx, forDeny)
	}
	if matchPrincipal(principalSpec, principal, forDeny) {
		return true
	}
	if namesCaller(principalSpec, principal, ctx, forDeny) {
		return true
	}
	switch p := principalSpec.(type) {
	case string:
		return matchesLegacyPrincipal(p, principal, ctx, forDeny)
	case []interface{}:
		for _, item := range p {
			if str, ok := item.(string); ok && matchesLegacyPrincipal(str, principal, ctx, forDeny) {
				return true
			}
		}
	}
	return false
}

// isOwner reports whether principal is the stored owner, in its current or its
// legacy form. Being in the owner's account is not enough.
func isOwner(principal, owner string, ctx *PolicyContext) bool {
	return principal == owner && (ctx == nil || ctx.isOwner == nil || ctx.isOwner(principal)) ||
		matchesLegacySubject(owner, principal, ctx)
}

// matchesLegacySubject reports whether a bare subject stored before issuer
// scoping belongs to the caller. Re-anchoring is only sound when exactly one
// OIDC issuer is configured: the stored subject is hashed under that issuer
// and compared to the caller's scoped principal. With multiple issuers a bare
// subject is ambiguous — matching it under the caller's own issuer would let
// a same-sub identity from any configured issuer claim it.
func matchesLegacySubject(legacy, principal string, ctx *PolicyContext) bool {
	return ctx != nil && len(ctx.TrustedIssuers) == 1 && canBeSubject(legacy, ctx) &&
		sts.ComputeParentUser(legacy, ctx.TrustedIssuers[0]) == principal
}

// canBeSubject reports whether a name without an issuer can be that of an OIDC subject.
func canBeSubject(legacy string, ctx *PolicyContext) bool {
	// The reserved accounts, ARN values, and already issuer-scoped ids are never
	// OIDC subjects — or, for strings that could be either a legacy subject or a
	// scoped id, resolving to scoped fails closed. A configured local account
	// id is excluded the same way once the caller supplies the predicate. Any
	// of them could otherwise be claimed by a token asserting that string as
	// sub — including the admin account or a victim's scoped id.
	return legacy != s3_constants.AccountAdminId && legacy != s3_constants.AccountAnonymousId &&
		!strings.HasPrefix(legacy, "arn:") && !sts.IsParentUserID(legacy) &&
		(ctx.IsLocalAccountID == nil || !ctx.IsLocalAccountID(legacy))
}

// IsLegacyOwner is matchesLegacySubject for the owners of buckets and objects in the S3 API.
func IsLegacyOwner(owner, principal string, ctx *PolicyContext) bool {
	return matchesLegacySubject(owner, principal, ctx)
}

// matchesLegacyPrincipal is matchesLegacySubject for a policy principal, which
// may also be a subject pattern: it matches the caller's subject only when that
// subject itself resolves to the principal. A Deny is for the subject of any issuer, as
// it may not be known which one is meant.
func matchesLegacyPrincipal(spec, principal string, ctx *PolicyContext, forDeny bool) bool {
	if matchesLegacySubject(spec, principal, ctx) {
		return true
	}
	if forDeny && ctx != nil && ctx.Subject != "" && canBeSubject(ctx.Subject, ctx) &&
		wildcard.MatchesWildcard(spec, ctx.Subject) {
		return true
	}
	return ctx != nil && strings.ContainsAny(spec, "*?") && !strings.HasPrefix(spec, "arn:") &&
		wildcard.MatchesWildcard(spec, ctx.Subject) && matchesLegacySubject(ctx.Subject, principal, ctx)
}

// matchesPrincipal checks if the principal matches the statement's principal
func matchesPrincipal(principalSpec interface{}, principal string) bool {
	return matchPrincipal(principalSpec, principal, false)
}

func matchPrincipal(principalSpec interface{}, principal string, forDeny bool) bool {
	if principalSpec == nil {
		return false
	}

	switch p := principalSpec.(type) {
	case string:
		return matchPrincipalString(p, principal, forDeny)
	case []interface{}:
		// Array of principals
		for _, item := range p {
			if str, ok := item.(string); ok && matchPrincipalString(str, principal, forDeny) {
				return true
			}
		}
	case map[string]interface{}:
		// AWS-style principal with service prefix, e.g., {"AWS": "arn:aws:iam::..."}
		// For S3 Tables, we primarily care about the AWS key
		if aws, ok := p["AWS"]; ok {
			return matchPrincipal(aws, principal, forDeny)
		}
	}

	return false
}

// matchPrincipalString reports whether a single principal spec matches the
// caller. An ARN-scoped statement reaches a caller recorded under the ARN's
// trailing name only for denies: normalization drops the ARN's account and
// path, so an allow matched that way could grant a same-named caller the
// statement never verified, while a deny must still land so it cannot be
// ducked through the same collapse.
func matchPrincipalString(spec, principal string, forDeny bool) bool {
	if spec == "*" || spec == principal {
		return true
	}
	if wildcard.MatchesWildcard(spec, principal) {
		return true
	}
	return forDeny && strings.HasPrefix(spec, "arn:") && !strings.HasPrefix(principal, "arn:") &&
		wildcard.MatchesWildcard(normalizePrincipalID(spec), principal)
}

// matchesAction checks if the action matches the statement's action
func matchesAction(actionSpec interface{}, action string) bool {
	if actionSpec == nil {
		return false
	}

	switch a := actionSpec.(type) {
	case string:
		// Direct match or wildcard
		return matchesActionPattern(a, action)
	case []interface{}:
		// Array of actions
		for _, item := range a {
			if str, ok := item.(string); ok {
				if matchesActionPattern(str, action) {
					return true
				}
			}
		}
	}

	return false
}

// matchesActionPattern checks if an action matches a pattern (supports wildcards)
// This uses the policy_engine.MatchesWildcard function for full wildcard support,
// including middle wildcards (e.g., "s3tables:Get*Table") for complete IAM compatibility.
// As in AWS, the service and the name of an action match in any case.
func matchesActionPattern(pattern, action string) bool {
	if pattern == "*" {
		return true
	}

	// Exact match
	if strings.EqualFold(pattern, action) {
		return true
	}

	// Wildcard match using policy engine's wildcard matcher
	// Supports both * (any sequence) and ? (single character) anywhere in the pattern
	return wildcard.MatchesWildcard(strings.ToLower(pattern), strings.ToLower(action))
}

// matchesConditions reports whether every condition holds for ctx, and
// whether the block can be evaluated at all: one unsupported operator, keyless
// operator or uncomparable value leaves it unusable, and the caller decides
// what that means for the statement's Effect. Every operator is checked
// before answering, so the verdict does not depend on map iteration order.
func matchesConditions(conditions map[string]map[string]interface{}, ctx *PolicyContext) (matched, usable bool) {
	if len(conditions) == 0 {
		return true, true
	}
	matched = true
	for operator, conditionValues := range conditions {
		ok, valid := matchesConditionOperator(operator, conditionValues, ctx)
		if !valid {
			return false, false
		}
		matched = matched && ok
	}
	return matched, true
}

func matchesConditionOperator(operator string, conditionValues map[string]interface{}, ctx *PolicyContext) (matched, usable bool) {
	base, ifExists := policy_engine.CutIfExists(operator)
	evaluator, err := policy_engine.GetConditionEvaluator(base)
	if err != nil {
		return false, false
	}
	// With no keys the loop below would hold for every request; a stored
	// keyless operator is unusable, so it never lets an Allow grant.
	if len(conditionValues) == 0 {
		return false, false
	}
	for _, value := range conditionValues {
		if !ConditionValue(operator, value) {
			return false, false
		}
	}
	if ctx == nil {
		return false, true
	}

	for key, value := range conditionValues {
		if ctx.anyRequestTags && requestTagKey(key) {
			continue
		}
		contextVals := getConditionContextValues(key, ctx)
		if ifExists && len(contextVals) == 0 {
			continue
		}
		if !evaluator.Evaluate(value, contextVals) {
			return false, true
		}
	}
	return true, true
}

// requestTagKey reports whether the value of key comes from the tags in a request.
func requestTagKey(key string) bool {
	key = policy_engine.CanonicalConditionKey(key)
	return key == "aws:TagKeys" || strings.HasPrefix(key, "aws:RequestTag/")
}

// tableConditionKey reports whether getConditionContextValues supplies key.
func tableConditionKey(key string) bool {
	key = policy_engine.CanonicalConditionKey(key)
	switch key {
	case "s3tables:namespace", "s3tables:tableName", "s3tables:tableBucketName",
		"s3tables:SSEAlgorithm", "s3tables:KMSKeyArn", "s3tables:StorageClass", "aws:TagKeys":
		return true
	}
	for _, prefix := range []string{"aws:RequestTag/", "aws:ResourceTag/", "s3tables:TableBucketTag/", "s3vectors:VectorBucketTag/"} {
		if tagKey, ok := strings.CutPrefix(key, prefix); ok {
			return tagKey != ""
		}
	}
	return false
}

// IAMConditions returns the values of the condition keys that an IAM policy can have on the
// resource and on the tags in the request. The tags of the bucket are under the key of the
// service, s3tables or s3vectors, and its other keys are for s3tables only.
func (ctx *PolicyContext) IAMConditions(service string) map[string][]string {
	conditions := make(map[string][]string)
	if ctx == nil {
		return conditions
	}
	for key, value := range ctx.ResourceTags {
		conditions["aws:ResourceTag/"+key] = []string{value}
	}
	bucketTagKey := "s3vectors:VectorBucketTag/"
	if service == "s3tables" {
		bucketTagKey = "s3tables:TableBucketTag/"
		for key, value := range map[string]string{
			"s3tables:namespace":       ctx.Namespace,
			"s3tables:tableName":       ctx.TableName,
			"s3tables:tableBucketName": ctx.TableBucketName,
			"s3tables:SSEAlgorithm":    ctx.SSEAlgorithm,
			"s3tables:KMSKeyArn":       ctx.KMSKeyArn,
			"s3tables:StorageClass":    ctx.StorageClass,
		} {
			if value != "" {
				conditions[key] = []string{value}
			}
		}
	}
	for key, value := range ctx.TableBucketTags {
		conditions[bucketTagKey+key] = []string{value}
	}
	for key, value := range ctx.RequestTags {
		conditions["aws:RequestTag/"+key] = []string{value}
	}
	if len(ctx.TagKeys) > 0 {
		conditions["aws:TagKeys"] = ctx.TagKeys
	}
	return conditions
}

func getConditionContextValues(key string, ctx *PolicyContext) []string {
	key = policy_engine.CanonicalConditionKey(key)
	switch key {
	case "s3tables:namespace":
		return valueIfSet(ctx.Namespace)
	case "s3tables:tableName":
		return valueIfSet(ctx.TableName)
	case "s3tables:tableBucketName":
		return valueIfSet(ctx.TableBucketName)
	case "s3tables:SSEAlgorithm":
		return valueIfSet(ctx.SSEAlgorithm)
	case "s3tables:KMSKeyArn":
		return valueIfSet(ctx.KMSKeyArn)
	case "s3tables:StorageClass":
		return valueIfSet(ctx.StorageClass)
	case "aws:TagKeys":
		return ctx.TagKeys
	}
	if strings.HasPrefix(key, "aws:RequestTag/") {
		tagKey := strings.TrimPrefix(key, "aws:RequestTag/")
		if val, ok := ctx.RequestTags[tagKey]; ok {
			return []string{val}
		}
	}
	if strings.HasPrefix(key, "aws:ResourceTag/") {
		tagKey := strings.TrimPrefix(key, "aws:ResourceTag/")
		if val, ok := ctx.ResourceTags[tagKey]; ok {
			return []string{val}
		}
	}
	tagKey, ok := strings.CutPrefix(key, "s3tables:TableBucketTag/")
	if !ok {
		tagKey, ok = strings.CutPrefix(key, "s3vectors:VectorBucketTag/")
	}
	if ok {
		if val, found := ctx.TableBucketTags[tagKey]; found {
			return []string{val}
		}
	}
	return nil
}

// valueIfSet returns no value for an empty one: the request has no such key then.
func valueIfSet(value string) []string {
	if value == "" {
		return nil
	}
	return []string{value}
}

// matchesResource checks if the resource ARN matches the statement's resource specification
// Returns true if resource matches or if Resource is not specified (implicit match)
func matchesResource(resourceSpec interface{}, resourceARN string) bool {
	// If no Resource is specified, match all resources (implicit *)
	if resourceSpec == nil {
		return true
	}

	switch r := resourceSpec.(type) {
	case string:
		// Direct match or wildcard
		return matchesResourcePattern(r, resourceARN)
	case []interface{}:
		// Array of resources - match if any matches
		for _, item := range r {
			if str, ok := item.(string); ok {
				if matchesResourcePattern(str, resourceARN) {
					return true
				}
			}
		}
	}

	return false
}

// deniesResource is matchesResource for a Deny, which also applies to what it names without an ARN.
func deniesResource(resourceSpec interface{}, resourceARN string) bool {
	return matchesResource(resourceSpec, resourceARN) || slices.ContainsFunc(statementActions(resourceSpec), func(resource string) bool {
		return policy_engine.NamesResource(resource, resourceARN, func(pattern, name string) bool {
			return wildcard.MatchesWildcard(pattern, name) || wildcard.MatchesWildcard("bucket/"+pattern, name)
		})
	})
}

// matchesResourcePattern checks if a resource ARN matches a pattern (supports wildcards)
func matchesResourcePattern(pattern, resourceARN string) bool {
	if pattern == "*" {
		return true
	}

	// Exact match
	if pattern == resourceARN {
		return true
	}

	// Wildcard match using policy engine's wildcard matcher
	return wildcard.MatchesWildcard(pattern, resourceARN)
}

// AuthError represents an authorization error
type AuthError struct {
	Operation string
	Principal string
	Message   string
}

func (e *AuthError) Error() string {
	return "unauthorized: " + e.Principal + " is not permitted to perform " + e.Operation + ": " + e.Message
}

// NewAuthError creates a new authorization error
func NewAuthError(operation, principal, message string) *AuthError {
	return &AuthError{
		Operation: operation,
		Principal: principal,
		Message:   message,
	}
}
