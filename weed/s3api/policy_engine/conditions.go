package policy_engine

import (
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
)

// ConditionEvaluator evaluates policy conditions
type ConditionEvaluator interface {
	Evaluate(conditionValue interface{}, contextValues []string) bool
}

// StringEqualsEvaluator evaluates StringEquals conditions
type StringEqualsEvaluator struct{}

func (e *StringEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		for _, contextValue := range contextValues {
			if expected == contextValue {
				return true
			}
		}
	}
	return false
}

// StringNotEqualsEvaluator evaluates StringNotEquals conditions
type StringNotEqualsEvaluator struct{}

func (e *StringNotEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		for _, contextValue := range contextValues {
			if expected == contextValue {
				return false
			}
		}
	}
	return true
}

// StringLikeEvaluator evaluates StringLike conditions (supports wildcards)
type StringLikeEvaluator struct{}

func (e *StringLikeEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	for _, contextValue := range contextValues {
		if matchesLikePattern(conditionValue, contextValue) {
			return true
		}
	}
	return false
}

// likePatterns holds *Like condition values with their policy variables still
// unexpanded, so the expanded text is matched literally.
type likePatterns struct {
	patterns   []string
	expand     func(string) string
	ignoreCase bool
}

func matchesLikePattern(conditionValue interface{}, contextValue string) bool {
	if lp, ok := conditionValue.(likePatterns); ok {
		for _, pattern := range lp.patterns {
			if wildcard.MatchesExpandedWildcard(pattern, PolicyVariableRegex, lp.expand, contextValue, lp.ignoreCase) {
				return true
			}
		}
		return false
	}
	for _, pattern := range normalizeToStringSlice(conditionValue) {
		if wildcard.MatchesWildcard(pattern, contextValue) {
			return true
		}
	}
	return false
}

// StringNotLikeEvaluator evaluates StringNotLike conditions
type StringNotLikeEvaluator struct{}

func (e *StringNotLikeEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	for _, contextValue := range contextValues {
		if matchesLikePattern(conditionValue, contextValue) {
			return false
		}
	}
	return true
}

// StringEqualsIgnoreCaseEvaluator evaluates StringEqualsIgnoreCase conditions
type StringEqualsIgnoreCaseEvaluator struct{}

func (e *StringEqualsIgnoreCaseEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		for _, contextValue := range contextValues {
			if strings.EqualFold(expected, contextValue) {
				return true
			}
		}
	}
	return false
}

// StringNotEqualsIgnoreCaseEvaluator evaluates StringNotEqualsIgnoreCase conditions
type StringNotEqualsIgnoreCaseEvaluator struct{}

func (e *StringNotEqualsIgnoreCaseEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		for _, contextValue := range contextValues {
			if strings.EqualFold(expected, contextValue) {
				return false
			}
		}
	}
	return true
}

// NumericEqualsEvaluator evaluates NumericEquals conditions
type NumericEqualsEvaluator struct{}

func (e *NumericEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedFloat, err := strconv.ParseFloat(expected, 64)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextFloat, err := strconv.ParseFloat(contextValue, 64)
			if err != nil {
				continue
			}
			if expectedFloat == contextFloat {
				return true
			}
		}
	}
	return false
}

// NumericNotEqualsEvaluator evaluates NumericNotEquals conditions
type NumericNotEqualsEvaluator struct{}

func (e *NumericNotEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedFloat, err := strconv.ParseFloat(expected, 64)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextFloat, err := strconv.ParseFloat(contextValue, 64)
			if err != nil {
				continue
			}
			if expectedFloat == contextFloat {
				return false
			}
		}
	}
	return true
}

// NumericLessThanEvaluator evaluates NumericLessThan conditions
type NumericLessThanEvaluator struct{}

func (e *NumericLessThanEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedFloat, err := strconv.ParseFloat(expected, 64)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextFloat, err := strconv.ParseFloat(contextValue, 64)
			if err != nil {
				continue
			}
			if contextFloat < expectedFloat {
				return true
			}
		}
	}
	return false
}

// NumericLessThanEqualsEvaluator evaluates NumericLessThanEquals conditions
type NumericLessThanEqualsEvaluator struct{}

func (e *NumericLessThanEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedFloat, err := strconv.ParseFloat(expected, 64)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextFloat, err := strconv.ParseFloat(contextValue, 64)
			if err != nil {
				continue
			}
			if contextFloat <= expectedFloat {
				return true
			}
		}
	}
	return false
}

// NumericGreaterThanEvaluator evaluates NumericGreaterThan conditions
type NumericGreaterThanEvaluator struct{}

func (e *NumericGreaterThanEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedFloat, err := strconv.ParseFloat(expected, 64)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextFloat, err := strconv.ParseFloat(contextValue, 64)
			if err != nil {
				continue
			}
			if contextFloat > expectedFloat {
				return true
			}
		}
	}
	return false
}

// NumericGreaterThanEqualsEvaluator evaluates NumericGreaterThanEquals conditions
type NumericGreaterThanEqualsEvaluator struct{}

func (e *NumericGreaterThanEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedFloat, err := strconv.ParseFloat(expected, 64)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextFloat, err := strconv.ParseFloat(contextValue, 64)
			if err != nil {
				continue
			}
			if contextFloat >= expectedFloat {
				return true
			}
		}
	}
	return false
}

// DateEqualsEvaluator evaluates DateEquals conditions
type DateEqualsEvaluator struct{}

func (e *DateEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedTime, err := time.Parse(time.RFC3339, expected)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextTime, err := time.Parse(time.RFC3339, contextValue)
			if err != nil {
				continue
			}
			if expectedTime.Equal(contextTime) {
				return true
			}
		}
	}
	return false
}

// DateNotEqualsEvaluator evaluates DateNotEquals conditions
type DateNotEqualsEvaluator struct{}

func (e *DateNotEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedTime, err := time.Parse(time.RFC3339, expected)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextTime, err := time.Parse(time.RFC3339, contextValue)
			if err != nil {
				continue
			}
			if expectedTime.Equal(contextTime) {
				return false
			}
		}
	}
	return true
}

// DateLessThanEvaluator evaluates DateLessThan conditions
type DateLessThanEvaluator struct{}

func (e *DateLessThanEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedTime, err := time.Parse(time.RFC3339, expected)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextTime, err := time.Parse(time.RFC3339, contextValue)
			if err != nil {
				continue
			}
			if contextTime.Before(expectedTime) {
				return true
			}
		}
	}
	return false
}

// DateLessThanEqualsEvaluator evaluates DateLessThanEquals conditions
type DateLessThanEqualsEvaluator struct{}

func (e *DateLessThanEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedTime, err := time.Parse(time.RFC3339, expected)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextTime, err := time.Parse(time.RFC3339, contextValue)
			if err != nil {
				continue
			}
			if contextTime.Before(expectedTime) || contextTime.Equal(expectedTime) {
				return true
			}
		}
	}
	return false
}

// DateGreaterThanEvaluator evaluates DateGreaterThan conditions
type DateGreaterThanEvaluator struct{}

func (e *DateGreaterThanEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedTime, err := time.Parse(time.RFC3339, expected)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextTime, err := time.Parse(time.RFC3339, contextValue)
			if err != nil {
				continue
			}
			if contextTime.After(expectedTime) {
				return true
			}
		}
	}
	return false
}

// DateGreaterThanEqualsEvaluator evaluates DateGreaterThanEquals conditions
type DateGreaterThanEqualsEvaluator struct{}

func (e *DateGreaterThanEqualsEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedTime, err := time.Parse(time.RFC3339, expected)
		if err != nil {
			continue
		}
		for _, contextValue := range contextValues {
			contextTime, err := time.Parse(time.RFC3339, contextValue)
			if err != nil {
				continue
			}
			if contextTime.After(expectedTime) || contextTime.Equal(expectedTime) {
				return true
			}
		}
	}
	return false
}

// BoolEvaluator evaluates Bool conditions
type BoolEvaluator struct{}

func (e *BoolEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		for _, contextValue := range contextValues {
			if strings.ToLower(expected) == strings.ToLower(contextValue) {
				return true
			}
		}
	}
	return false
}

// IpAddressEvaluator evaluates IpAddress conditions
type IpAddressEvaluator struct{}

func (e *IpAddressEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		_, expectedNet, err := net.ParseCIDR(expected)
		if err != nil {
			// Try parsing as single IP
			expectedIP := net.ParseIP(expected)
			if expectedIP == nil {
				glog.V(3).Infof("Failed to parse expected IP address: %s", expected)
				continue
			}
			for _, contextValue := range contextValues {
				contextIP := net.ParseIP(contextValue)
				if contextIP == nil {
					glog.V(3).Infof("Failed to parse IP address: %s", contextValue)
					continue
				}
				if contextIP.Equal(expectedIP) {
					return true
				}
			}
		} else {
			// CIDR network
			for _, contextValue := range contextValues {
				contextIP := net.ParseIP(contextValue)
				if contextIP == nil {
					glog.V(3).Infof("Failed to parse IP address: %s", contextValue)
					continue
				}
				if expectedNet.Contains(contextIP) {
					return true
				}
			}
		}
	}
	return false
}

// NotIpAddressEvaluator evaluates NotIpAddress conditions
type NotIpAddressEvaluator struct{}

func (e *NotIpAddressEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		_, expectedNet, err := net.ParseCIDR(expected)
		if err != nil {
			// Try parsing as single IP
			expectedIP := net.ParseIP(expected)
			if expectedIP == nil {
				glog.V(3).Infof("Failed to parse expected IP address: %s", expected)
				continue
			}
			for _, contextValue := range contextValues {
				contextIP := net.ParseIP(contextValue)
				if contextIP == nil {
					glog.V(3).Infof("Failed to parse IP address: %s", contextValue)
					continue
				}
				if contextIP.Equal(expectedIP) {
					return false
				}
			}
		} else {
			// CIDR network
			for _, contextValue := range contextValues {
				contextIP := net.ParseIP(contextValue)
				if contextIP == nil {
					glog.V(3).Infof("Failed to parse IP address: %s", contextValue)
					continue
				}
				if expectedNet.Contains(contextIP) {
					return false
				}
			}
		}
	}
	return true
}

// MatchArn compares an ARN with a pattern the way AWS does for ArnLike and
// ArnEquals: each of the six components by itself, so that no wildcard reaches
// into the next one. matches compares one component. A pattern that has fewer,
// such as "*", is compared as a whole. Only the pattern holds policy variables.
func MatchArn(pattern, arn string, matches func(pattern, value string) bool) bool {
	patterns, isArn := splitArn(pattern)
	if !isArn {
		return matches(pattern, arn)
	}
	values := strings.SplitN(arn, ":", 6)
	if len(values) != 6 {
		return false
	}
	for i := range patterns {
		if !matches(patterns[i], values[i]) {
			return false
		}
	}
	return true
}

// splitArn splits an ARN at its first five colons, leaving out those of policy
// variables such as ${aws:PrincipalAccount}.
func splitArn(arn string) (components [6]string, ok bool) {
	n, start, inVariable := 0, 0, false
	for i := 0; i < len(arn) && n < 5; i++ {
		switch {
		case strings.HasPrefix(arn[i:], "${"):
			inVariable = true
		case arn[i] == '}':
			inVariable = false
		case arn[i] == ':' && !inVariable:
			components[n] = arn[start:i]
			n, start = n+1, i+1
		}
	}
	components[n] = arn[start:]
	return components, n == 5
}

func matchesArnPattern(conditionValue interface{}, arn string) bool {
	if lp, ok := conditionValue.(likePatterns); ok {
		return slices.ContainsFunc(lp.patterns, func(pattern string) bool {
			return MatchArn(pattern, arn, func(pattern, value string) bool {
				return wildcard.MatchesExpandedWildcard(pattern, PolicyVariableRegex, lp.expand, value, false)
			})
		})
	}
	return slices.ContainsFunc(normalizeToStringSlice(conditionValue), func(pattern string) bool {
		return MatchArn(pattern, arn, wildcard.MatchesWildcard)
	})
}

// ArnLikeEvaluator evaluates ArnLike and ArnEquals, which AWS defines alike.
type ArnLikeEvaluator struct{}

func (e *ArnLikeEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	return slices.ContainsFunc(contextValues, func(arn string) bool { return matchesArnPattern(conditionValue, arn) })
}

// ArnNotLikeEvaluator evaluates ArnNotLike and ArnNotEquals.
type ArnNotLikeEvaluator struct{}

func (e *ArnNotLikeEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	return !slices.ContainsFunc(contextValues, func(arn string) bool { return matchesArnPattern(conditionValue, arn) })
}

// NullEvaluator evaluates Null conditions
type NullEvaluator struct{}

func (e *NullEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	expectedValues := normalizeToStringSlice(conditionValue)
	for _, expected := range expectedValues {
		expectedBool := strings.ToLower(expected) == "true"
		contextExists := len(contextValues) > 0
		if expectedBool && !contextExists {
			return true // Key should be null and it is
		}
		if !expectedBool && contextExists {
			return true // Key should not be null and it isn't
		}
	}
	return false
}

// forAllValuesEvaluator matches when every request value satisfies the base
// operator on its own, and so also when the request carries no value.
type forAllValuesEvaluator struct {
	base ConditionEvaluator
}

func (e *forAllValuesEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	for _, v := range contextValues {
		if !e.base.Evaluate(conditionValue, []string{v}) {
			return false
		}
	}
	return true
}

// forAnyValueEvaluator matches when at least one request value satisfies the
// base operator on its own. Checking values one at a time keeps a negated
// base such as StringNotEquals from meaning "none of them".
type forAnyValueEvaluator struct {
	base ConditionEvaluator
}

func (e *forAnyValueEvaluator) Evaluate(conditionValue interface{}, contextValues []string) bool {
	for _, v := range contextValues {
		if e.base.Evaluate(conditionValue, []string{v}) {
			return true
		}
	}
	return false
}

// CutIfExists splits an operator such as StringEqualsIfExists into the operator
// it extends and whether a condition key missing from the request matches. AWS
// allows the suffix on every operator but Null.
func CutIfExists(operator string) (base string, ifExists bool) {
	base, ifExists = strings.CutSuffix(operator, "IfExists")
	if strings.HasSuffix(base, "Null") {
		return operator, false
	}
	return base, ifExists
}

// GetConditionEvaluator returns the appropriate evaluator for a condition
// operator, including the ForAllValues: and ForAnyValue: set qualifiers.
func GetConditionEvaluator(operator string) (ConditionEvaluator, error) {
	if base, ok := strings.CutPrefix(operator, "ForAllValues:"); ok {
		evaluator, err := baseConditionEvaluator(base)
		if err != nil {
			return nil, err
		}
		return &forAllValuesEvaluator{base: evaluator}, nil
	}
	if base, ok := strings.CutPrefix(operator, "ForAnyValue:"); ok {
		evaluator, err := baseConditionEvaluator(base)
		if err != nil {
			return nil, err
		}
		return &forAnyValueEvaluator{base: evaluator}, nil
	}
	return baseConditionEvaluator(operator)
}

func baseConditionEvaluator(operator string) (ConditionEvaluator, error) {
	switch operator {
	case "StringEquals":
		return &StringEqualsEvaluator{}, nil
	case "StringNotEquals":
		return &StringNotEqualsEvaluator{}, nil
	case "StringLike":
		return &StringLikeEvaluator{}, nil
	case "StringNotLike":
		return &StringNotLikeEvaluator{}, nil
	case "StringEqualsIgnoreCase":
		return &StringEqualsIgnoreCaseEvaluator{}, nil
	case "StringNotEqualsIgnoreCase":
		return &StringNotEqualsIgnoreCaseEvaluator{}, nil
	case "NumericEquals":
		return &NumericEqualsEvaluator{}, nil
	case "NumericNotEquals":
		return &NumericNotEqualsEvaluator{}, nil
	case "NumericLessThan":
		return &NumericLessThanEvaluator{}, nil
	case "NumericLessThanEquals":
		return &NumericLessThanEqualsEvaluator{}, nil
	case "NumericGreaterThan":
		return &NumericGreaterThanEvaluator{}, nil
	case "NumericGreaterThanEquals":
		return &NumericGreaterThanEqualsEvaluator{}, nil
	case "DateEquals":
		return &DateEqualsEvaluator{}, nil
	case "DateNotEquals":
		return &DateNotEqualsEvaluator{}, nil
	case "DateLessThan":
		return &DateLessThanEvaluator{}, nil
	case "DateLessThanEquals":
		return &DateLessThanEqualsEvaluator{}, nil
	case "DateGreaterThan":
		return &DateGreaterThanEvaluator{}, nil
	case "DateGreaterThanEquals":
		return &DateGreaterThanEqualsEvaluator{}, nil
	case "Bool":
		return &BoolEvaluator{}, nil
	case "IpAddress":
		return &IpAddressEvaluator{}, nil
	case "NotIpAddress":
		return &NotIpAddressEvaluator{}, nil
	case "ArnEquals", "ArnLike":
		return &ArnLikeEvaluator{}, nil
	case "ArnNotEquals", "ArnNotLike":
		return &ArnNotLikeEvaluator{}, nil
	case "Null":
		return &NullEvaluator{}, nil
	default:
		return nil, fmt.Errorf("unsupported condition operator: %s", operator)
	}
}

// likeIgnoringCase names the operators that the two without a counterpart in AWS extend.
var likeIgnoringCase = strings.NewReplacer("StringLikeIgnoreCase", "StringLike", "StringNotLikeIgnoreCase", "StringNotLike")

// CheckOperator returns an error for a condition operator that statements are not
// evaluated with. IAM policies have two that GetConditionEvaluator refuses in others.
func CheckOperator(name string) error {
	_, _, _, err := statementOperator(name)
	return err
}

func statementOperator(name string) (evaluator ConditionEvaluator, operator string, ifExists bool, err error) {
	operator, ifExists = CutIfExists(name)
	base := operator
	if !ifExists {
		base = likeIgnoringCase.Replace(operator)
	}
	if evaluator, err = GetConditionEvaluator(base); err != nil {
		err = fmt.Errorf("unsupported condition operator %q", name)
	}
	return evaluator, operator, ifExists, err
}

// ExistingObjectTagPrefix is the prefix for S3 policy condition keys
const ExistingObjectTagPrefix = "s3:ExistingObjectTag/"

// RequestObjectTagPrefix is the prefix for condition keys on the tags a
// request sets through the X-Amz-Tagging header.
const RequestObjectTagPrefix = "s3:RequestObjectTag/"

// RequestObjectTagKeys is the multi-valued condition key listing the keys of
// the tags a request sets through the X-Amz-Tagging header.
const RequestObjectTagKeys = "s3:RequestObjectTagKeys"

// getConditionContextValue resolves the value(s) for a condition key.
// For s3:ExistingObjectTag/<key> conditions, it looks up the tag in objectEntry.
// For other condition keys, it looks up the value in contextValues.
func getConditionContextValue(key string, contextValues map[string][]string, objectEntry map[string][]byte) []string {
	if strings.HasPrefix(key, ExistingObjectTagPrefix) {
		tagKey := key[len(ExistingObjectTagPrefix):]
		if tagKey == "" {
			return []string{} // Invalid: empty tag key
		}
		metadataKey := s3_constants.AmzObjectTaggingPrefix + tagKey
		if objectEntry != nil {
			if tagValue, exists := objectEntry[metadataKey]; exists {
				return []string{string(tagValue)}
			}
		}
		return []string{}
	}

	if vals, exists := contextValues[key]; exists {
		return vals
	}
	return []string{}
}

// PrincipalArnKey has the ARN of the caller. A session has more than one: its own, and
// those of the role or the user that it was issued for.
const PrincipalArnKey = "aws:PrincipalArn"

// SatisfiedByNames reports whether a condition holds for a caller with these names. One
// that the operator matches is enough, so a negated operator has to hold for each.
func SatisfiedByNames(operator string, names []string, satisfies func(name string) bool) bool {
	negated := strings.Contains(operator, "Not")
	for _, name := range names {
		if satisfies(name) != negated {
			return !negated
		}
	}
	return negated
}

// EvaluateConditions evaluates all conditions in a policy statement that allows
// objectEntry is the object's metadata from entry.Extended (can be nil)
// claims are JWT claims for jwt:* policy variables (can be nil)
func EvaluateConditions(conditions PolicyConditions, contextValues map[string][]string, objectEntry map[string][]byte, claims map[string]interface{}) bool {
	return evaluateConditions(conditions, contextValues, objectEntry, claims, nil, PolicyEffectAllow)
}

// evaluateConditions supplements positive string grant conditions in explicit denies with the original complete list.
// Select values per operator so whitespace or escapes cannot change negative conditions on the same key.
func evaluateConditions(conditions PolicyConditions, contextValues map[string][]string, objectEntry map[string][]byte, claims map[string]interface{}, originalGrants map[string][]string, effect PolicyEffect) bool {
	if len(conditions) == 0 {
		return true // No conditions means always true
	}

	for name, conditionMap := range conditions {
		conditionEvaluator, operator, ifExists, err := statementOperator(name)
		if err != nil {
			glog.Warningf("%s statement: %v", effect, err)
			if effect == PolicyEffectDeny {
				continue // the other conditions decide
			}
			return false
		}

		for key, value := range conditionMap {
			key = CanonicalConditionKey(key)
			policyValues, usable := SuppliedValues(operator, value.Strings(), policyVariableLookup(contextValues, claims), effect == PolicyEffectDeny)
			if !usable {
				return false
			}
			contextVals := getConditionContextValue(key, contextValues, objectEntry)
			// The tags of an object are not missing before they are read.
			if ifExists && len(contextVals) == 0 && (objectEntry != nil || !strings.HasPrefix(key, ExistingObjectTagPrefix)) {
				continue
			}
			if original := originalGrants[key]; len(original) != 0 && IsGrantConditionKey(key) {
				// Extra values can only make ForAllValues fail, so it keeps the canonical list.
				switch strings.TrimPrefix(operator, "ForAnyValue:") {
				case "StringEquals", "StringEqualsIgnoreCase", "StringLike", "StringLikeIgnoreCase", "ArnEquals", "ArnLike":
					contextVals = append(append([]string(nil), contextVals...), original...)
				}
			}

			// Substitute variables in expected values
			expectedValues := policyValues
			if IsGrantConditionKey(key) {
				expectedValues = WithCanonicalGrants(expectedValues)
			}
			ignoreCase := strings.HasSuffix(operator, "LikeIgnoreCase")
			like := ignoreCase || strings.HasSuffix(operator, "Like") || strings.Contains(operator, "Arn")
			if key == CopySourceKey {
				expectedValues = CopySourcePatterns(operator, expectedValues, contextValues[CopySourceVersionKey], func(v string) string {
					return SubstituteVariables(v, contextValues, claims)
				})
			}
			evaluate := func(expectedValues, contextVals []string) bool {
				if like {
					return conditionEvaluator.Evaluate(likePatterns{patterns: expectedValues, ignoreCase: ignoreCase, expand: policyVariableLookup(contextValues, claims)}, contextVals)
				}
				substitutedValues := make([]string, len(expectedValues))
				for i, v := range expectedValues {
					substitutedValues[i] = SubstituteVariables(v, contextValues, claims)
				}
				return conditionEvaluator.Evaluate(substitutedValues, contextVals)
			}

			var satisfied bool
			if key == PrincipalArnKey && len(contextVals) > 1 {
				satisfied = SatisfiedByNames(operator, contextVals, func(name string) bool {
					return evaluate(expectedValues, []string{name})
				})
			} else {
				satisfied = evaluate(expectedValues, contextVals)
			}
			if sent := contextValues[CopySourceHeaderKey]; key == CopySourceKey && len(sent) != 0 && ComparesCopySourceHeader(operator, effect == PolicyEffectDeny, satisfied) {
				satisfied = evaluate(policyValues, sent)
			}
			if !satisfied {
				return false // If any condition fails, the whole condition block fails
			}
		}
	}

	return true
}
