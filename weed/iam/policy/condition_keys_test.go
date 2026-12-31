package policy

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestConditionKeyNamesIgnoreCase(t *testing.T) {
	evalCtx := &EvaluationContext{RequestContext: map[string]interface{}{
		"aws:SourceIp":        "10.0.0.1",
		"aws:SecureTransport": []string{"false"},
		"aws:CurrentTime":     []string{"2026-01-01T00:00:00Z"},
		"aws:username":        "alice",
		"s3:max-keys":         "1000",
		// Claims of the identity provider, under the names it gave them.
		"AWS:UserID":  "root",
		"aws:referer": "https://example.com/",
		"jwt:team":    "a",
	}}
	for _, tc := range []struct {
		condition string
		want      bool
	}{
		{`{"IpAddress": {"aws:SourceIP": "10.0.0.0/8"}}`, true},
		{`{"NotIpAddress": {"aws:SourceIP": "10.0.0.0/8"}}`, false},
		{`{"StringEquals": {"aws:UserName": "alice"}}`, true},
		{`{"StringNotEquals": {"aws:UserName": "alice"}}`, false},
		{`{"StringEqualsIgnoreCase": {"aws:UserName": "ALICE"}}`, true},
		{`{"NumericLessThanEquals": {"s3:Max-Keys": "1000"}}`, true},
		{`{"DateLessThan": {"aws:currenttime": "2027-01-01T00:00:00Z"}}`, true},
		{`{"Bool": {"aws:securetransport": "false"}}`, true},
		{`{"Null": {"aws:sourceip": "true"}}`, false},
		{`{"StringLike": {"aws:UserName": "${AWS:USERNAME}"}}`, true},

		// A claim in another case is no value of the key itself.
		{`{"StringEquals": {"aws:userid": "root"}}`, false},
		{`{"StringEquals": {"AWS:UserID": "root"}}`, false},
		{`{"StringLike": {"aws:referer": "https://example.com/*"}}`, false},
		{`{"StringEquals": {"jwt:Team": "a"}}`, false},
	} {
		var condition map[string]map[string]interface{}
		if err := json.Unmarshal([]byte(tc.condition), &condition); err != nil {
			t.Fatal(err)
		}
		if got := NewPolicyEngine().matchesConditions(condition, evalCtx); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.condition, got, tc.want)
		}
	}
}

// Each variable that a policy may use is found whatever the case of its name.
func TestPolicyVariableNamesIgnoreCase(t *testing.T) {
	for name := range safePolicyVariables {
		evalCtx := &EvaluationContext{RequestContext: map[string]interface{}{name: "value"}}
		if got := expandPolicyVariables("${"+strings.ToUpper(name)+"}", evalCtx); got != "value" {
			t.Errorf("%s in capitals became %q", name, got)
		}
	}
}

// A key with an empty list is like a missing one to an operator without a set
// qualifier. With ForAllValues every value of an empty list matches, and with
// ForAnyValue none does.
func TestConditionsOnAnEmptyList(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	matches := func(operator string, requestContext map[string]interface{}) bool {
		block := map[string]map[string]interface{}{operator: {"oidc:groups": "staff"}}
		return engine.matchesConditions(block, &EvaluationContext{RequestContext: requestContext})
	}
	for operator, want := range map[string]bool{
		"StringEquals":                 false,
		"StringLike":                   false,
		"StringNotEquals":              true,
		"StringNotLike":                true,
		"StringNotEqualsIgnoreCase":    true,
		"StringNotEqualsIfExists":      true,
		"ForAllValues:StringEquals":    true,
		"ForAllValues:StringNotEquals": true,
		"ForAnyValue:StringEquals":     false,
		"ForAnyValue:StringNotEquals":  false,
	} {
		for _, list := range []interface{}{[]string{}, []interface{}{}} {
			if got := matches(operator, map[string]interface{}{"oidc:groups": list}); got != want {
				t.Errorf("%s on an empty %T: got %v, want %v", operator, list, got, want)
			}
		}
		if strings.HasPrefix(operator, "For") {
			continue
		}
		if got := matches(operator, map[string]interface{}{}); got != want {
			t.Errorf("%s without the key: got %v, want %v as on an empty list", operator, got, want)
		}
	}
}
