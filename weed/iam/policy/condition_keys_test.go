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

// A key that is missing, null or an empty list matches IfExists and
// ForAllValues, never ForAnyValue, and without any of them only a negated operator.
func TestConditionsOnAKeyWithoutValues(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	for base, expected := range map[string]interface{}{
		"StringEquals":              "staff",
		"StringNotEquals":           "staff",
		"StringLike":                "staff*",
		"StringNotLike":             "staff*",
		"StringEqualsIgnoreCase":    "staff",
		"StringNotEqualsIgnoreCase": "staff",
		"NumericEquals":             "1",
		"NumericNotEquals":          "1",
		"NumericLessThan":           "1",
		"NumericGreaterThanEquals":  "1",
		"DateEquals":                "2026-01-01T00:00:00Z",
		"DateNotEquals":             "2026-01-01T00:00:00Z",
		"DateLessThan":              "2026-01-01T00:00:00Z",
		"Bool":                      "true",
		"IpAddress":                 "10.0.0.0/8",
		"NotIpAddress":              "10.0.0.0/8",
		"ArnEquals":                 "arn:aws:iam::*:user/eve",
		"ArnNotEquals":              "arn:aws:iam::*:user/eve",
	} {
		for operator, want := range map[string]bool{
			base:                               strings.Contains(base, "Not"),
			base + "IfExists":                  true,
			"ForAnyValue:" + base + "IfExists": true,
			"ForAllValues:" + base:             true,
			"ForAnyValue:" + base:              false,
			"ForAllValues:Unknown" + base:      false,
			"ForAnyValue:" + base + "Unknown":  false,
		} {
			for name, requestContext := range map[string]map[string]interface{}{
				"missing":        {},
				"null":           {"oidc:groups": nil},
				"empty []string": {"oidc:groups": []string{}},
				"empty []any":    {"oidc:groups": []interface{}{}},
			} {
				block := map[string]map[string]interface{}{operator: {"oidc:groups": expected}}
				if got := engine.matchesConditions(block, &EvaluationContext{RequestContext: requestContext}); got != want {
					t.Errorf("%s on a key that is %s: got %v, want %v", operator, name, got, want)
				}
			}
		}
	}
}
