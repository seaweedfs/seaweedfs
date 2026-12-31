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

// Each value of a list counts, whatever its type, as a single one does.
func TestConditionsOnValuesOfAnotherType(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	for _, tc := range []struct {
		operator, expected, value string
		want                      bool
	}{
		{"ForAllValues:StringEquals", `"staff"`, `[1]`, false},
		{"ForAllValues:StringEquals", `"staff"`, `["staff", 1]`, false},
		{"ForAllValues:StringEquals", `["staff", "1"]`, `["staff", 1]`, true},
		{"ForAllValues:StringLikeIgnoreCase", `"staff*"`, `["Staff", true]`, false},
		{"ForAnyValue:StringEquals", `"1"`, `["staff", 1]`, true},
		{"ForAnyValue:StringNotEquals", `"staff"`, `["staff", 1]`, true},
		{"StringEquals", `"1"`, `[1]`, true},
		{"StringNotEquals", `"staff"`, `[1]`, true},
		{"StringNotEqualsIgnoreCase", `"staff"`, `[1]`, true},
		{"StringNotEquals", `"staff"`, `["staff", 1]`, false},
		{"StringNotEquals", `"staff"`, `["staff", "other"]`, false},
		{"StringNotEquals", `"staff"`, `["other", "more"]`, true},
		{"StringNotLike", `"st*"`, `["staff", "other"]`, false},
		{"StringNotEqualsIgnoreCase", `"Staff"`, `["staff", "other"]`, false},
		{"StringNotEqualsIfExists", `"staff"`, `["staff", "other"]`, false},
		{"ForAnyValue:StringNotEquals", `"staff"`, `["staff", "other"]`, true},
		{"StringEqualsIgnoreCase", `["staff", 1]`, `1`, true},
		{"StringEquals", `"1234567"`, `1234567`, true},
		{"StringEquals", `1234567`, `[1234567]`, true},

		{"ForAllValues:NumericLessThan", `"10"`, `[1, "2"]`, true},
		{"ForAllValues:NumericLessThan", `"10"`, `[1, "low"]`, false},
		{"ForAllValues:NumericEquals", `"1"`, `"low"`, false},
		{"NumericNotEquals", `"1"`, `"low"`, true},
		{"NumericNotEquals", `["1", "2"]`, `2`, false},
		{"ForAllValues:DateLessThan", `"2026-01-01"`, `["2025-01-01", "soon"]`, false},
		{"DateNotEquals", `"2026-01-01"`, `"soon"`, true},
		{"NumericNotEquals", `"1"`, `[1, 2]`, false},
		{"DateNotEquals", `"2026-01-01"`, `["2026-01-01", "2025-01-01"]`, false},
		{"NotIpAddress", `"10.0.0.0/8"`, `["10.0.0.1", "192.168.0.1"]`, false},
		{"ForAllValues:Bool", `"true"`, `[true, "maybe"]`, false},
		{"ForAllValues:IpAddress", `"10.0.0.0/8"`, `["10.0.0.1", 1]`, false},
		{"NotIpAddress", `"10.0.0.0/8"`, `"unknown"`, true},
		{"NotIpAddress", `"10.0.0.0/8"`, `"10.0.0.1"`, false},
	} {
		var expected, value interface{}
		if err := json.Unmarshal([]byte(tc.expected), &expected); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(tc.value), &value); err != nil {
			t.Fatal(err)
		}
		block := map[string]map[string]interface{}{tc.operator: {"oidc:groups": expected}}
		if got := engine.matchesConditions(block, &EvaluationContext{RequestContext: map[string]interface{}{"oidc:groups": value}}); got != tc.want {
			t.Errorf("%s %s on %s: got %v, want %v", tc.operator, tc.expected, tc.value, got, tc.want)
		}
	}
}
