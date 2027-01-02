package policy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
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
		if got := NewPolicyEngine().matchesConditions(condition, evalCtx, "Allow"); got != tc.want {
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
				if got := engine.matchesConditions(block, &EvaluationContext{RequestContext: requestContext}, "Allow"); got != want {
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
		if got := engine.matchesConditions(block, &EvaluationContext{RequestContext: map[string]interface{}{"oidc:groups": value}}, "Allow"); got != tc.want {
			t.Errorf("%s %s on %s: got %v, want %v", tc.operator, tc.expected, tc.value, got, tc.want)
		}
	}
}

// A policy can match on how a client writes the source. That can refuse a copy, not allow one.
func TestCopySourceHeaderCanRefuseACopy(t *testing.T) {
	for _, c := range []struct {
		effect                    string
		operator, pattern, source string
		want                      bool
	}{
		{"Deny", "StringLike", "*/src/secret/*", "/src/secret/x", true},
		{"Deny", "StringLike", "*versionId=*", "src/x?versionId=v", true},
		{"Deny", "StringLike", "*versionId*", "src/x?versionId=v", true},
		{"Deny", "StringLike", "src/*versionId=old", "src/x?versionId=old", true},
		{"Deny", "StringLike", "*versionId=*", "src/x", false},
		{"Deny", "StringLikeIfExists", "*versionId=*", "src/x?versionId=v", true},
		{"Deny", "ForAnyValue:StringLike", "*versionId=*", "src/x?versionId=v", true},
		{"Deny", "ForAllValues:StringLike", "*versionId=*", "src/x?versionId=v", true},
		{"Deny", "StringLike", "*%20*", "src/a%20b", true},
		{"Deny", "StringEquals", "${jwt:source}", "src/a%20b/x", true},
		{"Deny", "StringEquals", "${jwt:source?versionId=v}", "src/x", true},
		{"Deny", "StringEquals", "src/x?versionId=null;", "src/x?versionId=null;", true},
		{"Deny", "StringEqualsIgnoreCase", "src/x?versionId=NULL", "src/x?versionId=null", true},
		{"Deny", "StringLike", "src/secret/*", "/src/s%65cret/x", true},
		{"Deny", "StringNotLike", "src/*", "/src/x", false},
		{"Deny", "StringNotLike", "src/*", "other/x", true},
		{"Deny", "Null", "true", "src/x", false},
		{"Allow", "StringLike", "*/src/public/*", "other/src/public/x", true},
		{"Allow", "StringLike", "*/src/public/*", "/src/public/x", false},
		{"Allow", "StringEquals", "src/x?versionId=v", "src/x%3FversionId=v", false},
		{"Allow", "StringEquals", "src/x?versionId=v", "src/x?versionId=v", true},
		{"Allow", "StringNotLike", "*versionId=*", "src/x?versionId=v", false},
		{"Allow", "StringNotLike", "*versionId=*", "src/x", true},
		{"Allow", "StringNotLike", "src/secret/*", "/src/secret/x", false},
	} {
		r := httptest.NewRequest(http.MethodPut, "/b/key", nil)
		r.Header.Set("X-Amz-Copy-Source", c.source)
		requestContext := map[string]interface{}{"jwt:source": "src/a%20b/x", "jwt:source?versionId=v": "src/x"}
		for key, values := range policy_engine.RequestConditionValues(r) {
			requestContext[key] = values
		}
		statement := &Statement{Effect: c.effect, Action: []string{"s3:PutObject"}, Resource: []string{"*"},
			Condition: map[string]map[string]interface{}{c.operator: {policy_engine.CopySourceKey: c.pattern}}}
		evalCtx := &EvaluationContext{Action: "s3:PutObject", Resource: "arn:aws:s3:::b/key", RequestContext: requestContext}
		if got := NewPolicyEngine().statementMatches(statement, evalCtx); got != c.want {
			t.Errorf("%s %s %s, a copy of %s: %v, want %v", c.effect, c.operator, c.pattern, c.source, got, c.want)
		}
		// beside a null, the pattern is read in the same way, if the null does not decide
		if c.operator == "Null" || policy_engine.UnusableValueDecides(c.operator, c.effect == "Deny") {
			continue
		}
		statement.Condition[c.operator][policy_engine.CopySourceKey] = []interface{}{nil, c.pattern}
		if got := NewPolicyEngine().statementMatches(statement, evalCtx); got != c.want {
			t.Errorf("%s %s [null, %s], a copy of %s: %v, want %v", c.effect, c.operator, c.pattern, c.source, got, c.want)
		}
	}
}

// A condition whose variables stand for too much text holds in a Deny, not in an Allow.
func TestConditionWithTooMuchVariableText(t *testing.T) {
	for _, condition := range [][2]string{
		{policy_engine.CopySourceKey, "src/${aws:username}/a"},
		{policy_engine.CopySourceKey, "src/${aws:user%6eame}/a"},
		{policy_engine.CopySourceKey, "src/a?versionId=${jwt:a+name}"},
		{policy_engine.CopySourceKey, "src/${aws:user%6eame}?versionId=1&${%zz}"},
		{policy_engine.PrincipalArnKey, "${aws:username}"},
		{"s3:prefix", "${aws:username}/"},
	} {
		key, pattern := condition[0], condition[1]
		for _, operator := range []string{"StringEquals", "StringNotEquals", "StringEqualsIgnoreCase", "StringLike", "StringNotLike", "ArnLike"} {
			for size, want := range map[int]map[string]bool{
				// An escape in the name of a variable makes it one without a value.
				6 << 10:  {"Allow": strings.Contains(operator, "Not") && !strings.ContainsAny(pattern, "%+"), "Deny": strings.Contains(operator, "Not")},
				64 << 10: {"Allow": false, "Deny": true},
			} {
				evalCtx := &EvaluationContext{SessionOwners: []string{"arn:aws:iam::1:user/b"}, RequestContext: map[string]interface{}{
					"aws:username": strings.Repeat("a", size), "jwt:a name": strings.Repeat("a", size), key: "bucket/key",
				}}
				conditions := map[string]map[string]interface{}{operator: {key: slices.Repeat([]string{pattern}, 100)}}
				for effect := range want {
					if got := NewPolicyEngine().matchesConditions(conditions, evalCtx, effect); got != want[effect] {
						t.Errorf("%s %s %s %s with %d bytes: got %v, want %v", effect, operator, key, pattern, size, got, want[effect])
					}
				}
			}
		}
	}
}

// The variables of a condition are replaced once, not for each value that the request has.
func TestConditionExpandsVariablesOnce(t *testing.T) {
	keys := make([]string, 2000)
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	evalCtx := &EvaluationContext{RequestContext: map[string]interface{}{
		"s3:prefix": strings.Repeat("a", 64<<10), policy_engine.RequestObjectTagKeys: keys,
	}}
	for _, operator := range []string{"StringEquals", "StringNotEquals", "StringEqualsIgnoreCase", "StringNotEqualsIgnoreCase"} {
		conditions := map[string]map[string]interface{}{operator: {policy_engine.RequestObjectTagKeys: "${s3:prefix}"}}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if got, want := NewPolicyEngine().matchesConditions(conditions, evalCtx, "Allow"), strings.Contains(operator, "Not"); got != want {
			t.Errorf("%s: got %v, want %v", operator, got, want)
		}
		runtime.ReadMemStats(&after)
		if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 8<<20 {
			t.Errorf("%s allocates %d bytes", operator, allocated)
		}
	}
}
