package policy

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

// Both engines read the value of a condition alike. One that they cannot read does not keep a
// Deny from applying, and does not let an Allow with a negated operator apply.
func TestConditionValuesInBothEngines(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	s3Engine := policy_engine.NewPolicyEngine()
	request := map[string]string{
		"aws:CurrentTime":     "2026-03-04T05:06:07Z",
		"aws:SourceIp":        "10.1.2.3",
		"aws:VpcSourceIp":     "2001:db8::bad",
		"aws:SecureTransport": "false",
		"s3:max-keys":         "100",
		"aws:username":        "100",
	}
	for _, tt := range []struct {
		operator, key, values string
		allow, deny           bool
	}{
		{"DateGreaterThan", "aws:CurrentTime", `"2026"`, true, true},
		{"DateGreaterThan", "aws:CurrentTime", `"2026-03"`, true, true},
		{"DateGreaterThan", "aws:CurrentTime", `"2026-03-04"`, true, true},
		{"DateLessThan", "aws:CurrentTime", `"2026-03-04T05:07Z"`, true, true},
		{"DateLessThan", "aws:CurrentTime", `"2026-03-04T05:06Z"`, false, false},
		{"DateEquals", "aws:CurrentTime", `"1772600767"`, true, true},
		{"DateNotEquals", "aws:CurrentTime", `"1772600767"`, false, false},
		{"DateLessThanIfExists", "aws:CurrentTime", `"1772600768"`, true, true},
		{"DateGreaterThanEquals", "aws:CurrentTime", `"1772600768"`, false, false},

		{"DateLessThan", "aws:CurrentTime", `"tomorrow"`, false, true},
		{"DateLessThan", "aws:CurrentTime", `["tomorrow","2026-04"]`, true, true},
		{"DateLessThan", "aws:CurrentTime", `["tomorrow","2026-02"]`, false, true},
		{"DateNotEquals", "aws:CurrentTime", `"tomorrow"`, false, true},
		{"DateNotEquals", "aws:CurrentTime", `["tomorrow","1772600767"]`, false, false},
		{"ForAllValues:DateLessThan", "aws:CurrentTime", `"tomorrow"`, false, true},
		{"ForAnyValue:DateLessThanIfExists", "aws:CurrentTime", `"tomorrow"`, false, true},
		{"DateLessThan", "aws:CurrentTime", `"${aws:TokenIssueTime}"`, false, true},
		{"NumericLessThan", "s3:max-keys", `"ten"`, false, true},
		{"NumericNotEquals", "s3:max-keys", `"ten"`, false, true},
		{"NumericEquals", "s3:max-keys", `"${aws:username}"`, true, true},
		{"Bool", "aws:SecureTransport", `"no"`, false, true},
		{"Bool", "aws:SecureTransport", `"False"`, true, true},
		{"Null", "aws:SecureTransport", `"no"`, false, true},
		{"Null", "aws:SecureTransport", `0`, true, true},
		{"Bool", "aws:SecureTransport", `[0]`, true, true},
		{"Null", "aws:SecureTransport", `"FALSE"`, true, true},
		{"Null", "aws:SecureTransport", `["true"]`, false, false},
		{"Null", "aws:SecureTransport", `["true","false"]`, true, true},
		{"Null", "aws:referer", `"no"`, false, true},
		{"Null", "aws:referer", `["True"]`, true, true},
		{"Null", "aws:referer", `[true]`, true, true},
		{"IpAddress", "aws:SourceIp", `"10.1.2"`, false, true},
		{"IpAddress", "aws:SourceIp", `"::ffff:10.1.2.3"`, true, true},
		{"IpAddress", "aws:SourceIp", `"::FFFF:a01:203"`, true, true},
		{"IpAddress", "aws:SourceIp", `"::ffff:10.0.0.0/104"`, true, true},
		{"IpAddress", "aws:VpcSourceIp", `"2001:DB8::BAD"`, true, true},
		{"IpAddress", "aws:VpcSourceIp", `"2001:db8:0:0:0:0:0:bad"`, true, true},
		{"IpAddress", "aws:VpcSourceIp", `"2001:0DB8::/32"`, true, true},
		{"ForAllValues:IpAddress", "aws:VpcSourceIp", `"2001:DB8::BAD"`, true, true},
		{"ForAnyValue:IpAddress", "aws:VpcSourceIp", `"2001:DB8::BAD"`, true, true},
		{"NotIpAddress", "aws:VpcSourceIp", `"2001:DB8::BAD"`, false, false},
		{"NotIpAddress", "aws:VpcSourceIp", `"2001:db8::bad:0"`, true, true},
		{"NotIpAddress", "aws:SourceIp", `["10.1.2","10.0.0.0/8"]`, false, false},
		{"NotIpAddress", "aws:SourceIp", `["10.1.2","11.0.0.0/8"]`, false, true},

		// A null is a value that cannot be compared.
		{"NumericLessThan", "s3:max-keys", `[null]`, false, true},
		{"NumericLessThan", "s3:max-keys", `[null,"5"]`, false, true},
		{"NumericNotEquals", "s3:max-keys", `[null,"5"]`, false, true},
		{"StringEquals", "aws:username", `null`, false, true},
		{"StringEquals", "aws:username", `[null,"100"]`, true, true},
		{"StringLike", "aws:username", `[null,"200"]`, false, true},
		{"StringNotEquals", "aws:username", `[null,"200"]`, false, true},
		{"StringNotEquals", "aws:username", `[null,"100"]`, false, false},
		{"ArnLike", "aws:username", `[null]`, false, true},
		{"ForAllValues:StringEquals", "aws:username", `[null]`, false, true},
		{"IpAddress", "aws:SourceIp", `[null]`, false, true},
		{"Bool", "aws:SecureTransport", `null`, false, true},
		{"Null", "aws:SecureTransport", `[null]`, false, true},
		{"Null", "aws:referer", `null`, false, true},
		{"StringEquals", "aws:referer", `[null]`, false, false},
		{"StringEqualsIfExists", "aws:referer", `[null]`, true, true},

		// The request has no value to compare with.
		{"NumericLessThan", "s3:object-lock-remaining-retention-days", `"ten"`, false, false},
		{"NumericLessThanIfExists", "s3:object-lock-remaining-retention-days", `"ten"`, true, true},
	} {
		for effect, want := range map[string]bool{"Allow": tt.allow, "Deny": tt.deny} {
			text := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":%q,"Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::b","Condition":{%q:{%q:%s}}}]}`, effect, tt.operator, tt.key, tt.values)
			values, claims := map[string][]string{}, map[string]interface{}{}
			for key, value := range request {
				values[key], claims[key] = []string{value}, value
			}

			var document PolicyDocument
			require.NoError(t, json.Unmarshal([]byte(text), &document))
			result, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
				Action: "s3:ListBucket", Resource: "arn:aws:s3:::b", RequestContext: claims,
			}, "p", &document, EffectDeny)
			require.NoError(t, err)
			assert.Equal(t, want, len(result.MatchingStatements) > 0, "IAM engine: %s", text)

			require.NoError(t, s3Engine.SetBucketPolicy("b", text))
			got := s3Engine.EvaluatePolicy("b", &policy_engine.PolicyEvaluationArgs{Action: "s3:ListBucket", Resource: "arn:aws:s3:::b", Principal: "*", Conditions: values})
			assert.Equal(t, want, got != policy_engine.PolicyResultIndeterminate, "S3 engine: %s", text)
		}
	}
}

// So are an object and a list in a list, with which a bucket policy does not load at all.
func TestStoredConditionWithObject(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	for _, values := range []string{`{"a":"b"}`, `[{"a":"b"}]`, `[["100"]]`, `["200",["100"]]`} {
		for effect, want := range map[string]bool{"Allow": false, "Deny": true} {
			var document PolicyDocument
			require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":%q,"Action":"s3:ListBucket","Resource":"*","Condition":{"StringEquals":{"aws:username":%s}}}]}`, effect, values)), &document))
			result, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
				Action: "s3:ListBucket", Resource: "arn:aws:s3:::b", RequestContext: map[string]interface{}{"aws:username": "100"},
			}, "p", &document, EffectDeny)
			require.NoError(t, err)
			assert.Equal(t, want, len(result.MatchingStatements) > 0, "%s with %s", effect, values)
		}
	}
}

func TestSubmittedPolicyConditionValues(t *testing.T) {
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"sts:AssumeRole","Condition":{%q:{"aws:k":%s}}}]}`
	for _, tt := range []struct {
		operator, value string
		valid           bool
	}{
		{"DateLessThan", `"2026-03-04"`, true},
		{"DateLessThan", `1772600767`, true},
		{"DateLessThan", `["2026-03-04","tomorrow"]`, false},
		{"NumericLessThan", `10`, true},
		{"NumericLessThan", `"ten"`, false},
		{"Bool", `true`, true},
		{"Bool", `"no"`, false},
		{"IpAddress", `"10.1.2"`, false},
		{"StringEquals", `"no"`, true},
		{"StringEquals", `""`, true},
		{"StringEquals", `null`, false},
		{"StringEquals", `["a",null]`, false},
		{"StringEquals", `{"a":"b"}`, false},
		{"StringEquals", `["a",{"b":"c"}]`, false},
		{"NumericLessThan", `[["10"]]`, false},
	} {
		text := fmt.Sprintf(policy, tt.operator, tt.value)
		var submitted SubmittedPolicy
		if err := json.Unmarshal([]byte(text), &submitted); tt.valid {
			assert.NoError(t, err, text)
		} else {
			assert.ErrorContains(t, err, tt.operator, text)
		}
		var stored PolicyDocument
		assert.NoError(t, json.Unmarshal([]byte(text), &stored), text)
	}
}
