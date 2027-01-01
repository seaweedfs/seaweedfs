package policy_engine

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseDate(t *testing.T) {
	for text, want := range map[string]string{
		"2026":                          "2026-01-01T00:00:00Z",
		"2026-03":                       "2026-03-01T00:00:00Z",
		"2026-03-04":                    "2026-03-04T00:00:00Z",
		"2026-03-04T05:06Z":             "2026-03-04T05:06:00Z",
		"2026-03-04T05:06+01:00":        "2026-03-04T04:06:00Z",
		"2026-03-04T05:06:07Z":          "2026-03-04T05:06:07Z",
		"2026-03-04T05:06:07.5Z":        "2026-03-04T05:06:07.5Z",
		"2026-03-04T05:06:07.250-02:00": "2026-03-04T07:06:07.25Z",
		"2026-03-04T05:06:07":           "2026-03-04T05:06:07Z",
		"2026-03-04 05:06:07":           "2026-03-04T05:06:07Z",
		"1772600767":                    "2026-03-04T05:06:07Z",
		"1772600767.5":                  "2026-03-04T05:06:07.5Z",
		"1772600767.1":                  "2026-03-04T05:06:07.1Z",
		"1772600767.123456":             "2026-03-04T05:06:07.123456Z",
		"253402300799":                  "9999-12-31T23:59:59Z",
		"1.772600767e+09":               "2026-03-04T05:06:07Z",
		"0":                             "1970-01-01T00:00:00Z",
	} {
		got, err := ParseDate(text)
		if assert.NoError(t, err, text) {
			assert.Equal(t, want, got.UTC().Format(time.RFC3339Nano), text)
		}
	}
	for _, text := range []string{
		"", " ", "tomorrow", "20260304", "1772600767000", "2026-3-4", "2026-13", "2026-03-04T05Z",
		"NaN", "Inf", "0x10", "1_000", "2026-03-04T25:00:00Z", " 2026-03-04",
	} {
		_, err := ParseDate(text)
		assert.Error(t, err, text)
	}
}

func TestSubmittedConditionValues(t *testing.T) {
	policy := func(operator, value string) string {
		return fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::b/*","Condition":{%q:{"aws:k":["1",%q]}}}]}`, operator, value)
	}
	for _, tt := range []struct{ operator, readable, unreadable string }{
		{"DateLessThan", "1772600767", "tomorrow"},
		{"DateGreaterThanEqualsIfExists", "2026-03-04", "2026-3-4"},
		{"ForAnyValue:DateEquals", "2026-03-04T05:06Z", ""},
		{"NumericLessThan", "1e3", "ten"},
		{"ForAllValues:NumericNotEqualsIfExists", "-1.5", "NaN"},
		{"Bool", "TRUE", "yes"},
		{"Null", "false", ""},
	} {
		var submitted SubmittedPolicy
		assert.NoError(t, json.Unmarshal([]byte(policy(tt.operator, tt.readable)), &submitted), tt)
		assert.NoError(t, json.Unmarshal([]byte(policy(tt.operator, "${aws:k}")), &submitted), tt)
		assert.ErrorContains(t, json.Unmarshal([]byte(policy(tt.operator, tt.unreadable)), &submitted), tt.operator, tt)
	}
	for value, valid := range map[string]bool{"10.0.0.0/8": true, "10.1.2.3/8": true, "::1": true, "10.0.0.0/33": false, "10.0.0": false, "host": false} {
		assert.Equal(t, valid, CheckConditionValue("NotIpAddressIfExists", value) == nil, value)
	}
	assert.NoError(t, CheckConditionValue("StringEquals", ""))

	for value, valid := range map[string]bool{`""`: true, `7`: true, `null`: false, `["1",null]`: false, `{"a":"b"}`: false, `["1",["2"]]`: false} {
		var submitted SubmittedPolicy
		text := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"aws:k":` + value + `}}}]}`
		assert.Equal(t, valid, json.Unmarshal([]byte(text), &submitted) == nil, value)
	}

	// A stored policy stays.
	require.NoError(t, NewPolicyEngine().SetBucketPolicy("b", policy("DateLessThan", "tomorrow")))
}

// A null among the values of a stored condition is still there when the policy is written again.
func TestConditionKeepsNull(t *testing.T) {
	for _, text := range []string{`{"StringEquals":{"aws:k":[null]}}`, `{"StringEquals":{"aws:k":[null,"1"]}}`} {
		var conditions PolicyConditions
		require.NoError(t, json.Unmarshal([]byte(text), &conditions))
		written, err := json.Marshal(conditions)
		require.NoError(t, err)
		assert.JSONEq(t, text, string(written))
	}
}
