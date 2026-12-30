package policy_engine

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCloneStringOrStringSliceCopiesBackingSlice(t *testing.T) {
	original := NewStringOrStringSlice("s3:GetObject", "s3:PutObject")

	cloned := CloneStringOrStringSlice(original)
	cloned.values[0] = "s3:DeleteObject"

	assert.Equal(t, []string{"s3:GetObject", "s3:PutObject"}, original.Strings())
	assert.Equal(t, []string{"s3:DeleteObject", "s3:PutObject"}, cloned.Strings())
}

// Id is an optional element of a policy. GetBucketPolicy returns what
// PutBucketPolicy was given, and tools compare the two.
func TestPolicyDocumentKeepsItsId(t *testing.T) {
	for _, id := range []string{`"Id":"my-policy",`, ""} {
		parsed, err := ParsePolicy(`{"Version":"2012-10-17",` + id + `"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`)
		if !assert.NoError(t, err) {
			return
		}
		stored, err := json.Marshal(parsed)
		assert.NoError(t, err)
		assert.Equal(t, id != "", strings.Contains(string(stored), `"Id":"my-policy"`), string(stored))
		assert.Equal(t, id != "", strings.Contains(string(stored), `"Id"`), string(stored))
	}
}

func TestPolicyDocumentRejectsNull(t *testing.T) {
	var document PolicyDocument
	assert.Error(t, json.Unmarshal([]byte("null"), &document))

	_, err := ParsePolicy("null")
	assert.Error(t, err)
}

// AWS takes numbers and booleans as condition values beside strings, and tools
// such as terraform's jsonencode write them so.
func TestPolicyConditionsTakeNumbersAndBooleans(t *testing.T) {
	policy := func(values string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::test-bucket/*","Condition":{"StringEquals":{"s3:x":` + values + `}}}]}`
	}
	for values, want := range map[string][]string{
		`false`:           {"false"},
		`[true]`:          {"true"},
		`10`:              {"10"},
		`-1.50`:           {"-1.50"},
		`[1, "two", 3e2]`: {"1", "two", "3e2"},
		`"text"`:          {"text"},
	} {
		parsed, err := ParsePolicy(policy(values))
		require.NoError(t, err, values)
		got := parsed.Statement[0].Condition["StringEquals"]["s3:x"]
		assert.Equal(t, want, got.Strings(), values)
	}
	for _, values := range []string{`{"a":"b"}`, `[[1]]`} {
		_, err := ParsePolicy(policy(values))
		assert.Error(t, err, values)
	}

	engine := newEngineWithPolicy(t, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::test-bucket/*","Condition":{"Bool":{"aws:SecureTransport":false}}}]}`)
	assert.Equal(t, PolicyResultDeny, engine.EvaluatePolicy("test-bucket", evalArgs("s3:GetObject", map[string][]string{"aws:SecureTransport": {"false"}})))
	assert.Equal(t, PolicyResultIndeterminate, engine.EvaluatePolicy("test-bucket", evalArgs("s3:GetObject", map[string][]string{"aws:SecureTransport": {"true"}})))
}
