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

// Without its misspelt Condition a statement would allow everybody what its
// author wants to allow some.
func TestSubmittedPolicyRefusesUnknownElements(t *testing.T) {
	const statement = `{"Sid":"s","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*",
		"Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}`
	for _, statements := range []string{statement, "[" + statement + "]", "[" + statement + "," + statement + "]"} {
		for _, name := range []string{"Condition", "condition"} { // both end up in the policy
			var doc SubmittedPolicy
			require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Id":"i","Statement":`+strings.ReplaceAll(statements, "Condition", name)+`}`), &doc))
			require.NotEmpty(t, doc.Statement)
			assert.Equal(t, "i", doc.Id)
			for _, s := range doc.Statement {
				assert.Equal(t, "s", s.Sid)
				assert.Len(t, s.Condition, 1)
			}
		}
	}

	misspelt := strings.ReplaceAll(statement, "Condition", "Conditions")
	for _, tc := range []struct{ policy, want string }{
		{`{"Version":"2012-10-17","Statement":` + misspelt + `}`, "Conditions"},
		{`{"Version":"2012-10-17","Statement":[` + statement + `,` + misspelt + `]}`, "statement 1"},
		{`{"Version":"2012-10-17","Statement":` + strings.ReplaceAll(statement, `"Sid"`, `"NotAction"`) + `}`, "NotAction"},
		{`{"Version":"2012-10-17","Comment":"c","Statement":` + statement + `}`, "Comment"},
		{`{"Version":"2012-10-17","Statement":` + statement + `} {}`, ""},
		{`{"Version":"2012-10-17","Statement":"all"}`, ""},
		{`{"Version":"2012-10-17","Statement":` + strings.ReplaceAll(statement, "Allow", "Deny") + `,"Statement":[` + statement + `]}`, "one Statement"},
		{`{"Version":"2012-10-17","statement":` + misspelt + `,"Statement":` + statement + `}`, "one Statement"},
		{`null`, ""},
	} {
		var doc SubmittedPolicy
		assert.ErrorContains(t, json.Unmarshal([]byte(tc.policy), &doc), tc.want, tc.policy)
	}
}

// An empty name and an operator that no engine has match no request. A policy
// that is stored already is still read, for its other statements.
func TestSubmittedPolicyRefusesWhatNeverMatches(t *testing.T) {
	const resource, condition = `"Resource":"arn:aws:s3:::b/*"`, `"Action":"s3:*","Resource":"*","Condition":`
	for _, tc := range []struct{ elements, want string }{
		{`"Action":["s3:GetObject","s3:PutObject"],` + resource, ""},
		{`"Action":"s3:*","Resource":null,"NotResource":"arn:aws:s3:::b/*"`, ""},
		{condition + `{"StringNotEqualsIfExists":{"aws:username":"a"},"ForAnyValue:StringLike":{"aws:username":"a*"}}`, ""},
		{condition + `{"StringLikeIgnoreCase":{"aws:username":"a*"},"StringNotLikeIgnoreCase":{"aws:username":"b*"}}`, ""},
		{resource, "action"},
		{`"Action":null,` + resource, "Action"},
		{`"Action":["s3:GetObject",""],` + resource, "Action"},
		{`"Action":"s3:*","Resource":""`, "Resource"},
		{`"Action":"s3:*","NotResource":["arn:aws:s3:::b/*",""]`, "NotResource"},
		{condition + `{"StringEqual":{"aws:username":"a"}}`, "StringEqual"},
		{condition + `{"StringLikeIgnoreCaseIfExists":{"aws:username":"a*"}}`, "StringLikeIgnoreCaseIfExists"},
		{condition + `{"BoolIgnoreCase":{"aws:SecureTransport":"false"}}`, "BoolIgnoreCase"},
	} {
		policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny",` + tc.elements + `}]}`
		var submitted SubmittedPolicy
		err := json.Unmarshal([]byte(policy), &submitted)
		if err == nil {
			err = ValidatePolicy(&submitted.PolicyDocument)
		}
		if tc.want == "" {
			assert.NoError(t, err, policy)
		} else {
			assert.ErrorContains(t, err, tc.want, policy)
		}
		var stored PolicyDocument
		assert.NoError(t, json.Unmarshal([]byte(policy), &stored), policy)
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
