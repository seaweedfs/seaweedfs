package policy_engine

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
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
