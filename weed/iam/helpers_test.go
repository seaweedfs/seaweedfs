package iam

import (
	"encoding/json"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPolicyDocumentTextReadsTheSameDecodedAndNot(t *testing.T) {
	want := map[string]any{"a+b": `c++ 50%25 "+" \+ \`, "%": []any{1e21, -2.5e-7, "+"}, "plain": "é <&>"}
	marshaled, err := json.Marshal(want)
	require.NoError(t, err)
	text := PolicyDocumentText(marshaled)
	assert.NotContains(t, text, "+")
	assert.NotContains(t, text, "%")
	decoded, err := url.QueryUnescape(text)
	require.NoError(t, err)
	for _, document := range []string{text, decoded} {
		var got map[string]any
		require.NoError(t, json.Unmarshal([]byte(document), &got), document)
		assert.Equal(t, want, got)
	}
}
