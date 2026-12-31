package policy

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// AWS takes a statement without a list around it, and writes many of the trust
// policies in its documentation so.
func TestPolicyWithASingleStatement(t *testing.T) {
	const statement = `{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"sts:AssumeRole","Condition":{"StringEquals":{"sts:ExternalId":"x"}}}`
	document := func(statement string) []byte {
		return []byte(`{"Version":"2012-10-17","Id":"i","Statement": ` + statement + `}`)
	}
	var list, single PolicyDocument
	require.NoError(t, json.Unmarshal(document("["+statement+"]"), &list))
	require.NoError(t, json.Unmarshal(document(statement), &single))
	require.Len(t, single.Statement, 1)
	require.Equal(t, "i", single.Id)
	require.Equal(t, list, single)

	var submitted SubmittedPolicy
	require.NoError(t, json.Unmarshal(document(statement), &submitted))
	require.Equal(t, list, submitted.PolicyDocument)
	for _, misspelt := range []string{`{"Effect":"Allow","Conditions":{}}`, `[{"Effect":"Allow","Conditions":{}}]`} {
		require.ErrorContains(t, json.Unmarshal(document(misspelt), &submitted), `unknown field "Conditions"`)
	}
	require.ErrorContains(t, json.Unmarshal([]byte(`{"Statements":`+statement+`}`), &submitted), `unknown field "Statements"`)
	require.Error(t, json.Unmarshal(document(`"Allow"`), &submitted))
	require.ErrorContains(t, json.Unmarshal(document(`{"Effect":"Deny","Conditions":{}},"Statement":`+statement), &submitted), "more than one Statement")
}
