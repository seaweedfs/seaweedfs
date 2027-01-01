package policy

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPolicyDocumentClone(t *testing.T) {
	assert.Nil(t, (*PolicyDocument)(nil).Clone())
	for name, text := range map[string]string{
		"trust policy": `{"Version":"2012-10-17","Id":"id","Statement":[
			{"Sid":"s","Effect":"Allow","Principal":{"AWS":["a","b"],"Federated":"c"},"Action":["sts:AssumeRole","sts:TagSession"],"Condition":{"StringEquals":{"k":["v","w"],"l":"x"},"Bool":{"m":true}}},
			{"Effect":"Deny","NotPrincipal":"*","NotAction":"sts:*","NotResource":["r"],"Condition":{"NumericLessThan":{"n":5}}}]}`,
		"no statement": `{"Version":"2012-10-17","Statement":[]}`,
	} {
		t.Run(name, func(t *testing.T) {
			var document, want PolicyDocument
			require.NoError(t, json.Unmarshal([]byte(text), &document))
			require.NoError(t, json.Unmarshal([]byte(text), &want))
			copied := document.Clone()
			assert.Equal(t, &want, copied)

			for i := range copied.Statement {
				s := &copied.Statement[i]
				s.Effect = "changed"
				if principals, ok := s.Principal.(map[string]interface{}); ok {
					principals["AWS"].([]interface{})[0] = "changed"
					principals["Federated"] = "changed"
				}
				for _, list := range []StringList{s.Action, s.NotAction, s.Resource, s.NotResource} {
					for j := range list {
						list[j] = "changed"
					}
				}
				for _, keys := range s.Condition {
					for key, value := range keys {
						if values, ok := value.([]interface{}); ok {
							values[0] = "changed"
						}
						delete(keys, key)
					}
				}
			}
			assert.Equal(t, want, document)
		})
	}
}
