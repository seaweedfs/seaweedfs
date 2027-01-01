package policy

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// hookStore runs onGet in the middle of an evaluation.
type hookStore struct {
	PolicyStore
	onGet func()
}

func (s *hookStore) GetPolicy(ctx context.Context, filerAddress string, name string) (*PolicyDocument, error) {
	s.onGet()
	return s.PolicyStore.GetPolicy(ctx, filerAddress, name)
}

// Before and after the change one of the two policies denies, so no request may
// see the Allow of both.
func TestEvaluateUsesOneSetOfRuntimePolicies(t *testing.T) {
	document := func(effect string) *PolicyDocument {
		return &PolicyDocument{Version: "2012-10-17", Statement: []Statement{{Effect: effect, Action: []string{"s3:*"}, Resource: []string{"*"}}}}
	}
	e := NewPolicyEngine()
	require.NoError(t, e.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
	e.store = &hookStore{PolicyStore: e.store, onGet: func() {
		e.SetRuntimePolicies(map[string]*PolicyDocument{"first": document("Deny"), "last": document("Allow")})
	}}
	e.SetRuntimePolicies(map[string]*PolicyDocument{"first": document("Allow"), "last": document("Deny")})

	for range 2 {
		result, err := e.Evaluate(context.Background(), "", &EvaluationContext{
			Principal: "arn:aws:iam::111122223333:user/test",
			Action:    "s3:GetObject",
			Resource:  "arn:aws:s3:::docs/key",
		}, []string{"first", "stored", "last"}, nil)
		require.NoError(t, err)
		require.Equal(t, EffectDeny, result.Effect)
	}
}
