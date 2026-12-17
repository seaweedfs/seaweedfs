package policy

import (
	"context"
	"testing"
)

func newMemoryPolicyEngine(t *testing.T) *PolicyEngine {
	t.Helper()
	engine := NewPolicyEngine()
	if err := engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}); err != nil {
		t.Fatalf("initialize policy engine: %v", err)
	}
	return engine
}

// An identity or session policy scoping sts:AssumeRole to one role must not
// match another role.
func TestSTSActionMatchesStatementResource(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	doc := &PolicyDocument{
		Version: "2012-10-17",
		Statement: []Statement{{
			Effect:   "Allow",
			Action:   []string{"sts:AssumeRole"},
			Resource: []string{"arn:aws:iam::000000000000:role/Reader"},
		}},
	}
	evalCtx := func(roleArn string) *EvaluationContext {
		return &EvaluationContext{
			Principal:      "arn:aws:iam::000000000000:user/alice",
			Action:         "sts:AssumeRole",
			Resource:       roleArn,
			RequestContext: map[string]interface{}{},
		}
	}

	res, err := engine.EvaluatePolicyDocument(context.Background(), evalCtx("arn:aws:iam::000000000000:role/Reader"), "session-policy", doc, EffectDeny)
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if res.Effect != EffectAllow {
		t.Errorf("the named role got %s", res.Effect)
	}

	res, err = engine.EvaluatePolicyDocument(context.Background(), evalCtx("arn:aws:iam::000000000000:role/Admin"), "session-policy", doc, EffectDeny)
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if res.Effect != EffectDeny || len(res.MatchingStatements) != 0 {
		t.Errorf("another role got %s with %d matching statements", res.Effect, len(res.MatchingStatements))
	}
}

// The caller picks the RoleArn spelling, and every spelling resolves to the
// same role, so a Deny on an sts: action does not depend on its Resource.
func TestSTSActionDenyIgnoresRoleArnSpelling(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	doc := &PolicyDocument{
		Version: "2012-10-17",
		Statement: []Statement{{
			Effect:   "Deny",
			Action:   []string{"sts:AssumeRole"},
			Resource: []string{"arn:aws:iam::000000000000:role/Admin"},
		}},
	}
	for _, roleArn := range []string{
		"arn:aws:iam::000000000000:role/Admin",
		"arn:aws:iam::role/Admin",
		"arn:aws:iam::111111111111:role/Admin",
	} {
		res, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
			Principal:      "arn:aws:iam::000000000000:user/alice",
			Action:         "sts:AssumeRole",
			Resource:       roleArn,
			RequestContext: map[string]interface{}{},
		}, "identity-policy", doc, EffectAllow)
		if err != nil {
			t.Fatalf("evaluate: %v", err)
		}
		if res.Effect != EffectDeny {
			t.Errorf("%s got %s", roleArn, res.Effect)
		}
	}
}

// Self-assumption and federation name no role, so an sts: Allow's Resource
// does not narrow them.
func TestSTSActionAllowWithoutRoleIgnoresResource(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	doc := &PolicyDocument{
		Version: "2012-10-17",
		Statement: []Statement{{
			Effect:   "Allow",
			Action:   []string{"sts:GetFederationToken"},
			Resource: []string{"arn:aws:sts::000000000000:federated-user/alice"},
		}},
	}
	res, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
		Principal:      "arn:aws:iam::000000000000:user/alice",
		Action:         "sts:GetFederationToken",
		Resource:       "arn:aws:s3:::*",
		RequestContext: map[string]interface{}{},
	}, "identity-policy", doc, EffectDeny)
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if res.Effect != EffectAllow {
		t.Errorf("got %s", res.Effect)
	}
}

// A trust policy statement names principals, not resources; a Resource on it
// does not stop it from matching the role being assumed.
func TestTrustPolicyStatementIgnoresResource(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	trust := &PolicyDocument{
		Version: "2012-10-17",
		Statement: []Statement{{
			Effect:    "Allow",
			Principal: "*",
			Action:    []string{"sts:AssumeRole"},
			Resource:  []string{"arn:aws:iam::000000000000:role/Other"},
		}},
	}
	res, err := engine.EvaluateTrustPolicy(context.Background(), trust, &EvaluationContext{
		Principal: "arn:aws:iam::000000000000:user/alice",
		Action:    "sts:AssumeRole",
		Resource:  "arn:aws:iam::000000000000:role/Reader",
		RequestContext: map[string]interface{}{
			"aws:PrincipalArn": "arn:aws:iam::000000000000:user/alice",
		},
	})
	if err != nil {
		t.Fatalf("evaluate trust policy: %v", err)
	}
	if res.Effect != EffectAllow {
		t.Errorf("trust policy got %s", res.Effect)
	}
}

// A resource policy statement names a Principal and still matches only its
// Resource.
func TestResourcePolicyStatementMatchesResource(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	doc := &PolicyDocument{
		Version: "2012-10-17",
		Statement: []Statement{{
			Effect:    "Allow",
			Principal: "*",
			Action:    []string{"s3:GetObject"},
			Resource:  []string{"arn:aws:s3:::bucket/public/*"},
		}},
	}
	evalCtx := func(resource string) *EvaluationContext {
		return &EvaluationContext{
			Principal: "arn:aws:iam::000000000000:user/alice",
			Action:    "s3:GetObject",
			Resource:  resource,
			RequestContext: map[string]interface{}{
				"aws:PrincipalArn": "arn:aws:iam::000000000000:user/alice",
			},
		}
	}

	res, err := engine.EvaluatePolicyDocument(context.Background(), evalCtx("arn:aws:s3:::bucket/public/a.txt"), "bucket-policy", doc, EffectDeny)
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if res.Effect != EffectAllow {
		t.Errorf("the granted prefix got %s", res.Effect)
	}

	res, err = engine.EvaluatePolicyDocument(context.Background(), evalCtx("arn:aws:s3:::bucket/private/a.txt"), "bucket-policy", doc, EffectDeny)
	if err != nil {
		t.Fatalf("evaluate: %v", err)
	}
	if res.Effect != EffectDeny || len(res.MatchingStatements) != 0 {
		t.Errorf("another prefix got %s with %d matching statements", res.Effect, len(res.MatchingStatements))
	}
}
