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

// An action on a federated user or on the caller itself is for the Resource that the
// statement has. Only a Deny of sts:AssumeRole is for all of them.
func TestSTSActionWithoutRoleMatchesResource(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	const (
		federation = "sts:GetFederationToken"
		assume     = "sts:AssumeRole"
		app        = "arn:aws:sts::000000000000:federated-user/app"
		alice      = "arn:aws:iam::000000000000:user/alice"
	)
	for _, tt := range []struct {
		effect, action   string
		resource         string
		not, app, itself bool
	}{
		{effect: "Allow", action: federation, resource: app, app: true},
		{effect: "Allow", action: federation, resource: "arn:aws:sts::111122223333:federated-user/a*", app: true},
		{effect: "Allow", action: federation, resource: "arn:aws:sts::000000000000:federated-user/application"},
		{effect: "Allow", action: federation, resource: "arn:aws:sts::000000000000:assumed-role/app"},
		{effect: "Allow", action: federation, resource: app, not: true},
		{effect: "Allow", action: "*", resource: "*", app: true, itself: true},
		{effect: "Allow", action: "*", resource: "arn:aws:s3:::*"},
		{effect: "Allow", action: "*", resource: "arn:aws:s3:::*", not: true, app: true, itself: true},
		{effect: "Allow", action: assume, resource: alice, itself: true},
		{effect: "Allow", action: assume, resource: "arn:aws:iam::000000000000:role/Reader"},
		{effect: "Deny", action: federation, resource: app, app: true},
		{effect: "Deny", action: federation, resource: "arn:aws:sts::federated-user/app", app: true},
		{effect: "Deny", action: federation, resource: "arn:aws:sts::000000000000:federated-user/other"},
		{effect: "Deny", action: federation, resource: app, not: true},
		{effect: "Deny", action: "*", resource: "arn:aws:s3:::secret/*", itself: true},
	} {
		statement := Statement{Effect: tt.effect, Action: []string{tt.action}}
		if tt.not {
			statement.NotResource = []string{tt.resource}
		} else {
			statement.Resource = []string{tt.resource}
		}
		for _, request := range []struct {
			action, resource string
			want             bool
		}{{federation, app, tt.app}, {assume, alice, tt.itself}} {
			res, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
				Principal:      alice,
				Action:         request.action,
				Resource:       request.resource,
				RequestContext: map[string]interface{}{},
			}, "identity-policy", &PolicyDocument{Version: "2012-10-17", Statement: []Statement{statement}}, EffectDeny)
			if err != nil {
				t.Fatalf("evaluate: %v", err)
			}
			if got := len(res.MatchingStatements) > 0; got != request.want {
				t.Errorf("%+v on %s %s: matches %v", tt, request.action, request.resource, got)
			}
		}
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
