package policy

import (
	"context"
	"testing"
)

// A Deny with NotResource applies to every resource it does not list, and
// overrides a separate Allow there.
func TestNotResourceDenyOverridesAllow(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	allow := &PolicyDocument{
		Version:   "2012-10-17",
		Statement: []Statement{{Effect: "Allow", Action: []string{"s3:*"}, Resource: []string{"*"}}},
	}
	deny := &PolicyDocument{
		Version:   "2012-10-17",
		Statement: []Statement{{Effect: "Deny", Action: []string{"s3:PutObject"}, NotResource: []string{"arn:aws:s3:::other/*"}}},
	}
	if err := ValidatePolicyDocument(deny); err != nil {
		t.Fatalf("a NotResource statement is refused: %v", err)
	}
	if err := engine.AddPolicy("", "allow", allow); err != nil {
		t.Fatalf("add allow: %v", err)
	}
	if err := engine.AddPolicy("", "deny", deny); err != nil {
		t.Fatalf("add deny: %v", err)
	}

	for resource, want := range map[string]Effect{
		"arn:aws:s3:::protected/file.txt": EffectDeny,
		"arn:aws:s3:::other/file.txt":     EffectAllow,
	} {
		res, err := engine.Evaluate(context.Background(), "", &EvaluationContext{
			Principal:      "arn:aws:iam::000000000000:user/alice",
			Action:         "s3:PutObject",
			Resource:       resource,
			RequestContext: map[string]interface{}{},
		}, []string{"allow", "deny"})
		if err != nil {
			t.Fatalf("evaluate %s: %v", resource, err)
		}
		if res.Effect != want {
			t.Errorf("%s: got %s, want %s", resource, res.Effect, want)
		}
	}
}

// An Allow scoped with NotResource does not grant the resources it lists.
func TestNotResourceAllowExcludesListedResources(t *testing.T) {
	engine := newMemoryPolicyEngine(t)
	doc := &PolicyDocument{
		Version:   "2012-10-17",
		Statement: []Statement{{Effect: "Allow", Action: []string{"s3:GetObject"}, Resource: []string{"*"}, NotResource: []string{"arn:aws:s3:::secret/*"}}},
	}
	for resource, want := range map[string]Effect{
		"arn:aws:s3:::secret/key": EffectDeny,
		"arn:aws:s3:::public/key": EffectAllow,
	} {
		res, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
			Principal:      "arn:aws:iam::000000000000:user/alice",
			Action:         "s3:GetObject",
			Resource:       resource,
			RequestContext: map[string]interface{}{},
		}, "p", doc, EffectDeny)
		if err != nil {
			t.Fatalf("evaluate %s: %v", resource, err)
		}
		if res.Effect != want {
			t.Errorf("%s: got %s, want %s", resource, res.Effect, want)
		}
	}
}
