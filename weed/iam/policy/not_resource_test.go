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
		}, []string{"allow", "deny"}, nil)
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

func evaluateNotResourceAllow(t *testing.T, doc *PolicyDocument, requestContext map[string]interface{}, want map[string]Effect) {
	t.Helper()
	if err := ValidatePolicyDocument(doc); err != nil {
		t.Fatalf("validate: %v", err)
	}
	engine := newMemoryPolicyEngine(t)
	for resource, effect := range want {
		res, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
			Principal:      "arn:aws:iam::000000000000:user/alice",
			Action:         "s3:GetObject",
			Resource:       resource,
			RequestContext: requestContext,
		}, "p", doc, EffectDeny)
		if err != nil {
			t.Fatalf("evaluate %s: %v", resource, err)
		}
		if res.Effect != effect {
			t.Errorf("%s: got %s, want %s", resource, res.Effect, effect)
		}
	}
}

func TestNotResourceOnlyAllow(t *testing.T) {
	doc := &PolicyDocument{
		Version:   "2012-10-17",
		Statement: []Statement{{Effect: "Allow", Action: []string{"s3:GetObject"}, NotResource: []string{"arn:aws:s3:::secret/*"}}},
	}
	evaluateNotResourceAllow(t, doc, map[string]interface{}{}, map[string]Effect{
		"arn:aws:s3:::secret/key": EffectDeny,
		"arn:aws:s3:::public/key": EffectAllow,
	})
}

// An Allow whose NotResource variable has no value in the request grants
// nothing, rather than every resource.
func TestNotResourceAllowWithUnresolvedVariable(t *testing.T) {
	doc := &PolicyDocument{
		Version:   "2012-10-17",
		Statement: []Statement{{Effect: "Allow", Action: []string{"s3:GetObject"}, Resource: []string{"*"}, NotResource: []string{"arn:aws:s3:::bucket/${jwt:tenant}/*"}}},
	}
	evaluateNotResourceAllow(t, doc, map[string]interface{}{}, map[string]Effect{
		"arn:aws:s3:::bucket/tenant-x/key": EffectDeny,
		"arn:aws:s3:::other/key":           EffectDeny,
	})
	evaluateNotResourceAllow(t, doc, map[string]interface{}{"jwt:tenant": "tenant-x"}, map[string]Effect{
		"arn:aws:s3:::bucket/tenant-x/key": EffectDeny,
		"arn:aws:s3:::bucket/tenant-y/key": EffectAllow,
	})
}

func evaluateAssumeRole(t *testing.T, doc *PolicyDocument, want map[string]Effect) {
	t.Helper()
	evaluateAssumeRoleWithContext(t, doc, map[string]interface{}{}, want)
}

func evaluateAssumeRoleWithContext(t *testing.T, doc *PolicyDocument, requestContext map[string]interface{}, want map[string]Effect) {
	t.Helper()
	if err := ValidatePolicyDocument(doc); err != nil {
		t.Fatalf("validate: %v", err)
	}
	engine := newMemoryPolicyEngine(t)
	for roleArn, effect := range want {
		res, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
			Principal:      "arn:aws:iam::000000000000:user/alice",
			Action:         "sts:AssumeRole",
			Resource:       roleArn,
			RequestContext: requestContext,
		}, "p", doc, EffectDeny)
		if err != nil {
			t.Fatalf("evaluate %s: %v", roleArn, err)
		}
		if res.Effect != effect {
			t.Errorf("%s: got %s, want %s", roleArn, res.Effect, effect)
		}
	}
}

// An sts: NotResource compares role names, so no spelling of the role ARN
// escapes the exclusion.
func TestNotResourceSTSComparesRoleNames(t *testing.T) {
	evaluateAssumeRole(t, &PolicyDocument{
		Version: "2012-10-17",
		Statement: []Statement{
			{Effect: "Allow", Action: []string{"sts:AssumeRole"}, Resource: []string{"*"}},
			{Effect: "Deny", Action: []string{"sts:AssumeRole"}, NotResource: []string{"arn:aws:iam::000000000000:role/Reader"}},
		},
	}, map[string]Effect{
		"arn:aws:iam::000000000000:role/Reader": EffectAllow,
		"arn:aws:iam::111111111111:role/Reader": EffectAllow,
		"arn:aws:iam::000000000000:role/Admin":  EffectDeny,
	})
	evaluateAssumeRole(t, &PolicyDocument{
		Version:   "2012-10-17",
		Statement: []Statement{{Effect: "Allow", Action: []string{"sts:AssumeRole"}, NotResource: []string{"arn:aws:iam::000000000000:role/Admin"}}},
	}, map[string]Effect{
		"arn:aws:iam::000000000000:role/Admin":  EffectDeny,
		"arn:aws:iam::111111111111:role/Admin":  EffectDeny,
		"arn:aws:iam::role/Admin":               EffectDeny,
		"arn:aws:iam::000000000000:role/Reader": EffectAllow,
	})
	evaluateAssumeRole(t, &PolicyDocument{
		Version:   "2012-10-17",
		Statement: []Statement{{Effect: "Allow", Action: []string{"sts:AssumeRole"}, NotResource: []string{"arn:aws:iam::000000000000:*"}}},
	}, map[string]Effect{
		"arn:aws:iam::111111111111:role/Admin": EffectDeny,
	})
}

// A colon inside a policy variable does not split the role ARN, whether the
// variable names the role or the account.
func TestNotResourceSTSRoleWithVariable(t *testing.T) {
	requestContext := map[string]interface{}{"aws:username": "alice", "aws:PrincipalAccount": "000000000000"}
	for _, notResource := range []string{"arn:aws:iam::role/${aws:username}", "arn:aws:iam::${aws:PrincipalAccount}:role/alice"} {
		evaluateAssumeRoleWithContext(t, &PolicyDocument{
			Version:   "2012-10-17",
			Statement: []Statement{{Effect: "Allow", Action: []string{"sts:AssumeRole"}, NotResource: []string{notResource}}},
		}, requestContext, map[string]Effect{
			"arn:aws:iam::000000000000:role/alice": EffectDeny,
			"arn:aws:iam::000000000000:role/bob":   EffectAllow,
		})
		evaluateAssumeRoleWithContext(t, &PolicyDocument{
			Version: "2012-10-17",
			Statement: []Statement{
				{Effect: "Allow", Action: []string{"sts:AssumeRole"}, Resource: []string{"*"}},
				{Effect: "Deny", Action: []string{"sts:AssumeRole"}, NotResource: []string{notResource}},
			},
		}, requestContext, map[string]Effect{
			"arn:aws:iam::000000000000:role/alice": EffectAllow,
			"arn:aws:iam::000000000000:role/bob":   EffectDeny,
		})
	}
	evaluateAssumeRoleWithContext(t, &PolicyDocument{
		Version:   "2012-10-17",
		Statement: []Statement{{Effect: "Allow", Action: []string{"sts:AssumeRole"}, NotResource: []string{"arn:aws:iam::role/${aws:username}"}}},
	}, map[string]interface{}{"aws:username": "a*"}, map[string]Effect{
		"arn:aws:iam::000000000000:role/alice": EffectAllow,
	})
	tenantDeny := &PolicyDocument{
		Version: "2012-10-17",
		Statement: []Statement{
			{Effect: "Allow", Action: []string{"sts:AssumeRole"}, Resource: []string{"*"}},
			{Effect: "Deny", Action: []string{"sts:AssumeRole"}, NotResource: []string{"arn:aws:iam::${jwt:tenant}:role/Admin"}},
		},
	}
	evaluateAssumeRoleWithContext(t, tenantDeny, map[string]interface{}{}, map[string]Effect{
		"arn:aws:iam::000000000000:role/Admin": EffectDeny,
	})
	evaluateAssumeRoleWithContext(t, tenantDeny, map[string]interface{}{"jwt:tenant": "000000000000"}, map[string]Effect{
		"arn:aws:iam::000000000000:role/Admin": EffectAllow,
		"arn:aws:iam::000000000000:role/bob":   EffectDeny,
	})
	evaluateAssumeRoleWithContext(t, &PolicyDocument{
		Version: "2012-10-17",
		Statement: []Statement{
			{Effect: "Allow", Action: []string{"sts:AssumeRole"}, Resource: []string{"*"}},
			{Effect: "Deny", Action: []string{"sts:AssumeRole"}, NotResource: []string{"arn:aws:iam::role/a\x00b"}},
		},
	}, map[string]interface{}{}, map[string]Effect{
		"arn:aws:iam::000000000000:role/a:b": EffectDeny,
	})
}
