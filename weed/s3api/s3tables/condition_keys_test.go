package s3tables

import (
	"net/http/httptest"
	"testing"
)

func TestTablePolicyConditionKeyNamesIgnoreCase(t *testing.T) {
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:GetTable","Resource":"*",
		"Condition":{"StringEquals":{"S3Tables:Namespace":"secret","aws:resourcetag/env":"prod"}}}]}`
	if err := validatePolicyDocument(policy); err != nil {
		t.Fatalf("policy rejected: %v", err)
	}
	conditions := map[string]map[string]interface{}{"StringEquals": {"S3Tables:Namespace": "secret", "aws:resourcetag/env": "prod"}}
	if matched, usable := matchesConditions(conditions, &PolicyContext{Namespace: "secret", ResourceTags: map[string]string{"env": "prod"}}); !matched || !usable {
		t.Errorf("got matched=%v usable=%v, want both true", matched, usable)
	}
	if matched, _ := matchesConditions(map[string]map[string]interface{}{"StringEquals": {"aws:resourcetag/Env": "prod"}},
		&PolicyContext{ResourceTags: map[string]string{"env": "prod"}}); matched {
		t.Error("a tag key matched in another case")
	}

	ctx := buildIAMRequestContext(httptest.NewRequest("GET", "/", nil), map[string]interface{}{"S3TABLES:NAMESPACE": "secret", "AWS:RESOURCETAG/env": "prod"}, nil)
	for _, key := range []string{"S3TABLES:NAMESPACE", "AWS:RESOURCETAG/env"} {
		if _, found := ctx[key]; found {
			t.Errorf("claim %s stands in for a condition key", key)
		}
	}
}

func TestProviderClaimsDoNotSetContextKeys(t *testing.T) {
	ctx := buildIAMRequestContext(httptest.NewRequest("GET", "/", nil), map[string]interface{}{
		"sub": "alice", "jwt:sub": "bob", "jwt:team": "blue", "is_admin": "true", "aws:PrincipalTag/team": "blue",
		"custom:dept": "blue", "jwt:custom:dept": "other",
		"aws:SourceIp": "10.0.0.1", "aws:SecureTransport": "true", "aws:CurrentTime": "2020-01-01T00:00:00Z",
		"aws:FederatedProvider": "other", "aws:PrincipalAccount": "1",
	}, nil)
	for _, key := range []string{"aws:SourceIp", "aws:SecureTransport", "aws:CurrentTime", "aws:FederatedProvider", "aws:PrincipalAccount"} {
		if value, found := ctx[key]; found {
			t.Errorf("a claim set %s to %v", key, value)
		}
	}
	for key, want := range map[string]string{
		"jwt:sub": "alice", "jwt:team": "blue", "jwt:custom:dept": "blue", "jwt:is_admin": "true", "jwt:aws:SourceIp": "10.0.0.1", "aws:PrincipalTag/team": "blue",
	} {
		if ctx[key] != want {
			t.Errorf("%s is %v, want %s", key, ctx[key], want)
		}
	}
}
