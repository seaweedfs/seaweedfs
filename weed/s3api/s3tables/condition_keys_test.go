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
