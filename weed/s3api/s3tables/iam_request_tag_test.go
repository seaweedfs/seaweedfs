package s3tables

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

type policyEngineAuthorizer struct {
	engine *policy.PolicyEngine
}

func (a policyEngineAuthorizer) IsActionAllowed(ctx context.Context, req *integration.ActionRequest) (bool, error) {
	result, err := a.engine.Evaluate(ctx, "", &policy.EvaluationContext{
		Principal:      req.Principal,
		Action:         req.Action,
		Resource:       req.Resource,
		RequestContext: req.RequestContext,
	}, req.PolicyNames, nil)
	if err != nil {
		return false, err
	}
	return result.Effect == policy.EffectAllow, nil
}

// A role policy Deny keyed on aws:RequestTag must see the tags a
// CreateTableBucket request asks for.
func TestAuthorizeIAMActionSeesRequestTags(t *testing.T) {
	engine := policy.NewPolicyEngine()
	require.NoError(t, engine.Initialize(&policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
	var doc policy.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"s3tables:CreateTableBucket","Resource":"*"},
		{"Effect":"Deny","Action":"s3tables:CreateTableBucket","Resource":"*","Condition":{"StringEquals":{"aws:RequestTag/env":"prod"}}}]}`), &doc))
	require.NoError(t, engine.AddPolicy("", "tagged", &doc))

	h := &S3TablesHandler{}
	h.SetIAMAuthorizer(policyEngineAuthorizer{engine: engine}, nil)
	r := httptest.NewRequest("PUT", "/buckets", nil)
	r.Header.Set(s3_constants.SeaweedFSPrincipalHeader, "arn:aws:sts::000000000000:assumed-role/creator/s")
	bucketARN := h.generateTableBucketARN(DefaultAccountID, "tagged")

	allowed, err := h.authorizeIAMAction(r, []string{"tagged"}, "CreateTableBucket", map[string]string{"env": "dev"}, nil, bucketARN)
	require.NoError(t, err)
	require.True(t, allowed)

	allowed, _ = h.authorizeIAMAction(r, []string{"tagged"}, "CreateTableBucket", map[string]string{"env": "prod"}, nil, bucketARN)
	require.False(t, allowed)

	var paired policy.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"s3tables:CreateTableBucket","Resource":"*","Condition":{"StringEquals":{"aws:RequestTag/owner":"${aws:RequestTag/team}"}}}]}`), &paired))
	require.NoError(t, engine.AddPolicy("", "paired", &paired))
	tags := map[string]string{"owner": "data", "team": "data"}
	allowed, err = h.authorizeIAMAction(r, []string{"paired"}, "CreateTableBucket", tags, &PolicyContext{RequestTags: tags, TagKeys: mapKeys(tags)}, bucketARN)
	require.NoError(t, err)
	require.True(t, allowed)
	allowed, _ = h.authorizeIAMAction(r, []string{"paired"}, "CreateTableBucket", map[string]string{"owner": "data", "team": "ops"}, nil, bucketARN)
	require.False(t, allowed)
}

// A claim named like a tag condition key is not a tag: the grant sees only the
// tags the catalog holds, and the claim stays under its jwt: name.
func TestIAMGrantIgnoresClaimedTags(t *testing.T) {
	engine := policy.NewPolicyEngine()
	require.NoError(t, engine.Initialize(&policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
	for name, key := range map[string]string{"tableProd": "aws:ResourceTag/env", "bucketProd": "s3tables:TableBucketTag/env"} {
		var doc policy.PolicyDocument
		require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"s3tables:GetChannel","Resource":"*","Condition":{"StringEquals":{"`+key+`":"prod"}}}]}`), &doc))
		require.NoError(t, engine.AddPolicy("", name, &doc))
	}

	h := &S3TablesHandler{}
	h.SetIAMAuthorizer(policyEngineAuthorizer{engine: engine}, nil)
	claims := map[string]interface{}{"aws:ResourceTag/env": "prod", "s3tables:TableBucketTag/env": "prod"}
	for _, policyName := range []string{"tableProd", "bucketProd"} {
		identity := &struct {
			Name        string
			PolicyNames []string
			Claims      map[string]interface{}
		}{Name: "oidc-user", PolicyNames: []string{policyName}, Claims: claims}
		r := httptest.NewRequest("GET", "/tables/channel", nil).WithContext(s3_constants.SetIdentityInContext(context.Background(), identity))
		r.Header.Set(s3_constants.SeaweedFSPrincipalHeader, "arn:aws:sts::000000000000:assumed-role/oidc/s")
		grant := h.iamGrantFor(r)
		require.NotNil(t, grant)
		tableARN := h.generateTableARN(DefaultAccountID, "b", "ns/t")

		require.False(t, grant("GetChannel", tableARN, &PolicyContext{}), "%s: claimed tag on an untagged table", policyName)
		prod := map[string]string{"env": "prod"}
		require.True(t, grant("GetChannel", tableARN, &PolicyContext{ResourceTags: prod, TableBucketTags: prod}), "%s: catalog tag", policyName)
	}

	ctx := buildIAMRequestContext(nil, claims, nil)
	require.NotContains(t, ctx, "aws:ResourceTag/env")
	require.Equal(t, "prod", ctx["jwt:aws:ResourceTag/env"])
}

// A claim named like a tag condition key is not a tag: a claimed
// aws:RequestTag/env does not satisfy a condition on a request that sends no
// tags, and the claim stays under its jwt: name.
func TestAuthorizeIAMActionIgnoresClaimedTags(t *testing.T) {
	engine := policy.NewPolicyEngine()
	require.NoError(t, engine.Initialize(&policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
	var doc policy.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"s3tables:CreateTableBucket","Resource":"*","Condition":{"StringEquals":{"aws:RequestTag/env":"prod"}}}]}`), &doc))
	require.NoError(t, engine.AddPolicy("", "prodOnly", &doc))
	var kmsDoc policy.PolicyDocument
	require.NoError(t, json.Unmarshal([]byte(`{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"s3tables:CreateTableBucket","Resource":"*","Condition":{"StringEquals":{"s3tables:SSEAlgorithm":"aws:kms"}}}]}`), &kmsDoc))
	require.NoError(t, engine.AddPolicy("", "kmsOnly", &kmsDoc))

	h := &S3TablesHandler{}
	h.SetIAMAuthorizer(policyEngineAuthorizer{engine: engine}, nil)
	claims := map[string]interface{}{"aws:RequestTag/env": "prod", "s3tables:SSEAlgorithm": "aws:kms"}
	identity := &struct {
		Name   string
		Claims map[string]interface{}
	}{Name: "oidc-user", Claims: claims}
	r := httptest.NewRequest("PUT", "/buckets", nil).WithContext(s3_constants.SetIdentityInContext(context.Background(), identity))
	r.Header.Set(s3_constants.SeaweedFSPrincipalHeader, "arn:aws:sts::000000000000:assumed-role/oidc/s")
	bucketARN := h.generateTableBucketARN(DefaultAccountID, "claimed")

	allowed, _ := h.authorizeIAMAction(r, []string{"prodOnly"}, "CreateTableBucket", nil, nil, bucketARN)
	require.False(t, allowed, "a claimed tag stood in for a tag the request did not send")
	allowed, err := h.authorizeIAMAction(r, []string{"prodOnly"}, "CreateTableBucket", map[string]string{"env": "prod"}, nil, bucketARN)
	require.NoError(t, err)
	require.True(t, allowed)
	allowed, _ = h.authorizeIAMAction(r, []string{"kmsOnly"}, "CreateTableBucket", nil, nil, bucketARN)
	require.False(t, allowed, "a claimed s3tables:SSEAlgorithm stood in for the request's")
	allowed, err = h.authorizeIAMAction(r, []string{"kmsOnly"}, "CreateTableBucket", nil, &PolicyContext{SSEAlgorithm: "aws:kms"}, bucketARN)
	require.NoError(t, err)
	require.True(t, allowed)

	ctx := buildIAMRequestContext(nil, claims, nil)
	require.NotContains(t, ctx, "aws:RequestTag/env")
	require.NotContains(t, ctx, "s3tables:SSEAlgorithm")
	require.Equal(t, "prod", ctx["jwt:aws:RequestTag/env"])
}
