package s3api

import (
	"context"
	"net/url"
	"testing"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// racingPolicyStore has another server create a policy once its name was found to be free.
type racingPolicyStore struct {
	*memory.MemoryStore
	createByOther func()
}

func (s *racingPolicyStore) CreatePolicyWithDetails(ctx context.Context, name string, document policy_engine.PolicyDocument, details credential.PolicyDetails) error {
	s.createByOther()
	return s.MemoryStore.CreatePolicyWithDetails(ctx, name, document, details)
}

func TestCreatePolicyKeepsTheOneOfAnotherServer(t *testing.T) {
	ctx := context.Background()
	store := &racingPolicyStore{MemoryStore: &memory.MemoryStore{}}
	require.NoError(t, store.Initialize(nil, ""))
	store.createByOther = func() {
		assert.NoError(t, store.MemoryStore.CreatePolicyWithDetails(ctx, "p", policy_engine.PolicyDocument{Version: "2012-10-17"}, credential.PolicyDetails{Description: "first"}))
	}
	api := &EmbeddedIamApi{credentialManager: &credential.CredentialManager{Store: store}}
	_, iamErr := api.CreatePolicy(ctx, url.Values{"PolicyName": {"p"}, "Description": {"second"}, "PolicyDocument": {
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::*"}]}`}})
	require.NotNil(t, iamErr)
	assert.Equal(t, iam.ErrCodeEntityAlreadyExistsException, iamErr.Code)
	stored, err := store.GetPolicy(ctx, "p")
	require.NoError(t, err)
	assert.Empty(t, stored.Statement)
	details, err := store.GetPolicyDetails(ctx, "p")
	require.NoError(t, err)
	assert.Equal(t, "first", details.Description)
}
