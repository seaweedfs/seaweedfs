package iamapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// bundleFiler keeps the legacy policy bundle.
type bundleFiler struct{ *s3tablestest.MemFiler }

func (f bundleFiler) setBundle(t *testing.T, policies Policies) {
	t.Helper()
	content, err := json.Marshal(policies)
	require.NoError(t, err)
	require.NoError(t, filer.SaveInsideFiler(context.Background(), f.Client, filer.IamConfigDirectory, filer.IamPoliciesFile, content))
}

func (f bundleFiler) bundle(t *testing.T) (policies Policies) {
	t.Helper()
	require.NoError(t, json.Unmarshal(f.Get(filer.IamConfigDirectory, filer.IamPoliciesFile).GetContent(), &policies))
	return policies
}

// actionsOnlyStore keeps no inline policy documents, as the gRPC store does.
type actionsOnlyStore struct{ credential.CredentialStore }

func newConfigureWithBundle(t *testing.T, store credential.CredentialStore) (*IamS3ApiConfigure, bundleFiler) {
	t.Helper()
	fake := bundleFiler{s3tablestest.Start(t)}
	return &IamS3ApiConfigure{
		option: &IamServerOption{
			Filers:         []pb.ServerAddress{pb.ServerAddress(strings.Replace(fake.Address, ":", ":1.", 1))},
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
		credentialManager: &credential.CredentialManager{Store: store},
	}, fake
}

// strictStore refuses the managed policies that the PutPolicy of a filer refuses.
type strictStore struct {
	*memory.MemoryStore
	down bool
}

func (s *strictStore) CreatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	if s.down {
		return status.Error(codes.Unavailable, "no filer")
	}
	if !acceptable(document) {
		return status.Error(codes.InvalidArgument, "unsupported policy version: ")
	}
	return s.MemoryStore.CreatePolicy(ctx, name, document)
}

// A managed policy without a version, which earlier releases took, does not fail
// the writes of others. It stays in the bundle until it is deleted.
func TestRefusedManagedPolicyDoesNotFailOtherWrites(t *testing.T) {
	store := &strictStore{MemoryStore: &memory.MemoryStore{}}
	require.NoError(t, store.Initialize(nil, ""))
	configure, fake := newConfigureWithBundle(t, store)
	old := samplePolicyDocument("arn:aws:s3:::bkt")
	old.Version = ""
	fake.setBundle(t, Policies{Policies: map[string]policy_engine.PolicyDocument{"old": old}})
	require.NoError(t, configure.moveLegacyPolicies(context.Background(), ""))

	var policies Policies
	require.NoError(t, configure.GetPolicies(&policies))
	require.Contains(t, policies.Policies, "old")
	policies.Policies["new"] = samplePolicyDocument("arn:aws:s3:::bkt")
	require.NoError(t, configure.PutPolicies(&policies))

	stored, err := store.GetPolicies(context.Background())
	require.NoError(t, err)
	assert.Contains(t, stored, "new")
	assert.NotContains(t, stored, "old")
	policies = Policies{}
	require.NoError(t, configure.GetPolicies(&policies))
	assert.Contains(t, policies.Policies, "old")

	store.down = true
	assert.Error(t, configure.moveLegacyPolicies(context.Background(), ""), "the filer did not refuse the old policy")
	store.down = false

	delete(policies.Policies, "old")
	require.NoError(t, configure.PutPolicies(&policies))
	policies = Policies{}
	require.NoError(t, configure.GetPolicies(&policies))
	assert.NotContains(t, policies.Policies, "old")

	store.down = true
	policies.Policies["newer"] = samplePolicyDocument("arn:aws:s3:::bkt")
	assert.Error(t, configure.PutPolicies(&policies), "a valid policy that is not stored")
}

// Nothing would evaluate the policy, so the request must not seem to have worked.
func TestGroupPolicyThatTheStoreCannotKeepIsRefused(t *testing.T) {
	s, store := newChangingServer(t, readWriteActions)
	s.cm.Store = actionsOnlyStore{store}
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("Action=PutGroupPolicy&GroupName=uploaders&PolicyName=p&PolicyDocument="+url.QueryEscape(uploadPolicy)))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	s.DoActions(rr, req)
	require.Equal(t, http.StatusBadRequest, rr.Code, rr.Body)
	require.Contains(t, rr.Body.String(), "InvalidInput")
	require.Contains(t, rr.Body.String(), "managed policy")
	require.Empty(t, store.updated)
	kept, err := store.GetGroupInlinePolicy(context.Background(), "uploaders", "p")
	require.NoError(t, err)
	require.Equal(t, policyDocument(t, readWritePolicy), *kept)
}

// A document with a Condition that is there from before does not fail the
// writes of others, and stays; one that a request brings is refused.
func TestUnkeptInlinePolicyDoesNotFailOtherWrites(t *testing.T) {
	conditional := policy_engine.PolicyDocument{}
	const document = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*",` +
		`"Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}]}`
	require.NoError(t, json.Unmarshal([]byte(document), &conditional))

	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	configure, fake := newConfigureWithBundle(t, actionsOnlyStore{store})

	// as GetPolicies hands on what the bundle holds, along with a new policy
	require.NoError(t, configure.PutPolicies(&Policies{
		Policies:            map[string]policy_engine.PolicyDocument{"new": {Version: "2012-10-17"}},
		InlinePolicies:      map[string]map[string]policy_engine.PolicyDocument{"alice": {"old": conditional}},
		GroupInlinePolicies: map[string]map[string]policy_engine.PolicyDocument{"readers": {"old": conditional, "plain": {Version: "2012-10-17"}}},
	}))
	bundle := fake.bundle(t)
	assert.Contains(t, bundle.InlinePolicies["alice"], "old")
	assert.Contains(t, bundle.GroupInlinePolicies["readers"], "old")
	assert.Contains(t, bundle.GroupInlinePolicies["readers"], "plain", "no actions stand in for a policy of a group")
	assert.Empty(t, bundle.Policies)

	identities := s3api.NewIdentityAccessManagementWithStore(&s3api.S3ApiServerOption{}, nil, "memory")
	t.Cleanup(identities.Shutdown)
	identities.GetCredentialManager().Store = actionsOnlyStore{store}
	saver := &mockIamS3ApiConfig{}
	iama := &IamApiServer{s3ApiConfig: saver, iam: identities}
	s3cfg := &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{{Name: "alice"}}, Groups: []*iam_pb.Group{{Name: "readers"}}}
	values := url.Values{"UserName": {"alice"}, "GroupName": {"readers"}, "PolicyName": {"p"}, "PolicyDocument": {document}}

	_, userErr := iama.PutUserPolicy(s3cfg, values)
	require.NotNil(t, userErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, userErr.Code)
	_, groupErr := iama.PutGroupPolicy(s3cfg, values)
	require.NotNil(t, groupErr)
	assert.Equal(t, iam.ErrCodeInvalidInputException, groupErr.Code)
	assert.Empty(t, saver.policies.InlinePolicies)
	assert.Empty(t, saver.policies.GroupInlinePolicies)
}

// A policy that the actions do not stand for would do nothing, or only a part of what it says.
func TestInlinePolicyThatActionsCannotSayIsRefused(t *testing.T) {
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	identities := s3api.NewIdentityAccessManagementWithStore(&s3api.S3ApiServerOption{}, nil, "memory")
	t.Cleanup(identities.Shutdown)
	identities.GetCredentialManager().Store = actionsOnlyStore{store}
	iama := &IamApiServer{iam: identities}
	for statement, refused := range map[string]bool{
		`"Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*"`:                 false,
		`"Action":"sts:AssumeRole","Resource":"*"`:                                true,
		`"Action":["s3:GetObject","iam:GetUser"],"Resource":"arn:aws:s3:::bkt/*"`: true,
		`"Action":"s3:GetObject","NotResource":"arn:aws:s3:::secrets/*"`:          true,
	} {
		submitted := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",` + statement + `}]}`
		document, err := GetPolicyDocument(&submitted)
		require.NoError(t, err)
		iamErr := iama.checkInlinePolicy(document)
		require.Equal(t, refused, iamErr != nil, statement)
		if refused {
			assert.Equal(t, iam.ErrCodeInvalidInputException, iamErr.Code, statement)
		}
	}
}
