package iamapi

import (
	"context"
	"encoding/json"
	"net"
	"net/url"
	"strconv"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// bundleFiler keeps the legacy policy bundle.
type bundleFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu     sync.Mutex
	bundle []byte
}

func (f *bundleFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: "policies.json", Content: f.bundle, Attributes: &filer_pb.FuseAttributes{}}}, nil
}

func (f *bundleFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bundle = req.Entry.Content
	return &filer_pb.UpdateEntryResponse{}, nil
}

// actionsOnlyStore keeps no inline policy documents, as the gRPC store does.
type actionsOnlyStore struct{ credential.CredentialStore }

// A document with a Condition that is there from before does not fail the
// writes of others, and stays; one that a request brings is refused.
func TestUnkeptInlinePolicyDoesNotFailOtherWrites(t *testing.T) {
	conditional := policy_engine.PolicyDocument{}
	const document = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bkt/*",` +
		`"Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}}]}`
	require.NoError(t, json.Unmarshal([]byte(document), &conditional))

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	fake := &bundleFiler{}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, fake)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	configure := &IamS3ApiConfigure{
		option: &IamServerOption{
			Filers:         []pb.ServerAddress{pb.ServerAddress("127.0.0.1:1." + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))},
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
		credentialManager: &credential.CredentialManager{Store: actionsOnlyStore{store}},
	}

	// as GetPolicies hands on what the bundle holds, along with a new policy
	require.NoError(t, configure.PutPolicies(&Policies{
		Policies:            map[string]policy_engine.PolicyDocument{"new": {Version: "2012-10-17"}},
		InlinePolicies:      map[string]map[string]policy_engine.PolicyDocument{"alice": {"old": conditional}},
		GroupInlinePolicies: map[string]map[string]policy_engine.PolicyDocument{"readers": {"old": conditional}},
	}))
	var bundle Policies
	require.NoError(t, json.Unmarshal(fake.bundle, &bundle))
	assert.Contains(t, bundle.InlinePolicies["alice"], "old")
	assert.Contains(t, bundle.GroupInlinePolicies["readers"], "old")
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
