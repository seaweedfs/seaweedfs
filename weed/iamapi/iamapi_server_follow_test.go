package iamapi

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/filer_etc"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	followAdminKey    = "AKIATESTFAKEADMIN0001"
	followAdminSecret = "testAdminSecretFake0000000000000000000000"
)

// iamEventFiler sends each directory received on changes to its subscriber as
// one event, and has its identities and roles. It has nothing else.
type iamEventFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	changes    chan string
	identities []*filer_pb.Entry
	roles      []*filer_pb.Entry
}

func (f *iamEventFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Directory == filer.IamConfigDirectory+"/roles" {
		for _, entry := range f.roles {
			if entry.Name == req.Name {
				return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
			}
		}
	}
	return &filer_pb.LookupDirectoryEntryResponse{}, nil
}

// CreateEntry takes the legacy policies file that is written along.
func (f *iamEventFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *iamEventFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	entries := f.identities
	if req.Directory == filer.IamConfigDirectory+"/roles" {
		entries = f.roles
	} else if req.Directory != filer.IamConfigDirectory+"/"+filer_etc.IamIdentitiesDirectory {
		return nil
	}
	if req.StartFromFileName != "" {
		return nil
	}
	for _, entry := range entries {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func (f *iamEventFiler) SubscribeMetadata(_ *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case dir := <-f.changes:
			if err := stream.Send(&filer_pb.SubscribeMetadataResponse{
				Directory:         dir,
				EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "changed.json"}},
				TsNs:              time.Now().UnixNano(),
			}); err != nil {
				return err
			}
		}
	}
}

func startIamEventFiler(t *testing.T, identities ...*filer_pb.Entry) (*iamEventFiler, *grpc.Server, pb.ServerAddress) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	// Unbuffered: a send returns once there is a subscriber to take it.
	eventFiler := &iamEventFiler{changes: make(chan string), identities: identities}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, eventFiler)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	return eventFiler, grpcServer, pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port)
}

func newStandaloneTestServer(t *testing.T, store credential.CredentialStoreTypeName, filers ...pb.ServerAddress) (*httptest.Server, *credential.CredentialManager) {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")

	router := mux.NewRouter().SkipClean(true)
	iama, err := NewIamApiServerWithStore(router, &IamServerOption{
		Filers:         filers,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, string(store))
	require.NoError(t, err)
	t.Cleanup(iama.Shutdown)

	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	return server, iama.iam.GetCredentialManager()
}

func followAdmin() *iam_pb.Identity {
	return &iam_pb.Identity{
		Name:        "iam_admin",
		Actions:     []string{"Admin"},
		Credentials: []*iam_pb.Credential{{AccessKey: followAdminKey, SecretKey: followAdminSecret}},
	}
}

// waitForListUsers polls until the admin key gets the status.
func waitForListUsers(t *testing.T, serverURL string, status int) {
	t.Helper()
	for {
		resp := postSignedIamAction(t, serverURL, followAdminKey, followAdminSecret, "", "Action=ListUsers")
		resp.Body.Close()
		if resp.StatusCode == status {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStandaloneIamRequiresSignatureWithoutIdentities(t *testing.T) {
	_, _, address := startIamEventFiler(t)
	server, cm := newStandaloneTestServer(t, credential.StoreTypeMemory, address)

	resp, err := http.PostForm(server.URL+"/", url.Values{"Action": {"CreateUser"}, "UserName": {"alice"}})
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusForbidden, resp.StatusCode)

	resp = postSignedIamAction(t, server.URL, "AKIATESTFAKEUNKNOWN01", "notASecretAnyoneConfigured", "", "Action=CreateUser&UserName=alice")
	assert.Equal(t, http.StatusForbidden, resp.StatusCode)

	users, err := cm.ListUsers(context.Background())
	require.NoError(t, err)
	assert.Empty(t, users)
}

func TestStandaloneIamFollowsIdentitiesChangedElsewhere(t *testing.T) {
	eventFiler, _, address := startIamEventFiler(t)
	server, cm := newStandaloneTestServer(t, credential.StoreTypeMemory, address)

	require.NoError(t, cm.CreateUser(context.Background(), followAdmin()))
	eventFiler.changes <- filer.IamConfigDirectory + "/identities"
	waitForListUsers(t, server.URL, http.StatusOK)

	require.NoError(t, cm.DeleteAccessKey(context.Background(), "iam_admin", followAdminKey))
	eventFiler.changes <- filer.IamConfigDirectory + "/identities"
	waitForListUsers(t, server.URL, http.StatusForbidden)
}

// The identities are read from the filer that is followed by now.
func TestStandaloneIamMovesToTheNextFiler(t *testing.T) {
	content, err := json.Marshal(followAdmin())
	require.NoError(t, err)
	_, firstServer, first := startIamEventFiler(t)
	second, _, secondAddress := startIamEventFiler(t, &filer_pb.Entry{Name: "iam_admin.json", Content: content})
	server, _ := newStandaloneTestServer(t, credential.StoreTypeFilerEtc, first, secondAddress)

	resp := postSignedIamAction(t, server.URL, followAdminKey, followAdminSecret, "", "Action=ListUsers")
	require.Equal(t, http.StatusForbidden, resp.StatusCode)

	firstServer.Stop()
	second.changes <- filer.IamConfigDirectory + "/" + filer_etc.IamIdentitiesDirectory
	waitForListUsers(t, server.URL, http.StatusOK)
}

func TestStandaloneIamKeepsPolicyOfARole(t *testing.T) {
	eventFiler, _, address := startIamEventFiler(t)
	eventFiler.roles = []*filer_pb.Entry{{Name: "app.json", Content: []byte(`{"roleName":"app","attachedPolicies":["read-all"]}`)}}
	server, cm := newStandaloneTestServer(t, credential.StoreTypeMemory, address)
	ctx := context.Background()
	require.NoError(t, cm.CreateUser(ctx, followAdmin()))
	eventFiler.changes <- filer.IamConfigDirectory + "/identities"
	waitForListUsers(t, server.URL, http.StatusOK)

	for _, name := range []string{"read-all", "unused"} {
		require.NoError(t, cm.PutPolicy(ctx, name, policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
			Effect:   policy_engine.PolicyEffectAllow,
			Action:   policy_engine.NewStringOrStringSlice("s3:GetObject"),
			Resource: policy_engine.NewStringOrStringSlicePtr("*"),
		}}}))
	}
	for name, want := range map[string]int{"read-all": http.StatusConflict, "unused": http.StatusOK} {
		resp := postSignedIamAction(t, server.URL, followAdminKey, followAdminSecret, "", "Action=DeletePolicy&PolicyArn=arn:aws:iam:::policy/"+name)
		assert.Equal(t, want, resp.StatusCode, name)
	}
	names, err := cm.ListPolicyNames(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"read-all"}, names)
}
