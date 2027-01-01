package iamapi

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	followAdminKey    = "AKIATESTFAKEADMIN0001"
	followAdminSecret = "testAdminSecretFake0000000000000000000000"
)

// iamEventFiler serves metadata subscriptions only. It sends each directory
// received on changes to the subscriber as one event.
type iamEventFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	changes chan string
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

// newStandaloneTestServer starts the server with an empty credential store.
// Its filers are the unreachable ones and then one that serves changes.
func newStandaloneTestServer(t *testing.T, unreachable ...pb.ServerAddress) (*httptest.Server, *credential.CredentialManager, chan<- string) {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	// Unbuffered: a send returns once there is a subscriber to take it.
	eventFiler := &iamEventFiler{changes: make(chan string)}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, eventFiler)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	router := mux.NewRouter().SkipClean(true)
	iama, err := NewIamApiServerWithStore(router, &IamServerOption{
		Filers:         append(unreachable, listenerAddress(listener)),
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, string(credential.StoreTypeMemory))
	require.NoError(t, err)
	t.Cleanup(iama.Shutdown)

	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	return server, iama.iam.GetCredentialManager(), eventFiler.changes
}

func listenerAddress(listener net.Listener) pb.ServerAddress {
	return pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port)
}

func createFollowAdmin(t *testing.T, cm *credential.CredentialManager) {
	t.Helper()
	require.NoError(t, cm.CreateUser(context.Background(), &iam_pb.Identity{
		Name:        "iam_admin",
		Actions:     []string{"Admin"},
		Credentials: []*iam_pb.Credential{{AccessKey: followAdminKey, SecretKey: followAdminSecret}},
	}))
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
	server, cm, _ := newStandaloneTestServer(t)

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
	server, cm, changes := newStandaloneTestServer(t)

	createFollowAdmin(t, cm)
	changes <- filer.IamConfigDirectory + "/identities"
	waitForListUsers(t, server.URL, http.StatusOK)

	require.NoError(t, cm.DeleteAccessKey(context.Background(), "iam_admin", followAdminKey))
	changes <- filer.IamConfigDirectory + "/identities"
	waitForListUsers(t, server.URL, http.StatusForbidden)
}

func TestStandaloneIamFollowsTheNextFiler(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	unreachable := listenerAddress(listener)
	require.NoError(t, listener.Close())

	server, cm, changes := newStandaloneTestServer(t, unreachable)

	createFollowAdmin(t, cm)
	changes <- filer.IamConfigDirectory + "/identities"
	waitForListUsers(t, server.URL, http.StatusOK)
}
