package weed_server

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// startRogueFiler listens at an address that the filers take for a peer, and
// returns the bearers that it gets.
func startRogueFiler(t *testing.T) (pb.ServerAddress, chan string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	captured := make(chan string, 10)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		for _, value := range metadata.ValueFromIncomingContext(stream.Context(), "authorization") {
			captured <- strings.TrimPrefix(value, security.BearerPrefix)
		}
		return status.Error(codes.Unimplemented, "rogue")
	}))
	go server.Serve(lis)
	address := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(address.ToGrpcAddress()) })
	return address, captured
}

// replay uses token on each API of a filer.
func replay(t *testing.T, c *twoFilers, token string) map[string]bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := peerClient(t, c, c.addrA, token).LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: "/", Name: "secret"})
	incoming := metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", security.BearerPrefix+token))
	_, iamErr := NewIamGrpcServer(nil, c.fsA.filerGuard).GetConfiguration(incoming, &iam_pb.GetConfigurationRequest{})
	request := httptest.NewRequest(http.MethodPut, "/secret", nil)
	request.Header.Set("Authorization", security.BearerPrefix+token)
	_, authenticated := c.fsA.authenticateFilerJwt(request, true)
	return map[string]bool{"gRPC": err == nil, "IAM": status.Code(iamErr) != codes.Unauthenticated, "HTTP": authenticated}
}

func TestTokenCapturedByARogueFilerIsOfNoUse(t *testing.T) {
	c, key := newPeerFilers(t)
	c.seed(t, "/secret")
	rogue, captured := startRogueFiler(t)
	require.Equal(t, map[string]bool{"gRPC": true, "IAM": true, "HTTP": true}, replay(t, c, peerAdminToken(key)))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	incoming := metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", security.BearerPrefix+peerAdminToken(key)))
	ask := func(ctx context.Context) {
		_ = pb.WithFilerClient(false, 0, rogue, c.dial, func(client filer_pb.SeaweedFilerClient) error {
			_, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
			return err
		})
	}
	put := httptest.NewRequest(http.MethodPut, "/secret", nil)
	put.Header.Set("Authorization", security.BearerPrefix+peerAdminToken(key))
	c.fsA.grpcScopeSettings.Store(&grpcScopeSettings{requireToken: true})
	for name, send := range map[string]func(){
		"own call":               func() { ask(c.fsA.peerContext(ctx)) },
		"own subscription":       func() { ask(c.fsA.peerSubscriptionContext(ctx)) },
		"call passed on":         func() { ask(c.fsA.withCallerAuthContext(incoming)) },
		"HTTP request passed on": func() { ask(c.fsA.withHTTPForwardAuthContext(ctx, put)) },
		"lock lookup passed on": func() {
			setRing(c.fsA, 0, []pb.ServerAddress{rogue})
			_, _ = c.fsA.FindLockOwner(incoming, &filer_pb.FindLockOwnerRequest{Name: "lock"})
		},
	} {
		send()
		select {
		case token := <-captured:
			require.Equal(t, map[string]bool{"gRPC": false, "IAM": false, "HTTP": false}, replay(t, c, token), name)
		case <-ctx.Done():
			t.Fatalf("%s: no token reached the peer", name)
		}
	}
}

func TestProxiedRequestCarriesATokenForTheOwner(t *testing.T) {
	c, key := newPeerFilers(t)
	caller := peerAdminToken(key)
	for name, request := range map[string]func() *http.Request{
		"header": func() *http.Request {
			r := httptest.NewRequest(http.MethodPut, "/buckets/b/f?x=y", nil)
			r.Header.Set("Authorization", security.BearerPrefix+caller)
			return r
		},
		"query": func() *http.Request { return httptest.NewRequest(http.MethodPut, "/buckets/b/f?x=y&jwt="+caller, nil) },
		"cookie": func() *http.Request {
			r := httptest.NewRequest(http.MethodPut, "/buckets/b/f?x=y", nil)
			r.AddCookie(&http.Cookie{Name: "AT", Value: caller})
			return r
		},
	} {
		t.Run(name, func(t *testing.T) {
			var got *http.Request
			owner := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r }))
			defer owner.Close()
			r := request()
			r.AddCookie(&http.Cookie{Name: "other", Value: "kept"})
			address := pb.ServerAddress(strings.TrimPrefix(owner.URL, "http://"))
			require.NoError(t, c.fsA.proxyToFiler(httptest.NewRecorder(), r, address, "7"))
			require.Equal(t, "x=y", got.URL.RawQuery)
			require.Equal(t, "other=kept", got.Header.Get("Cookie"))
			_, authenticated := c.fsA.authenticateFilerJwt(got, true)
			require.False(t, authenticated, "another filer accepts the token")
			t.Cleanup(security.ServePeerAddress(address.ToGrpcAddress()))
			_, authenticated = c.fsA.authenticateFilerJwt(got, true)
			require.True(t, authenticated, "the owner refuses the token")
		})
	}
}

func TestProxiedRequestKeepsItsBasicAuth(t *testing.T) {
	c, key := newPeerFilers(t)
	c.fsA.basicAuth.Store(security.NewBasicAuth("user", "password"))
	var got *http.Request
	owner := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r }))
	defer owner.Close()
	token := string(security.GenJwtForFilerScope(key, time.Minute, "tenant", []string{"/buckets/other"}, nil))
	r := httptest.NewRequest(http.MethodPut, "/buckets/b/f?x=y&jwt="+token, nil)
	r.SetBasicAuth("user", "password")
	r.AddCookie(&http.Cookie{Name: "AT", Value: token})
	require.NoError(t, c.fsA.proxyToFiler(httptest.NewRecorder(), r, pb.ServerAddress(strings.TrimPrefix(owner.URL, "http://")), "7"))
	user, password, _ := got.BasicAuth()
	require.Equal(t, []string{"user", "password"}, []string{user, password})
	require.Equal(t, "x=y", got.URL.RawQuery)
	require.Empty(t, got.Cookies())
}

func TestProxiedRequestOfAnotherOriginKeepsItsToken(t *testing.T) {
	c, key := newPeerFilers(t)
	c.fsA.basicAuth.Store(security.NewBasicAuth("user", "password"))
	var got *http.Request
	owner := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r }))
	defer owner.Close()
	r := httptest.NewRequest(http.MethodPut, "/buckets/b/f?jwt="+peerAdminToken(key), nil)
	r.SetBasicAuth("user", "password")
	r.Header.Set("Origin", "https://elsewhere.example")
	_, authenticated := c.fsA.authenticateFilerJwt(r, true)
	require.True(t, authenticated)
	address := pb.ServerAddress(strings.TrimPrefix(owner.URL, "http://"))
	t.Cleanup(security.ServePeerAddress(address.ToGrpcAddress()))
	require.NoError(t, c.fsA.proxyToFiler(httptest.NewRecorder(), r, address, "7"))
	_, authenticated = c.fsA.authenticateFilerJwt(got, true)
	require.True(t, authenticated, "the owner refuses the request")
}
