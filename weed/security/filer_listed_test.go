package security

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util/http/client"
	"google.golang.org/grpc/metadata"
)

func sentPeer(t testing.TB, authorization string) string {
	t.Helper()
	token := strings.TrimPrefix(authorization, BearerPrefix)
	ServePeerAddress("listed:18888")
	claims := &SeaweedFilerClaims{}
	if _, err := DecodeJwt(peerTokenTestKey, EncodedJwt(token), claims); err != nil {
		t.Fatalf("token %q: %v", token, err)
	}
	return claims.Peer
}

func TestTokenForAListedFilerNamesIt(t *testing.T) {
	t.Setenv("WEED_JWT_FILER_SIGNING_KEY", string(peerTokenTestKey))
	t.Setenv("WEED_JWT_FILER_SIGNING_GRPC_KEY", string(peerTokenTestKey))
	NoteListedFiler("listed:8888", "listed:18888")

	ctx, err := WithFilerToken(context.Background(), FilerAdminToken)
	if err != nil {
		t.Fatal(err)
	}
	overGrpc := func(address string) string {
		return metadata.ValueFromOutgoingContext(SignForPeer(ctx, address), "authorization")[0]
	}
	overHttp := func(host string) string {
		req, _ := http.NewRequest(http.MethodPut, "http://"+host+"/f", nil)
		req.Header.Set("Authorization", BearerPrefix+string(FilerHTTPToken(true)))
		client.BeforeRequest(req)
		return req.Header.Get("Authorization")
	}
	for name, tc := range map[string]struct{ authorization, want string }{
		"gRPC, listed":          {overGrpc("listed:18888"), "listed:18888"},
		"gRPC, given by hand":   {overGrpc("balancer:18888"), ""},
		"HTTP, listed":          {overHttp("listed:8888"), "listed:18888"},
		"HTTP, given by hand":   {overHttp("balancer:8888"), ""},
		"HTTP, a volume server": {overHttp("listed:8080"), ""},
	} {
		if got := sentPeer(t, tc.authorization); got != tc.want {
			t.Errorf("%s: the token names %q, want %q", name, got, tc.want)
		}
	}
}

func TestTokenOfAnotherKeyIsSentAsItIs(t *testing.T) {
	t.Setenv("WEED_JWT_FILER_SIGNING_KEY", string(peerTokenTestKey))
	t.Setenv("WEED_JWT_FILER_SIGNING_GRPC_KEY", string(peerTokenTestKey))
	NoteListedFiler("listed:8888", "listed:18888")
	for _, authorization := range []string{
		BearerPrefix + string(GenJwtForFilerScope(SigningKey("a-key-of-others"), time.Minute, "tenant", []string{"/a"}, nil)),
		"Basic dXNlcjpwYXNz",
	} {
		ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", authorization)
		got := metadata.ValueFromOutgoingContext(SignForPeer(ctx, "listed:18888"), "authorization")
		if len(got) != 1 || got[0] != authorization {
			t.Errorf("sent %q, want %q", got, authorization)
		}
	}
}

func TestTokenOfAnEndpointKeyNamesTheListedFiler(t *testing.T) {
	t.Setenv("WEED_JWT_FILER_SIGNING_KEY", "")
	t.Setenv("WEED_JWT_FILER_SIGNING_GRPC_KEY", "")
	NoteListedFiler("listed:8888", "listed:18888")
	ServePeerAddress("listed:18888")
	for _, endpoint := range []string{"a", "b"} {
		path := filepath.Join(t.TempDir(), "security.toml")
		config := fmt.Sprintf("[jwt.filer_signing]\nkey = \"%[1]s-shared-key\"\ngrpc_key = \"%[1]s-grpc-key\"\n[jwt.filer_signing.read]\nkey = \"%[1]s-read-key\"\n", endpoint)
		if err := os.WriteFile(path, []byte(config), 0600); err != nil {
			t.Fatal(err)
		}
		token, err := FilerAdminTokenFromFile(path)(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		provider, err := LoadFilerJwtFromFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for key, token := range map[string]EncodedJwt{"grpc": token, "shared": provider(true), "read": provider(false)} {
			for address, want := range map[string]string{"listed:18888": "listed:18888", "balancer:18888": ""} {
				signed := strings.TrimPrefix(signForListedFiler(BearerPrefix+string(token), address), BearerPrefix)
				claims := &SeaweedFilerClaims{}
				if _, err := DecodeJwt(SigningKey(endpoint+"-"+key+"-key"), EncodedJwt(signed), claims); err != nil || claims.Peer != want {
					t.Errorf("endpoint %s, %s key, %s: the token names %q, want %q: %v", endpoint, key, address, claims.Peer, want, err)
				}
			}
		}
	}
}

func BenchmarkSignForListedFiler(b *testing.B) {
	b.Setenv("WEED_JWT_FILER_SIGNING_KEY", string(peerTokenTestKey))
	b.Setenv("WEED_JWT_FILER_SIGNING_GRPC_KEY", string(peerTokenTestKey))
	NoteListedFiler("listed:8888", "listed:18888")
	for name, address := range map[string]string{"listed": "listed:18888", "by hand": "balancer:18888"} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				ctx, _ := WithFilerToken(context.Background(), FilerAdminToken)
				SignForPeer(ctx, address)
			}
		})
	}
}
