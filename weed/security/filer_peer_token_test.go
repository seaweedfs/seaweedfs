package security

import (
	"context"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
)

var peerTokenTestKey = SigningKey("peer-token-test-key")

func acceptedAs(token EncodedJwt) map[string]bool {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", BearerPrefix+string(token)))
	_, subscribeErr := CheckGrpcMetadataSubscription(ctx, SigningKey("subscribe-key"), peerTokenTestKey, nil, MethodSubscribeMetadata, time.Minute)
	_, decodeErr := DecodeJwt(peerTokenTestKey, token, &SeaweedFilerClaims{})
	return map[string]bool{
		"admin call":      CheckGrpcAdminToken(ctx, peerTokenTestKey) == nil,
		"filer call":      IsFilerAdminTokenWithLeeway(peerTokenTestKey, nil, token, time.Minute),
		"subscription":    subscribeErr == nil,
		"HTTP API":        decodeErr == nil,
		"passed on again": ReissueForPeer(token, time.Minute, peerTokenTestKey) != nil,
	}
}

func TestPeerTokenIsForOneServer(t *testing.T) {
	ServePeerAddress("this:18888")
	for _, tc := range []struct {
		name  string
		token EncodedJwt
		want  bool
	}{
		{"names no server", GenJwtForFilerAdmin(peerTokenTestKey, 10), true},
		{"names this server", GenJwtForFilerPeer(peerTokenTestKey, 10, "this:18888"), true},
		{"names another server", GenJwtForFilerPeer(peerTokenTestKey, 10, "other:18888"), false},
	} {
		for check, accepted := range acceptedAs(tc.token) {
			if accepted != tc.want {
				t.Errorf("token %s, as %s: accepted=%v, want %v", tc.name, check, accepted, tc.want)
			}
		}
	}
}

func TestReissueForPeerKeepsTheClaims(t *testing.T) {
	ServePeerAddress("next:18888")
	token := GenJwtForFilerScope(peerTokenTestKey, time.Minute, "tenant", []string{"/buckets/a"}, []string{"/buckets/b"})
	signer := ReissueForPeer(token, 0, nil, SigningKey("current-key"), peerTokenTestKey)
	if signer == nil {
		t.Fatal("a token signed with the previous key was not reissued")
	}
	want, got := &SeaweedFilerClaims{}, &SeaweedFilerClaims{}
	if _, err := DecodeJwt(peerTokenTestKey, token, want); err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeJwt(peerTokenTestKey, signer("next:18888"), got); err != nil {
		t.Fatal(err)
	}
	want.Peer = "next:18888"
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reissued claims %+v, want %+v", got, want)
	}
	for name, token := range map[string]EncodedJwt{
		"none":      "",
		"other key": GenJwtForFilerAdmin(SigningKey("another-key"), 10),
		"garbage":   "garbage",
	} {
		if ReissueForPeer(token, 0, peerTokenTestKey) != nil {
			t.Errorf("token %s was reissued", name)
		}
	}
}

func TestPeerTokenSignerIsTheOnlyAuthorization(t *testing.T) {
	admin := func(context.Context) (EncodedJwt, error) { return GenJwtForFilerAdmin(peerTokenTestKey, 10), nil }
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer stale")
	ctx, err := WithFilerToken(WithFilerPeerCredentials(ctx, peerTokenTestKey), admin)
	if err != nil {
		t.Fatal(err)
	}
	if got := metadata.ValueFromOutgoingContext(ctx, "authorization"); len(got) != 0 {
		t.Fatal("a token that names no server was added")
	}
	ctx = WithFilerPingCredentials(ctx, peerTokenTestKey)
	want := metadata.ValueFromOutgoingContext(ctx, "authorization")
	if got := metadata.ValueFromOutgoingContext(SignForPeer(ctx, "other:18888"), "authorization"); len(want) != 1 || !reflect.DeepEqual(got, want) {
		t.Fatal("the signer of an earlier call replaced the token for a ping")
	}
}
