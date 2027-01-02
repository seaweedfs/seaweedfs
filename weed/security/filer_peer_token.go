package security

import (
	"context"
	"errors"
	"sync"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"google.golang.org/grpc/metadata"
)

// A server learns the addresses of others from the master, which does not know
// who registered them. A token sent there names the address it is for, so that
// whoever gets it can not use it on another server. Older servers ignore the name.

// servedPeers has the gRPC addresses that this process registered under.
var servedPeers sync.Map

// ServePeerAddress makes this process accept the tokens that name address, until
// stop is called.
func ServePeerAddress(address string) (stop func()) {
	servedPeers.Store(address, struct{}{})
	return func() { servedPeers.Delete(address) }
}

var errTokenForAnotherServer = errors.New("token is for another server")

func validatePeer(peer string) error {
	if peer == "" {
		return nil
	}
	if _, served := servedPeers.Load(peer); !served {
		return errTokenForAnotherServer
	}
	return nil
}

// Validate is called by jwt when it verifies a token.
func (c SeaweedFilerClaims) Validate() error { return validatePeer(c.Peer) }

// Validate is called by jwt when it verifies a token.
func (c SeaweedFilerAdminClaims) Validate() error { return validatePeer(c.Peer) }

// GenJwtForFilerPeer mints an admin token that only the server at address accepts.
// Returns an empty string if the signing key is not configured.
func GenJwtForFilerPeer(signingKey SigningKey, expiresAfterSec int, address string) EncodedJwt {
	var claims SeaweedFilerClaims
	if expiresAfterSec > 0 {
		claims.ExpiresAt = jwt.NewNumericDate(time.Now().Add(time.Second * time.Duration(expiresAfterSec)))
	}
	return claims.signForPeer(signingKey, address)
}

func (c SeaweedFilerClaims) signForPeer(signingKey SigningKey, address string) EncodedJwt {
	if len(signingKey) == 0 {
		return ""
	}
	c.Peer = address
	encoded, err := jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString([]byte(signingKey))
	if err != nil {
		glog.V(0).Infof("Failed to sign claims %+v: %v", c, err)
		return ""
	}
	return EncodedJwt(encoded)
}

// PeerTokenSigner signs a token for the server at a gRPC address.
type PeerTokenSigner func(address string) EncodedJwt

// ReissueForPeer verifies a token that a caller sent, and returns what signs the
// same claims with the same key for the server it is passed on to. Nil when none
// of the keys verifies the token.
func ReissueForPeer(token EncodedJwt, leeway time.Duration, keys ...SigningKey) PeerTokenSigner {
	if token == "" {
		return nil
	}
	for _, key := range keys {
		if len(key) == 0 {
			continue
		}
		claims := &SeaweedFilerClaims{}
		if parsed, err := DecodeJwtWith(key, nil, token, claims, leeway); err == nil && parsed.Valid {
			return func(address string) EncodedJwt { return claims.signForPeer(key, address) }
		}
	}
	return nil
}

type peerTokenSignerKey struct{}

// WithPeerTokenSigner has the connection that a call goes out on sign its token,
// as only that knows where the call goes: an answer can name another filer.
// It replaces the authorization that ctx has. A nil signer sends none.
func WithPeerTokenSigner(ctx context.Context, signer PeerTokenSigner) context.Context {
	ctx = withFilerCredentials(ctx, nil)
	if signer == nil {
		return ctx
	}
	return context.WithValue(ctx, peerTokenSignerKey{}, signer)
}

func peerTokenSigner(ctx context.Context) PeerTokenSigner {
	signer, _ := ctx.Value(peerTokenSignerKey{}).(PeerTokenSigner)
	return signer
}

// SignForPeer adds the token of a WithPeerTokenSigner context to a call to address,
// or has the token that ctx carries name the filer there, if it was listed.
func SignForPeer(ctx context.Context, address string) context.Context {
	signer := peerTokenSigner(ctx)
	if signer == nil {
		return signContextForListedFiler(ctx, address)
	}
	token := signer(address)
	if token == "" {
		return ctx
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	md.Set("authorization", BearerPrefix+string(token))
	return metadata.NewOutgoingContext(ctx, md)
}
