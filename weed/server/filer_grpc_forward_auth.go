package weed_server

import (
	"context"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc/metadata"
)

// withCallerAuthContext carries the caller's bearer to the next filer hop.
// It deliberately copies only authorization, and RequireBucketKey and
// BucketInodeKey, which can only refuse a write; filer-owned calls use
// peerContext instead and therefore never inherit a caller's authority.
// The next filer gets the bearer signed anew for it, and can not use it elsewhere.
func (fs *FilerServer) withCallerAuthContext(ctx context.Context) context.Context {
	if filer_pb.BucketRequired(ctx) {
		ctx = filer_pb.WithBucketRequired(ctx)
	}
	if inode := filer_pb.BucketInode(ctx); inode != 0 {
		ctx = filer_pb.WithBucketInode(ctx, inode)
	}
	if fs.grpcScope != nil {
		if raw, err := bearerFromMetadata(ctx); err == nil {
			if signer := fs.grpcScope.reissueForPeer(security.EncodedJwt(raw)); signer != nil {
				return security.WithPeerTokenSigner(ctx, signer)
			}
		}
	}
	incoming, _ := metadata.FromIncomingContext(ctx)
	return withAuthorizationValues(ctx, incoming.Get("authorization"))
}

// withHTTPBearerContext adapts the bearer already authenticated on an HTTP
// request to the metadata form used by the outgoing filer RPC. An absent
// bearer remains absent, preserving tokenless compatibility when require-mode
// is disabled and allowing require-mode to reject it at the receiver.
func withHTTPBearerContext(ctx context.Context, token security.EncodedJwt) context.Context {
	if token == "" {
		return withAuthorizationValues(ctx, nil)
	}
	return withAuthorizationValues(ctx, []string{security.BearerPrefix + string(token)})
}

// withHTTPForwardAuthContext carries an HTTP caller's bearer only when
// require-mode is enabled. In the compatibility mode,
// explicitly remove authorization so a stale token from an outer call cannot
// change the request's existing tokenless behavior.
func (fs *FilerServer) withHTTPForwardAuthContext(ctx context.Context, r *http.Request) context.Context {
	var token security.EncodedJwt
	if settings := fs.grpcScopeSettings.Load(); settings != nil && settings.requireToken {
		token = security.GetJwt(r)
		if signer := fs.reissueHTTPForPeer(token, true); signer != nil {
			return security.WithPeerTokenSigner(ctx, signer)
		}
	}
	return withHTTPBearerContext(ctx, token)
}

// reissueHTTPForPeer is security.ReissueForPeer for what authenticateFilerJwt accepts.
func (fs *FilerServer) reissueHTTPForPeer(token security.EncodedJwt, isWrite bool) security.PeerTokenSigner {
	if fs.filerGuard == nil {
		return nil
	}
	key, previous := fs.filerGuard.VerificationKeys(isWrite)
	return security.ReissueForPeer(token, 0, key, previous)
}

func withAuthorizationValues(ctx context.Context, values []string) context.Context {
	ctx = security.WithPeerTokenSigner(ctx, nil)
	outgoing, ok := metadata.FromOutgoingContext(ctx)
	if len(values) == 0 {
		if !ok || len(outgoing.Get("authorization")) == 0 {
			return ctx
		}
		outgoing = outgoing.Copy()
		delete(outgoing, "authorization")
		return metadata.NewOutgoingContext(ctx, outgoing)
	}
	if outgoing == nil {
		outgoing = metadata.MD{}
	} else {
		outgoing = outgoing.Copy()
	}
	// A context may already carry a metadata value from a caller or an earlier
	// forwarding helper. Replace it so the next hop sees exactly the caller's
	// original authorization values, never a duplicate or an admin token.
	delete(outgoing, "authorization")
	outgoing.Set("authorization", values...)
	return metadata.NewOutgoingContext(ctx, outgoing)
}
