package weed_server

import (
	"bytes"
	"context"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

// peerContext authenticates an RPC the filer makes on its own behalf. Resolve
// the key when sending each attempt, so pooled connections do not retain either
// a token or the authority of a previous caller. Sign with the key filesystem
// gRPC verifies, so a dedicated grpc_key works alone and peers without the
// shared-key admin fallback still accept the token.
func (fs *FilerServer) peerContext(ctx context.Context) context.Context {
	return security.WithFilerPeerCredentials(ctx, fs.peerSigningKey())
}

// peerPingContext is peerContext for asking a peer for the time. The tokens of
// peerContext go by the clock of this host, which may be the one that is wrong.
func (fs *FilerServer) peerPingContext(ctx context.Context) context.Context {
	return security.WithFilerPingCredentials(ctx, fs.peerSigningKey())
}

func (fs *FilerServer) peerSigningKey() (key security.SigningKey) {
	if fs.filerGuard != nil {
		key, _ = fs.grpcScopeVerificationKeys()
	}
	return key
}

// filerKeys returns the keys of which a filer of this cluster has at least one,
// also while they are replaced.
func (fs *FilerServer) filerKeys() (keys []security.SigningKey) {
	if fs.filerGuard == nil {
		return nil
	}
	key, previous := fs.grpcScopeVerificationKeys()
	sharedKey, previousSharedKey := fs.filerGuard.VerificationKeys(true)
	for _, k := range []security.SigningKey{key, previous, sharedKey, previousSharedKey} {
		if len(k) > 0 && !slices.ContainsFunc(keys, func(known security.SigningKey) bool { return bytes.Equal(known, k) }) {
			keys = append(keys, k)
		}
	}
	return keys
}

// peerProofKeys has peers prove that they have one of the filerKeys where every
// call has to have a token.
func (fs *FilerServer) peerProofKeys() []security.SigningKey {
	if settings := fs.grpcScopeSettings.Load(); settings == nil || !settings.requireToken {
		return nil
	}
	return fs.filerKeys()
}

// peerSubscriptionContext prefers the shared key for metadata subscriptions:
// older filers verify subscription admin tokens only with that key.
func (fs *FilerServer) peerSubscriptionContext(ctx context.Context) context.Context {
	var key security.SigningKey
	if fs.filerGuard != nil {
		key = fs.filerGuard.SigningKey()
	}
	if len(key) == 0 {
		return fs.peerContext(ctx)
	}
	return security.WithFilerPeerCredentials(ctx, key)
}

func (fs *FilerServer) newLockClient() *cluster.LockClient {
	client := cluster.NewLockClient(fs.grpcDialOption, fs.option.Host)
	client.RequestContext = fs.peerContext
	return client
}
