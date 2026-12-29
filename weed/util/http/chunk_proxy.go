package http

import (
	"fmt"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ProxyChunkIdParam is the query parameter a filer reads to serve one chunk
// from the volume server holding it, for callers that cannot reach volume
// servers directly.
const ProxyChunkIdParam = "proxyChunkId"

// VolumeNotLocalHeader marks a volume server's 404 answer that it does not hold
// the volume: the 404 says nothing about the needle. Its value tells whether
// another server may hold the volume: VolumeNotLocalValue when this server did
// not ask the master (a forwarded read or -readMode=local), and
// VolumeNoLocationValue when the master listed no other server for it.
const VolumeNotLocalHeader = "X-Volume-Not-Local"

const (
	// VolumeNotLocalValue marks a 404 from a server that does not hold the
	// volume, but did not ask the master whether another server does: another
	// server may still hold it.
	VolumeNotLocalValue = "true"
	// VolumeNoLocationValue marks a 404 for a volume the master has no other
	// location for: no server holds it.
	VolumeNoLocationValue = "no-location"
)

var (
	filerSigningKey            security.SigningKey
	filerSigningKeyExpires     int
	filerReadSigningKey        security.SigningKey
	filerReadSigningKeyExpires int
	loadFilerJwtConfigOnce     sync.Once
)

func loadFilerJwtConfig() {
	v := util.GetViper()
	filerSigningKey = security.SigningKey(v.GetString("jwt.filer_signing.key"))
	filerSigningKeyExpires = v.GetInt("jwt.filer_signing.expires_after_seconds")
	if filerSigningKeyExpires == 0 {
		filerSigningKeyExpires = 10
	}
	filerReadSigningKey = security.SigningKey(v.GetString("jwt.filer_signing.read.key"))
	filerReadSigningKeyExpires = v.GetInt("jwt.filer_signing.read.expires_after_seconds")
	if filerReadSigningKeyExpires == 0 {
		filerReadSigningKeyExpires = 60
	}
}

// JwtForFilerServer generates a JWT for the filer's HTTP API if jwt.filer_signing
// is configured for that access level, the way filer.JwtForVolumeServer does for
// volume servers. Empty when the key is unset, which is also when the filer
// serves the request unsigned.
func JwtForFilerServer(isWrite bool) string {
	loadFilerJwtConfigOnce.Do(loadFilerJwtConfig)
	if isWrite {
		return string(security.GenJwtForFilerServer(filerSigningKey, filerSigningKeyExpires))
	}
	return string(security.GenJwtForFilerServer(filerReadSigningKey, filerReadSigningKeyExpires))
}

// WithFilerBasicAuth returns a provider that sends basic, a filer's
// [filer.basic_auth] credentials, for an access level that provider (or
// jwt.filer_signing when provider is nil) has no signing key for.
func WithFilerBasicAuth(provider security.FilerJwtProvider, basic security.EncodedJwt) security.FilerJwtProvider {
	if basic == "" {
		return provider
	}
	return func(isWrite bool) security.EncodedJwt {
		var token security.EncodedJwt
		if provider != nil {
			token = provider(isWrite)
		} else {
			token = security.EncodedJwt(JwtForFilerServer(isWrite))
		}
		if token == "" {
			return basic
		}
		return token
	}
}

// ProxyChunkUrl builds the request that reads or writes one chunk through a
// filer instead of the volume server holding it.
func ProxyChunkUrl(filerAddress string, fileId string) string {
	return fmt.Sprintf("http://%s/?%s=%s", filerAddress, ProxyChunkIdParam, fileId)
}

// IsProxyChunkUrl reports whether a chunk URL addresses a filer's chunk proxy
// rather than a volume server. Such a request is authorized by the filer, which
// attaches the volume credential itself, so the token it carries is a filer one.
func IsProxyChunkUrl(urlString string) bool {
	return strings.Contains(urlString, ProxyChunkIdParam+"=")
}
