package mount

import (
	"context"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

// filerTokenPollInterval is how often an open metadata subscription checks
// its token source for a replacement. Tests shorten it.
var filerTokenPollInterval = time.Second

// subscriptionCredentials opens each metadata subscription attempt with the
// token current at that moment, and ends the attempt once the source holds a
// different one, so the follow resubscribes from its checkpoint instead of
// running on with the old token until the filer ends the stream at expiry. A
// replacement must therefore reach the file before the old token expires;
// without one, the filer's end of the stream takes the gap path as before.
//
// Cached listings survive a replacement whose grant covers the old one. When
// the new token may show less, or either cannot be decoded, they are
// distrusted as after a gap, the kernel's copies included, so no listing the
// old grant showed outlives it.
//
// Each attempt also works out again which parents of the granted prefixes the
// mount makes up. When the prefixes below its root changed, in either
// direction, every listing is read again too, so that their folders appear and
// disappear. Such a mount subscribes to the prefixes instead of its root, which
// the filer would refuse.
// A readdir already under way on an open handle finishes from what it read.
// Nil without a token source.
func (wfs *WFS) subscriptionCredentials() meta_cache.SubscriptionCredentials {
	source := wfs.option.FilerTokenSource
	if source == nil {
		return nil
	}
	// Attempts run one at a time, on the subscription goroutine.
	var previous security.EncodedJwt
	return func(ctx context.Context) (security.FilerTokenSource, []string, <-chan struct{}, error) {
		token, err := source(ctx)
		if err != nil {
			return nil, nil, nil, err
		}
		parents := newGrantedParents(wfs.option.FilerMountRootPath, token)
		if before := wfs.parents.Swap(parents); !parents.equal(before) {
			glog.V(0).Infof("filer token grants other prefixes below %s: reading cached listings again", wfs.option.FilerMountRootPath)
			wfs.distrustCachedListings()
		} else if previous != "" && !security.FilerTokenGrantCovers(previous, token) {
			glog.V(0).Infof("filer token grant may have narrowed: reading cached listings again")
			wfs.distrustCachedListings()
		}
		previous = token
		refresh := make(chan struct{})
		go watchFilerToken(ctx, source, token, refresh)
		var prefixes []string
		if parents != nil {
			prefixes = parents.prefixes
		}
		return func(context.Context) (security.EncodedJwt, error) { return token, nil }, prefixes, refresh, nil
	}
}

// watchFilerToken closes refresh once source holds a token other than token.
// A failed read leaves the open stream alone: its authority was fixed when it
// opened, and the next attempt fails closed if the file is still unreadable.
func watchFilerToken(ctx context.Context, source security.FilerTokenSource, token security.EncodedJwt, refresh chan<- struct{}) {
	ticker := time.NewTicker(filerTokenPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if current, err := source(ctx); err == nil && current != token {
				close(refresh)
				return
			}
		}
	}
}

// filerTokenExpiry is when token expires by its own claims, zero when it does
// not say or cannot be decoded.
func filerTokenExpiry(token security.EncodedJwt) time.Time {
	if claims, ok := security.FilerTokenClaims(token); ok && claims.ExpiresAt != nil {
		return claims.ExpiresAt.Time
	}
	return time.Time{}
}

// filerTokenScoped reports whether the filer scopes the mount's current
// token, as it does one with path grants or a method list. A token that
// cannot be read or decoded counts as scoped.
func (wfs *WFS) filerTokenScoped() bool {
	token, err := wfs.option.FilerTokenSource(context.Background())
	if err != nil {
		return true
	}
	claims, ok := security.FilerTokenClaims(token)
	return !ok || claims.IsScoped() || len(claims.AllowedMethods) > 0
}
