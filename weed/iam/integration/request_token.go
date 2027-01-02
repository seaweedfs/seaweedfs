package integration

import (
	"context"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
)

type requestTokenKey struct{}

// requestToken has what is known about the session token of a request. It does not
// keep an accepted session, which can expire or be revoked while the request runs.
type requestToken struct {
	mu      sync.Mutex
	token   string
	issued  bool
	oidc    bool
	refused error
}

// WithRequestToken lets the checks of a request share what they find out about its
// session token, so that one which is not valid is not decoded for each object.
func WithRequestToken(ctx context.Context) context.Context {
	return context.WithValue(ctx, requestTokenKey{}, &requestToken{})
}

// lockRequestToken returns what is known about token. The caller unlocks it.
func (m *IAMManager) lockRequestToken(ctx context.Context, token string) *requestToken {
	known, ok := ctx.Value(requestTokenKey{}).(*requestToken)
	if !ok {
		known = &requestToken{}
	}
	known.mu.Lock()
	if known.token != token {
		known.token, known.refused = token, nil
		known.issued, known.oidc = m.stsService.IsIssuer(token), isOIDCToken(token)
	}
	return known
}

// tokenOrigin tells whether token names the STS service as its issuer, and whether it
// is one of an identity provider. Neither is verified.
func (m *IAMManager) tokenOrigin(ctx context.Context, token string) (issued, oidc bool) {
	known := m.lockRequestToken(ctx, token)
	defer known.mu.Unlock()
	return known.issued, known.oidc
}

func (m *IAMManager) validateSessionToken(ctx context.Context, token string) (*sts.SessionInfo, error) {
	known := m.lockRequestToken(ctx, token)
	defer known.mu.Unlock()
	if known.refused != nil {
		return nil, known.refused
	}
	session, err := m.stsService.ValidateSessionToken(ctx, token)
	known.refused = err
	return session, err
}
