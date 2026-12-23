package weed_server

import "context"

type scopeWriteAuthorityKey struct{}

// Only the authenticated interceptor supplies this authority. Proof maps stay
// on each request, so concurrent stream messages never share mutable proofs.
type scopeWriteAuthority struct {
	s  *filerGrpcScope
	sc *scope
}

func (s *filerGrpcScope) withWriteAuthority(ctx context.Context, sc *scope) context.Context {
	return context.WithValue(withScopeKeepOnly(ctx), scopeWriteAuthorityKey{}, &scopeWriteAuthority{s: s, sc: sc})
}

// scopeAllowsMethod reports whether the caller's token may call fullMethod
// itself, so a handler can tell whether a hop that calls it on the token's
// behalf will be admitted. Without a scoped token every method is allowed.
func scopeAllowsMethod(ctx context.Context, fullMethod string) bool {
	authority, _ := ctx.Value(scopeWriteAuthorityKey{}).(*scopeWriteAuthority)
	return authority == nil || authority.sc == nil || authority.sc.methodAllowed(fullMethod)
}

// checkScopeAncestors is checkAncestors under a handler's path locks: the check
// on entry ran before them, and a rename or delete it waited for may have
// removed an ancestor the write would make again.
func checkScopeAncestors(ctx context.Context, m, p string) error {
	authority, _ := ctx.Value(scopeWriteAuthorityKey{}).(*scopeWriteAuthority)
	if authority == nil || authority.sc == nil {
		return nil
	}
	return authority.s.checkAncestors(ctx, authority.sc, m, p)
}

// checkScopeExpiry refuses a handler's work once the scoped token its call was
// admitted with has expired, as the token's stream refuses a message.
func checkScopeExpiry(ctx context.Context) error {
	authority, _ := ctx.Value(scopeWriteAuthorityKey{}).(*scopeWriteAuthority)
	if authority == nil || authority.sc == nil || !authority.sc.expired() {
		return nil
	}
	return scopeExpiredError(authority.sc)
}

// scopeKeepOnlyContextKey marks a handler call admitted for a scoped token.
// It is deliberately unexported so callers cannot manufacture the marker
// through a public context contract; the gRPC scope interceptor is the only
// producer.
type scopeKeepOnlyContextKey struct{}

func withScopeKeepOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, scopeKeepOnlyContextKey{}, true)
}

func scopeKeepOnly(ctx context.Context) bool {
	keepOnly, _ := ctx.Value(scopeKeepOnlyContextKey{}).(bool)
	return keepOnly
}
