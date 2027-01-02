package sts

import (
	"context"
	"maps"
)

type trustRequestKey struct{}

// WithTrustRequest hands the condition keys of the request for a role, such as
// aws:SourceIp and sts:ExternalId, to the trust policy evaluations under ctx.
// For the session a user assumed for itself they include aws:username.
func WithTrustRequest(ctx context.Context, conditions map[string]interface{}) context.Context {
	return context.WithValue(ctx, trustRequestKey{}, conditions)
}

// TrustRequest returns a copy of the keys WithTrustRequest put in ctx, for the
// evaluation to add those of the principal.
func TrustRequest(ctx context.Context) map[string]interface{} {
	requestContext := make(map[string]interface{})
	conditions, _ := ctx.Value(trustRequestKey{}).(map[string]interface{})
	maps.Copy(requestContext, conditions)
	return requestContext
}

type requestedSessionKey struct{}

// WithRequestedSession adds the name and the duration of the session that is
// asked for to the keys WithTrustRequest put in ctx. The first call for a
// request decides them, so a duration capped on the way to the STS service is
// not what its trust policy sees.
func WithRequestedSession(ctx context.Context, name string, durationSeconds *int64) context.Context {
	if ctx.Value(requestedSessionKey{}) != nil {
		return ctx
	}
	conditions := TrustRequest(ctx)
	if name != "" {
		conditions["sts:RoleSessionName"] = name
	}
	if durationSeconds != nil {
		conditions["sts:DurationSeconds"] = *durationSeconds
	}
	return context.WithValue(WithTrustRequest(ctx, conditions), requestedSessionKey{}, true)
}

// RequestedSession reports whether WithRequestedSession decided the session
// keys of ctx, so an omitted duration stays omitted.
func RequestedSession(ctx context.Context) bool {
	return ctx.Value(requestedSessionKey{}) != nil
}

type callerSessionKey struct{}

// WithCallerSession hands the verified session that a request for a role was signed with
// to the trust policy evaluations under ctx.
func WithCallerSession(ctx context.Context, session *SessionInfo) context.Context {
	return context.WithValue(ctx, callerSessionKey{}, session)
}

// CallerSession returns the session WithCallerSession put in ctx, nil without one.
func CallerSession(ctx context.Context) *SessionInfo {
	session, _ := ctx.Value(callerSessionKey{}).(*SessionInfo)
	return session
}

type accountTrustKey struct{}

// WithAccountTrust hands to the trust policy evaluations under ctx whether the policies
// of the caller allow it to assume the role. A trust policy that names an account
// leaves that to the account. The function is called only for such a trust policy.
func WithAccountTrust(ctx context.Context, allowed func() bool) context.Context {
	return context.WithValue(ctx, accountTrustKey{}, allowed)
}

// AccountTrust returns the function WithAccountTrust put in ctx, nil without one.
func AccountTrust(ctx context.Context) func() bool {
	allowed, _ := ctx.Value(accountTrustKey{}).(func() bool)
	return allowed
}
