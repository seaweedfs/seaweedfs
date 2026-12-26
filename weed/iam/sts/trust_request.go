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

// withRequestedSession adds the name and the duration of the session that is
// asked for to the keys WithTrustRequest put in ctx.
func withRequestedSession(ctx context.Context, name string, durationSeconds *int64) context.Context {
	conditions := TrustRequest(ctx)
	conditions["sts:RoleSessionName"] = name
	if durationSeconds != nil {
		conditions["sts:DurationSeconds"] = *durationSeconds
	}
	return WithTrustRequest(ctx, conditions)
}
