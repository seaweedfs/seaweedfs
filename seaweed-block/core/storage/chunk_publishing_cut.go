package storage

import "context"

type publishingCutKey struct{}

// WithPublishingCut marks a cut that a publication rides on: the caller
// writes HEAD right after it (a snapshot of the image the cut leaves, which
// with nothing to commit is a snapshot of an unchanged image). Such a cut is
// a transition even when it commits nothing, so its "cut phases" record
// stays at INFO; an idle cut (no HEAD write, nothing riding on it) logs it at
// DEBUG.
func WithPublishingCut(ctx context.Context) context.Context {
	return context.WithValue(ctx, publishingCutKey{}, true)
}

func publishingCut(ctx context.Context) bool {
	on, _ := ctx.Value(publishingCutKey{}).(bool)
	return on
}
