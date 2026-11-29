package storage

import (
	"context"
	"time"
)

// AttachFetch is carried by the context of an attach's whole-manifest read
// (GetHead): the read is not one remote call but a root fetch and one fetch
// per segment, whose number grows with the volume. Bound limits each fetch
// on its own (never the read as a whole); Done receives the entries of each
// segment as it completes, as the attach's RecoveryAttach progress.
type AttachFetch struct {
	Bound time.Duration
	Done  func(n uint64)
}

type attachFetchKey struct{}

// WithAttachFetch marks ctx as an attach's manifest read.
func WithAttachFetch(ctx context.Context, f AttachFetch) context.Context {
	return context.WithValue(ctx, attachFetchKey{}, f)
}

// AttachFetchFrom returns the attach fetch rule ctx carries, if any.
func AttachFetchFrom(ctx context.Context) (AttachFetch, bool) {
	f, ok := ctx.Value(attachFetchKey{}).(AttachFetch)
	return f, ok
}
