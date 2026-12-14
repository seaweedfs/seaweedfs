package layout

import (
	"context"
	"time"
)

type cleanerBatchKey struct{}
type cleanerBatchEndKey struct{}
type cleanerBatch struct {
	held    bool
	base    Head
	execute func(context.Context, Head, func(context.Context) error) error
}

// WithCleanerBatch prepares outside the exclusive activity. The executor must
// begin at the prepared HEAD generation, or refuse without running effects.
func WithCleanerBatch(ctx context.Context, base Head, execute func(context.Context, Head, func(context.Context) error) error) context.Context {
	return context.WithValue(ctx, cleanerBatchKey{}, cleanerBatch{base: base, execute: execute})
}

// WithCleanBatchEnd is a control timer for the session, never a pass deadline.
// It is inspected between completed candidate decisions, not used to cancel I/O.
func WithCleanBatchEnd(ctx context.Context, end time.Time) context.Context {
	return context.WithValue(ctx, cleanerBatchEndKey{}, end)
}

func hasCleanerBatch(ctx context.Context) bool {
	_, ok := ctx.Value(cleanerBatchKey{}).(cleanerBatch)
	return ok
}

func runCleanerBatch(ctx context.Context, base Head, run func(context.Context) error) error {
	if batch, ok := ctx.Value(cleanerBatchKey{}).(cleanerBatch); ok {
		return batch.execute(ctx, base, run)
	}
	return run(ctx)
}

func cleanBatchEnded(ctx context.Context) bool {
	end, ok := ctx.Value(cleanerBatchEndKey{}).(time.Time)
	return ok && !time.Now().Before(end)
}

// WithHeldCleanerBatch prepares only after this pass has begun its activity.
// Read-only preparation may have a deadline; the executor supplies the original
// caller context to effects so the session timer never cancels a mutation.
func WithHeldCleanerBatch(ctx context.Context, base Head, execute func(context.Context, Head, func(context.Context) error) error) context.Context {
	return context.WithValue(ctx, cleanerBatchKey{}, cleanerBatch{base: base, execute: execute, held: true})
}
