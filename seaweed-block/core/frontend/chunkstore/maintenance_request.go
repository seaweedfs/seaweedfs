package chunkstore

import (
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"time"
)

// maintenanceRequestTimeout bounds a single metadata or blob operation,
// independent of the pass's completed-object inactivity window.
const maintenanceRequestTimeout = 30 * time.Second

// maintenanceCall retries only read-only requests; mutations must preserve an
// unanswered request as unknown for their existing caller settlement.
func maintenanceCall[T any](ctx context.Context, call func(context.Context) (T, error)) (T, error) {
	if !layout.HasMaintenanceProgress(ctx) {
		return call(ctx)
	}
	for {
		request, cancel := context.WithTimeout(ctx, maintenanceRequestTimeout)
		value, err := call(request)
		cancel()
		if err == nil || ctx.Err() != nil || !(errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded) {
			return value, err
		}
		// A failed read is not progress. Repeat the same read-only position;
		// only its caller can report a completed finite-work step.
		select {
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
func maintenanceError(ctx context.Context, call func(context.Context) error) error {
	_, err := maintenanceMutation(ctx, func(ctx context.Context) (struct{}, error) { return struct{}{}, call(ctx) })
	return err
}

// maintenanceMutation bounds one invocation but never retries it. A timeout
// may mean applied-without-reply; retrying here could turn it into EXISTS or a
// failed precondition and defeat the caller's unknown-outcome settlement.
func maintenanceMutation[T any](ctx context.Context, call func(context.Context) (T, error)) (T, error) {
	if !layout.HasMaintenanceProgress(ctx) {
		return call(ctx)
	}
	request, cancel := context.WithTimeout(ctx, maintenanceRequestTimeout)
	defer cancel()
	return call(request)
}
