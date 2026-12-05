package chunkstore

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// Each verification lookup/adoption gets its own call deadline. The check
// remains outside the bounded HEAD update, with no total bound around its
// object count. Conditional adoption and all identity checks are unchanged.
type cutVerificationObjects struct{ layout.ObjectStore }

// The layout verifier calls this only after ownership/adoption is proved.
// Its plan contains each object once; retries of Stat/Reuse do not report.
func (s cutVerificationObjects) CommitObjectVerified(ctx context.Context, _ string) {
	storage.ReportCutObjectVerified(ctx)
}

func (s cutVerificationObjects) Stat(ctx context.Context, rel string) (meta layout.ObjectMeta, found bool, err error) {
	err = storage.RunCutRequest(ctx, func(step context.Context) error {
		var callErr error
		meta, found, callErr = s.ObjectStore.Stat(step, rel)
		return cutVerificationError(step, callErr)
	})
	return
}
func (s cutVerificationObjects) Reuse(ctx context.Context, rel string, expect layout.ObjectMeta, session string) error {
	return storage.RunCutRequest(ctx, func(step context.Context) error {
		return cutVerificationError(step, s.ObjectStore.Reuse(step, rel, expect, session))
	})
}

// gRPC deadlines carry a transport status rather than the context sentinel.
// Normalize only the adapter's own expired call; ordinary failures stay final.
func cutVerificationError(ctx context.Context, err error) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) && status.Code(err) == codes.DeadlineExceeded {
		return errors.Join(err, context.DeadlineExceeded)
	}
	return err
}
