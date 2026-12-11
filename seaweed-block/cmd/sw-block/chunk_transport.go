package main

import (
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// chunkTransportFailure classifies transport provenance, never diagnostic text.
// Cancellation and wrapped caller deadlines are not remote failures. A gRPC
// DeadlineExceeded status alone can be a remote request timeout; callers with
// their own context must retain its cause separately.
// Known catalog/kernel outcomes keep priority in chunkResult.
func chunkTransportFailure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var catalog *chunkstore.CatalogError
	if errors.As(err, &catalog) {
		return catalog.Code == chunkstore.CodeRemoteUnavailable
	}
	// ErrHolderActive also wraps an unanswered NoLiveLease check. That
	// wrapper is a refusal to proceed, not proof that a live holder exists.
	if layoutCode(err) != "" && !errors.Is(err, layout.ErrHolderActive) {
		return false
	}
	kind, listed := answer.ErrorKind(err)
	return listed && (kind == answer.Connection || kind == answer.PlaintextConnection || kind == answer.DNS || kind == answer.Timeout)

}

// gRPC cancellation does not wrap context.Canceled. Keep it distinct from an
// unavailable remote, including when a boundary has wrapped the status.
func chunkCanceled(err error) bool {
	var catalog *chunkstore.CatalogError
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errVerifyStalled) {
		return false
	}
	if errors.As(err, &catalog) || (layoutCode(err) != "" && !errors.Is(err, layout.ErrHolderActive)) {
		return false
	}
	return errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled
}

// Routing only: known error facts go to the shared policy; unknown local
// argument errors remain with the command's validation path.
func knownChunkFailure(err error) bool {
	_, listed := answer.ErrorKind(err)
	return listed
}
