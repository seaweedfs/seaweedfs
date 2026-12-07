package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDurableStartupProbeTimeoutHasTypedExit(t *testing.T) {
	for _, cause := range []error{context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "probe waited behind assign retries")} {
		err := fmt.Errorf("%w: create disposable HEAD: %w", chunkstore.ErrConditionalHead, cause)
		code, reason := durableOpenFatalExit(err)
		if code != exitWorkspaceRetry || reason != "startup_probe_timeout" {
			t.Errorf("probe timeout exit=%d reason=%q; want 75/startup_probe_timeout", code, reason)
		}
	}
}

func TestDurableStartupProbeDoesNotInventCapacity(t *testing.T) {
	for _, cause := range []error{context.DeadlineExceeded, context.Canceled, status.Error(codes.Unavailable, "filer unreachable"), errors.New("wrong generation was accepted")} {
		err := fmt.Errorf("%w: %w", chunkstore.ErrConditionalHead, cause)
		_, reason := durableOpenFatalExit(err)
		if reason == "remote_full" {
			t.Fatalf("non-capacity answer misclassified: %v", err)
		}
		if !errors.Is(cause, context.DeadlineExceeded) && reason == "startup_probe_timeout" {
			t.Fatalf("non-timeout misclassified: %v", err)
		}
	}
	code, reason := durableOpenFatalExit(context.DeadlineExceeded)
	if code != 1 || reason != "" {
		t.Fatalf("unrelated deadline misclassified: %d/%s", code, reason)
	}
}
