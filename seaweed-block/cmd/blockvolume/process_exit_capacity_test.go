package main

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// This pins only the known typed capacity refusal's exit projection. The
// full-store holder-start integration must separately prove how it arises.
func TestDurableOpenCapacityRefusalHasTypedExit(t *testing.T) {
	for _, err := range []error{storage.ErrChunkRemoteFull, fmt.Errorf("startup open: %w", storage.ErrChunkRemoteFull)} {
		code, reason := durableOpenFatalExit(err)
		if code != exitWorkspaceRetry || reason != "remote_full" {
			t.Fatalf("capacity refusal exit=%d reason=%q; want 75/remote_full (cause=%v)", code, reason, err)
		}
	}
}

func TestDurableOpenOutageDoesNotInventCapacityRefusal(t *testing.T) {
	for _, err := range []error{
		status.Error(codes.Unavailable, "filer unavailable"),
		status.Error(codes.DeadlineExceeded, "filer did not answer before deadline"),
	} {
		_, reason := durableOpenFatalExit(err)
		if reason == "remote_full" {
			t.Fatalf("outage misclassified as capacity: %v", err)
		}
	}
}
