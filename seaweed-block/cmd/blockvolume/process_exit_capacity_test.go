package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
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

func TestDurableStartupProbeReportsRetryReasonAndCure(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "startup-stderr")
	if err != nil {
		t.Fatal(err)
	}
	original := os.Stderr
	os.Stderr = f
	t.Cleanup(func() { os.Stderr = original; _ = f.Close() })
	code := reportDurableStartupFailure(fmt.Errorf("%w: %w", chunkstore.ErrConditionalHead, context.DeadlineExceeded))
	os.Stderr = original
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	want := `blockvolume: exiting status=75 reason=startup_probe_timeout cure="check the filer is reachable and has free capacity (assign errors); the unit relaunches; a store full for more than about 15 minutes also stalls the filer metadata; add capacity"`
	if code != 75 || strings.TrimSpace(string(raw)) != want {
		t.Fatalf("exit=%d diagnostic=%q", code, raw)
	}
}

// An unreachable filer can fail before the HEAD probe, during its census,
// or at the probe RPC. Neither phase supplies a capacity answer.
func TestDurableStartupUnreachableFilerKeepsReason(t *testing.T) {
	for _, phase := range []error{chunkstore.ErrNotSingleFiler, chunkstore.ErrConditionalHead} {
		err := fmt.Errorf("%w: %w", phase, status.Error(codes.Unavailable, "connection refused"))
		code, reason := durableOpenFatalExit(err)
		if code != exitWorkspaceRetry || reason != "remote_unavailable" {
			t.Errorf("unreachable filer exit=%d reason=%q; want 75/remote_unavailable", code, reason)
		}
	}
}
