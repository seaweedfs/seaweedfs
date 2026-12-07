package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	if code != 1 || reason != "storage_open_failed" {
		t.Fatalf("unrelated deadline misclassified: %d/%s", code, reason)
	}
}

func TestDurableStartupProbeReportsRetryReasonAndCure(t *testing.T) {
	out := durableStartupFailure(fmt.Errorf("%w: %w", chunkstore.ErrConditionalHead, context.DeadlineExceeded), "provider_open_failed")
	want := "check the filer is reachable and has free capacity (assign errors); the unit relaunches; a store full for more than about 15 minutes also stalls the filer metadata; add capacity"
	if out.code != 75 || out.reason != "startup_probe_timeout" || out.detail != want {
		t.Fatalf("classified startup outcome lost reason or cure: %+v", out)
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

// A signal received after the startup error is selected may stop cleanup;
// it cannot replace the selected retry with a successful signal exit.
func TestStartupProbeLatchSurvivesCleanupCancellation(t *testing.T) {
	for _, branch := range []string{"provider", "storage"} {
		t.Run(branch, func(t *testing.T) {
			root := t.TempDir()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f := flags{durableRoot: root, volumeID: "volume-a"}
			cleanupCalled := false
			code := superviseProcessFor(ctx, f, func(exits *processExit) int {
				err := fmt.Errorf("%w: %w", chunkstore.ErrConditionalHead, context.DeadlineExceeded)
				cleanup := func() { cleanupCalled = true; cancel(); <-ctx.Done() }
				if branch == "provider" {
					return exits.providerStartupFailure(err, cleanup)
				}
				return exits.storageStartupFailure(err, cleanup)
			})
			raw, err := os.ReadFile(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json"))
			if err != nil {
				t.Fatal(err)
			}
			var record holderExitRecord
			if err := json.Unmarshal(raw, &record); err != nil {
				t.Fatal(err)
			}
			if !cleanupCalled || code != 75 || record.Code != 75 || record.Reason != "startup_probe_timeout" {
				t.Fatalf("production cleanup cancellation replaced startup failure: cleanup=%v exit=%d record=%s", cleanupCalled, code, raw)
			}
		})
	}
}
