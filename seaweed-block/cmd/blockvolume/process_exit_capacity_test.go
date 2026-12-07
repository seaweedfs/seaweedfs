package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
	want := "check the filer is reachable and has free capacity (assign errors); the unit relaunches; a store that stays full can also stall the filer metadata - add capacity"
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

// The test owns no filesystem or mutable output buffer: I/O workers transfer
// immutable copies, and completion is observed independently of the budget.
type startupDiagnosticCapture chan string

func (capture startupDiagnosticCapture) Write(p []byte) (int, error) {
	capture <- string(p)
	return len(p), nil
}

func TestDurableStartupCauseSurvivesCureAndDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name   string
		code   codes.Code
		reason string
	}{
		{"timeout", codes.DeadlineExceeded, "startup_probe_timeout"},
		{"unavailable", codes.Unavailable, "remote_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := fmt.Errorf("%w: %w", chunkstore.ErrConditionalHead, status.Error(tc.code, "filer.example:18888 "+strings.Repeat("x", 2048)))
			out := durableStartupFailure(err, "provider_open_failed")
			want := err.Error()[:1024]
			recordWritten := make(chan string, 1)
			lineWritten := make(startupDiagnosticCapture, 1)
			done := beginExitDiagnosticsUsing(flags{}, out, lineWritten, func(_ string, raw []byte, _ time.Time) error {
				recordWritten <- string(raw)
				return nil
			})
			// done alone is insufficient: it also closes on budget expiry. Join
			// both controlled I/O completions before inspecting their copies.
			deadline := time.NewTimer(5 * time.Second)
			defer deadline.Stop()
			await := func(ch <-chan string) string {
				t.Helper()
				select {
				case value := <-ch:
					return value
				case <-deadline.C:
					t.Fatal("controlled diagnostic I/O did not complete")
					return ""
				}
			}
			raw := []byte(await(recordWritten))
			line := await(lineWritten)
			select {
			case <-done:
			case <-deadline.C:
				t.Fatal("diagnostic owner did not finish")
			}
			var record struct {
				Code   int
				Reason string
				Detail string
				Facts  struct {
					Cause string `json:"cause"`
				}
			}
			if err := json.Unmarshal(raw, &record); err != nil {
				t.Fatal(err)
			}
			if record.Code != 75 || record.Reason != tc.reason || record.Facts.Cause != want {
				t.Fatalf("lost bounded filer cause: code=%d reason=%s cause=%q", record.Code, record.Reason, record.Facts.Cause)
			}
			if record.Detail != out.detail || !strings.Contains(record.Detail, "filer") || strings.Contains(record.Detail, "filer.example") {
				t.Fatalf("detail no longer carries the cure: %q", record.Detail)
			}
			if !strings.Contains(line, fmt.Sprintf("cause=%q", want)) || strings.Contains(line, strings.Repeat("x", 1025)) {
				t.Fatalf("final line lost or exceeded cause bound: %s", line)
			}
		})
	}
}
