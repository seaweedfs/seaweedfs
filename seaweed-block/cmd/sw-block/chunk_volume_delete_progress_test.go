package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type transientDeleteFiler struct {
	*memChunkStore
	seen   map[string]bool
	stuck  bool
	calls  int
	code   codes.Code
	absent bool
	lost   bool
}

func (f *transientDeleteFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	f.calls++
	key := dir + "/" + name
	if f.absent {
		if err := f.memChunkStore.DeleteEntry(ctx, dir, name, expected); err != nil {
			return err
		}
		return chunkstore.ErrNotFound
	}
	if f.stuck || !f.seen[key] {
		f.seen[key] = true
		if f.lost {
			if err := f.memChunkStore.DeleteEntry(ctx, dir, name, expected); err != nil {
				return err
			}
		}
		return status.Error(f.code, "object deadline")
	}
	return f.memChunkStore.DeleteEntry(ctx, dir, name, expected)
}

func TestVolumeDeleteContinuesAcrossTransientObjectFailures(t *testing.T) {
	for _, tc := range []struct {
		name                string
		code                codes.Code
		stuck, absent, lost bool
	}{
		{"deadline-progress", codes.DeadlineExceeded, false, false, false},
		{"unavailable-progress", codes.Unavailable, false, false, false},
		{"deadline-stuck", codes.DeadlineExceeded, true, false, false},
		{"unavailable-stuck", codes.Unavailable, true, false, false},
		{"already-absent", codes.OK, false, true, false},
		{"lost-delete-answer", codes.DeadlineExceeded, false, false, true},
	} {
		name, stuck := tc.name, tc.stuck
		t.Run(name, func(t *testing.T) {
			store := newMemChunkStore()
			useMemChunkStore(t, store)
			v := cliVolume(t, store, name, "daily")
			f := &transientDeleteFiler{memChunkStore: store, seen: map[string]bool{}, stuck: stuck, code: tc.code, absent: tc.absent, lost: tc.lost}
			dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) { return f, func() error { return nil }, nil }
			addr := startFakeLifecycle(t, &fakeLifecycle{})
			started := time.Now()
			code, out, logs := runChunk(cliArgs("volume-delete", volArgs("volume", v), []string{"--master", addr, "--request-id", "delete-progress", "--timeout", "150ms"})...)
			if stuck {
				e := chunkErrorOut(t, out)
				if code != 1 || e.Code != "unavailable" || !e.Retryable || !strings.Contains(e.Message, "deleted 0 of") || !strings.Contains(e.Message, "/") || !strings.Contains(e.Message, "object deadline") {
					t.Fatalf("stalled delete: code=%d out=%s logs=%s", code, out, logs)
				}
				if time.Since(started) > 3*time.Second {
					t.Fatal("no-progress window was not bounded")
				}
				f.stuck = false
				code, out, logs = runChunk(cliArgs("volume-delete", volArgs("volume", v), []string{"--master", addr, "--request-id", "delete-progress", "--timeout", "150ms"})...)
				if code != 0 || !strings.Contains(out, `"state":"deleted"`) {
					t.Fatalf("resume same delete: %d %s %s", code, out, logs)
				}
			} else if code != 0 || !strings.Contains(out, `"state":"deleted"`) || !strings.Contains(logs, "deleted 2 of 2") || (!tc.absent && !tc.lost && f.calls < 4) {
				t.Fatalf("progressing delete: code=%d calls=%d out=%s logs=%s", code, f.calls, out, logs)
			}
		})
	}
}
