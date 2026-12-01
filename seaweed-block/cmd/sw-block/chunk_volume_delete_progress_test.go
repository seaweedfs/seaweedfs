package main

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"sync/atomic"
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

// A real expired child context must not expire the next sweep. Unlike the
// immediate error controls, this filer blocks an exchange until its deadline.
type waitingDeleteFiler struct {
	*memChunkStore
	bound     time.Duration
	calls     int
	waited    bool
	stall     bool
	removedAt time.Time
}

func (f *waitingDeleteFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	f.calls++
	if f.calls == 1 {
		timer := time.NewTimer(f.bound / 2)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
		err := f.memChunkStore.DeleteEntry(ctx, dir, name, expected)
		if err == nil {
			f.removedAt = time.Now()
		}
		return err
	}
	if f.stall {
		return status.Error(codes.Unavailable, "stalled after first removal")
	}
	if !f.waited {
		f.waited = true
		<-ctx.Done()
		return ctx.Err()
	}
	return f.memChunkStore.DeleteEntry(ctx, dir, name, expected)
}

func TestVolumeDeleteRefreshesAnExpiredSweepAndWaitsFromLastRemoval(t *testing.T) {
	for _, stall := range []bool{false, true} {
		name := "expired-sweep"
		if stall {
			name = "progress-then-stall"
		}
		t.Run(name, func(t *testing.T) {
			store := newMemChunkStore()
			useMemChunkStore(t, store)
			v := cliVolume(t, store, name, "daily")
			bound := 600 * time.Millisecond
			f := &waitingDeleteFiler{memChunkStore: store, bound: bound, stall: stall}
			dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) { return f, func() error { return nil }, nil }
			addr := startFakeLifecycle(t, &fakeLifecycle{})
			code, out, logs := runChunk(cliArgs("volume-delete", volArgs("volume", v), []string{"--master", addr, "--request-id", "timed-delete", "--timeout", bound.String()})...)
			if f.removedAt.IsZero() {
				t.Fatalf("fixture made no progress: %d %s", code, out)
			}
			if !stall {
				if code != 0 || !f.waited || !strings.Contains(logs, "deleted 2 of 2") {
					t.Fatalf("fresh sweep: %d %s %s", code, out, logs)
				}
				return
			}
			e := chunkErrorOut(t, out)
			if code != 1 || e.Code != "unavailable" || !e.Retryable || !strings.Contains(e.Message, "deleted 1 of 2") || !strings.Contains(e.Message, "stalled after first removal") {
				t.Fatalf("stall after progress: %d %s", code, out)
			}
			if elapsed := time.Since(f.removedAt); elapsed < bound || elapsed > bound+2*time.Second {
				t.Fatalf("no-progress window from last removal = %s, want [%s,%s]", elapsed, bound, bound+2*time.Second)
			}
		})
	}
}

// blockedDeleteFiler holds every object delete until the call's deadline: a
// store that accepts the call and never answers (its only volume server gone).
type blockedDeleteFiler struct {
	*memChunkStore
	mu   sync.Mutex
	last time.Time // when the last delete call began
}

func (f *blockedDeleteFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	f.mu.Lock()
	f.last = time.Now()
	f.mu.Unlock()
	<-ctx.Done()
	return ctx.Err()
}

func (f *blockedDeleteFiler) lastCall() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.last
}

// A sweep stuck inside the store says so on stderr while it waits, naming
// the object and how long nothing has moved, so a stalled store is told apart
// from a slow delete before the no-progress bound ends the command.
func TestVolumeDeleteReportsAStalledStoreWhileItWaits(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliVolume(t, store, "stalled-store", "daily")
	dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) {
		return &blockedDeleteFiler{memChunkStore: store}, func() error { return nil }, nil
	}
	addr := startFakeLifecycle(t, &fakeLifecycle{})
	code, out, logs := runChunk(cliArgs("volume-delete", volArgs("volume", v), []string{"--master", addr, "--request-id", "stalled", "--timeout", "800ms"})...)
	if e := chunkErrorOut(t, out); code != 1 || e.Code != "unavailable" {
		t.Fatalf("stalled store: code=%d out=%s logs=%s; want the bounded unavailable answer", code, out, logs)
	}
	var stall string
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, "no progress for") {
			stall = l
			break
		}
	}
	if stall == "" || !strings.Contains(stall, "waiting on") || !strings.Contains(stall, "deleted 0 of") {
		t.Fatalf("no stall report while the sweep waited: %q (logs %s)", stall, logs)
	}
}

// overlapStderr is a stderr that is NOT safe for concurrent use, as a writer
// handed to a command need not be: it flags any two overlapping Write calls.
// Each of the delete's own progress lines ("volume-delete: ...") takes delay.
type overlapStderr struct {
	inFlight   atomic.Int32
	overlapped atomic.Bool
	b          bytes.Buffer
	delay      time.Duration
}

func (w *overlapStderr) Write(p []byte) (int, error) {
	if w.inFlight.Add(1) > 1 {
		w.overlapped.Store(true)
	}
	defer w.inFlight.Add(-1)
	if bytes.HasPrefix(p, []byte("volume-delete:")) {
		time.Sleep(w.delay)
	}
	return w.b.Write(p)
}

// Diagnostics never gate the delete and the command owns its writer: with a
// stderr that takes far longer than the bound for each progress line, the
// delete decides at the same time (its last store call within the bound), the
// answer and exit status are a fast stderr's, and no two writes overlap (the
// caller's final line comes after the last progress line, not beside it).
func TestVolumeDeleteAnswerDoesNotWaitOnASlowStderr(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliVolume(t, store, "slow-stderr", "daily")
	var f *blockedDeleteFiler
	dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) {
		f = &blockedDeleteFiler{memChunkStore: store}
		return f, func() error { return nil }, nil
	}
	addr := startFakeLifecycle(t, &fakeLifecycle{})
	bound := 400 * time.Millisecond
	args := append([]string{"ops", "chunk"}, cliArgs("volume-delete", volArgs("volume", v), []string{"--master", addr, "--request-id", "slow", "--timeout", bound.String()})...)
	var fastOut, fastErr bytes.Buffer
	fastCode := run(args, &fastOut, &fastErr)
	var slowOut bytes.Buffer
	slow := &overlapStderr{delay: time.Second}
	started := time.Now()
	slowCode := run(args, &slowOut, slow)
	fast, got := chunkErrorOut(t, fastOut.String()), chunkErrorOut(t, slowOut.String())
	if slowCode != fastCode || got.Code != fast.Code || got.Retryable != fast.Retryable || got.Code != "unavailable" {
		t.Fatalf("slow stderr changed the answer: exit %d %+v, with a fast stderr exit %d %+v", slowCode, got, fastCode, fast)
	}
	if decided := f.lastCall().Sub(started); decided > bound+500*time.Millisecond {
		t.Fatalf("the delete's last store call came %s after its start (bound %s): stderr gated the sweeps", decided, bound)
	}
	if slow.overlapped.Load() {
		t.Fatal("two writes to stderr overlapped: the command did not own its writer to the end")
	}
}
