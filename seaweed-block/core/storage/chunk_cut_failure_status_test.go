package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"
	"time"
)

// lockedBuf is a log sink safe for the layer's background goroutines.
type lockedBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuf) count(sub string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Count(b.buf.String(), sub)
}

// A requested cut that fails on a full chunk store shows the failure's code
// and cause in the layer's status, and the log carries one WARN per change of
// code, not one per retry. A success clears the failure.
func TestChunkCutFailureStatusNamesAFullStore(t *testing.T) {
	var logs lockedBuf
	old := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(old) })
	const warn = "level=WARN storage: cuts failing:"

	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	layer := mustAttach(t, s, f, ctConfig(1))
	w := newWriteLog()
	w.write(t, s, 5, 0x51)
	mustSyncFlush(t, s)

	setPut := func(err error) {
		f.mu.Lock()
		f.failPut = err
		f.mu.Unlock()
	}
	capture := func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		_, err := layer.Capture(ctx)
		return err
	}
	// A failing upload is retried until the cut's context ends: end it once the
	// store was asked, however long the local work before the upload took.
	failingCapture := func() error {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		entered := make(chan string, 1)
		f.mu.Lock()
		f.putEntered = entered
		f.mu.Unlock()
		go func() {
			select {
			case <-entered:
				cancel()
			case <-ctx.Done():
			}
		}()
		return capture(ctx)
	}

	// The fake remote answers as the chunkstore client does on a full store.
	setPut(fmt.Errorf("%w: chunkstore: assign: No writable volumes and no free volumes left", ErrChunkRemoteFull))
	for i := 0; i < 3; i++ {
		if err := failingCapture(); err == nil {
			t.Fatal("a cut on a full store succeeded")
		}
	}
	st := layer.Stats()
	if st.LastCutFailure == nil {
		t.Fatal("status has no cut failure after three failed cuts")
	}
	if got := st.LastCutFailure.Code; got != "remote_full" {
		t.Fatalf("cut failure code %q, want remote_full (cause %q)", got, st.LastCutFailure.Cause)
	}
	if !strings.Contains(st.LastCutFailure.Cause, "no free volumes left") || st.LastCutFailure.Repeats != 3 || st.LastCutFailure.Ns == 0 {
		t.Fatalf("cut failure %+v: want the store's cause, 3 repeats and a time", *st.LastCutFailure)
	}
	if n := logs.count(warn); n != 1 {
		t.Fatalf("%d WARN lines for three failures with one code, want 1", n)
	}

	// The cause changes: one more WARN, and the status follows.
	setPut(errFakeRemoteDown)
	if err := failingCapture(); err == nil {
		t.Fatal("a cut on an unreachable store succeeded")
	}
	if st := layer.Stats(); st.LastCutFailure == nil || st.LastCutFailure.Code != "remote_unavailable" || st.LastCutFailure.Repeats != 1 {
		t.Fatalf("cut failure after the cause changed: %+v, want remote_unavailable once", st.LastCutFailure)
	}
	if n := logs.count(warn); n != 2 {
		t.Fatalf("%d WARN lines after one change of code, want 2", n)
	}

	// Capacity is back: the next cut succeeds and the failure is cleared.
	setPut(nil)
	if err := capture(context.Background()); err != nil {
		t.Fatalf("cut after the store recovered: %v", err)
	}
	if st := layer.Stats(); st.LastCutFailure != nil {
		t.Fatalf("a successful cut left the failure %+v in status", *st.LastCutFailure)
	}
}

// SeaweedFS names a full store only to the assign that tries to grow a
// volume; a retry or a concurrent upload gets a plainer answer. The full
// answer is kept through later attempts of one object and decides a
// batch's answer whatever failed first.
func TestChunkUploadKeepsTheFullStoreAnswer(t *testing.T) {
	s, _ := newChunkTestStore(t)
	cfg := ctConfig(1)
	cfg.UploadConcurrency = 2 // the batch case needs both uploads in flight
	layer := mustAttach(t, s, newFakeChunkRemote(), cfg).(*chunkLayerImpl)
	full := fmt.Errorf("%w: chunkstore: assign: No writable volumes and no free volumes left", ErrChunkRemoteFull)
	plain := errors.New("chunkstore: assign: No writable volumes")

	// One object: full on the first attempt, plain on every retry.
	calls := 0
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	err := layer.putCapturedWith(ctx, "k1", []byte("x"), func(context.Context) error {
		calls++
		if calls == 1 {
			return full
		}
		return plain
	})
	if calls < 2 {
		t.Fatalf("%d attempts, want a retry after the first", calls)
	}
	if !errors.Is(err, ErrChunkRemoteFull) {
		t.Fatalf("an object whose first attempt found the store full answered %v", err)
	}

	// A final answer after a full one: the full answer is kept.
	calls = 0
	err = layer.putCapturedWith(context.Background(), "k2", []byte("x"), func(context.Context) error {
		calls++
		if calls == 1 {
			return full
		}
		return fmt.Errorf("%w: refused", ErrChunkPutFinal)
	})
	if !errors.Is(err, ErrChunkRemoteFull) || !errors.Is(err, ErrChunkPutFinal) {
		t.Fatalf("a final answer after a full store answered %v, want both", err)
	}

	// A batch: one upload fails plainly first, another finds the store full.
	// Both are in flight before either answers.
	started, plainDone := make(chan struct{}), make(chan struct{})
	err = layer.uploadBatch(context.Background(), 2, func(ctx context.Context, i int) error {
		if i == 0 {
			<-started
			defer close(plainDone)
			return plain
		}
		close(started)
		<-plainDone
		return full
	})
	if !errors.Is(err, ErrChunkRemoteFull) {
		t.Fatalf("a batch with a full-store failure answered %v", err)
	}
}

// The expired progress window adds an observation, not a replacement cause.
func TestCutFailureCodeFullStoreOutranksWindowExpiry(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"full-then-stall", errors.Join(ErrChunkRemoteFull, ErrCutStalled), "remote_full"},
		{"stall-then-full", errors.Join(ErrCutStalled, ErrChunkRemoteFull), "remote_full"},
		{"wrapped", fmt.Errorf("cut failed: %w", errors.Join(ErrCutStalled, ErrChunkRemoteFull)), "remote_full"},
		{"full-only", ErrChunkRemoteFull, "remote_full"},
		{"stall-only", ErrCutStalled, "cut_stalled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := cutFailureCode(tc.err, "upload"); got != tc.want {
				t.Fatalf("code=%s want=%s error=%v", got, tc.want, tc.err)
			}
		})
	}
}

// Expire only after the store has actually answered full. This avoids making
// capture preparation or scheduler latency part of the joined-cause witness.
type fullThenExpiredRemote struct {
	*fakeChunkRemote
	once sync.Once
}

func (r *fullThenExpiredRemote) Put(ctx context.Context, key string, data []byte) error {
	err := r.fakeChunkRemote.Put(ctx, key, data)
	if errors.Is(err, ErrChunkRemoteFull) {
		r.once.Do(func() {
			w := ctx.Value(cutWindowKey{}).(*cutProgressWindow)
			w.mu.Lock()
			w.timer.Stop()
			w.last = time.Now().Add(-w.window)
			w.mu.Unlock()
			w.expire()
		})
	}
	return err
}

func TestChunkCutFailureStatusKeepsFullStoreAfterProgressWindow(t *testing.T) {
	s, _ := newChunkTestStore(t)
	remote := &fullThenExpiredRemote{fakeChunkRemote: newFakeChunkRemote()}
	layer := mustAttach(t, s, remote, ctConfig(1))
	newWriteLog().write(t, s, 5, 0x62)
	mustSyncFlush(t, s)
	remote.mu.Lock()
	remote.failPut = fmt.Errorf("%w: no free volumes left", ErrChunkRemoteFull)
	remote.mu.Unlock()
	parent, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx, stop := WithCutProgressWindow(parent, time.Hour)
	defer stop()
	_, err := layer.Capture(ctx)
	if !errors.Is(err, ErrChunkRemoteFull) || !errors.Is(err, ErrCutStalled) {
		t.Fatalf("cut did not exercise joined full/window outcome: %v", err)
	}
	failure := layer.Stats().LastCutFailure
	if failure == nil || failure.Code != "remote_full" || !strings.Contains(failure.Cause, "no free volumes left") {
		t.Fatalf("full cut status=%+v", failure)
	}
	remote.mu.Lock()
	remote.failPut = nil
	remote.mu.Unlock()
	retry, release := context.WithTimeout(context.Background(), 20*time.Second)
	defer release()
	if _, err := layer.Capture(retry); err != nil {
		t.Fatalf("capacity restored: %v", err)
	}
	if failure := layer.Stats().LastCutFailure; failure != nil {
		t.Fatalf("successful retry retained failure: %+v", failure)
	}
}
