package storage

import (
	"bytes"
	"context"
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
	// A failing upload is retried until the cut's deadline: a short one keeps
	// each failed cut brief.
	capture := func(d time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), d)
		defer cancel()
		_, err := layer.Capture(ctx)
		return err
	}
	const failing = 300 * time.Millisecond

	// The fake remote answers as the chunkstore client does on a full store.
	setPut(fmt.Errorf("%w: chunkstore: assign: No writable volumes and no free volumes left", ErrChunkRemoteFull))
	for i := 0; i < 3; i++ {
		if err := capture(failing); err == nil {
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
	if err := capture(failing); err == nil {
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
	if err := capture(20 * time.Second); err != nil {
		t.Fatalf("cut after the store recovered: %v", err)
	}
	if st := layer.Stats(); st.LastCutFailure != nil {
		t.Fatalf("a successful cut left the failure %+v in status", *st.LastCutFailure)
	}
}
