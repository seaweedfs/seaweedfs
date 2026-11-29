package storage

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// oneTiBChunks is the chunk count of a 1 TiB volume with 4 MiB chunks.
const oneTiBChunks = 262144

// expiringRemote counts every PUT and runs out the attempt's time once a
// given number of PUTs completed: it cancels the attempt's context, as the
// control operation's limit does when it expires.
type expiringRemote struct {
	*fakeChunkRemote
	mu        sync.Mutex
	expire    context.CancelFunc // nil: never
	after     int
	completed int
	attempts  int
	dups      int
	done      map[string]bool
}

func (r *expiringRemote) Put(ctx context.Context, key string, b []byte) error {
	r.mu.Lock()
	r.attempts++
	if r.done[key] {
		r.dups++
	}
	if r.expire != nil && r.completed >= r.after {
		r.expire()
	}
	r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.fakeChunkRemote.Put(ctx, key, b); err != nil {
		return err
	}
	r.mu.Lock()
	r.done[key] = true
	r.completed++
	r.mu.Unlock()
	return nil
}

func (r *expiringRemote) counts() (attempts, completed, dups int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attempts, r.completed, r.dups
}

// A cut of a 1 TiB volume (262,144 changed chunks) whose attempt runs out
// of its time limit part way through the uploads leaves the chunks it
// uploaded: the next attempt uploads only the rest and sends no completed
// chunk again. The time limit around the operation is judged by progress:
// work that grows with the volume may take more than one attempt, and no
// attempt redoes what an earlier one finished.
func TestACutAttemptThatRunsOutOfTimeLeavesUploadsTheNextAttemptKeeps(t *testing.T) {
	if testing.Short() {
		t.Skip("writes 262,144 chunks")
	}
	path := filepath.Join(t.TempDir(), "vol.bin")
	s, err := CreateWALStoreWithOptions(path, oneTiBChunks, ctBlockSize, WALStoreOptions{ChunkBlocks: 1})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { closeBounded(t, s) })
	f := newFakeChunkRemote()
	r := &expiringRemote{fakeChunkRemote: f, done: map[string]bool{}}
	cfg := ctConfig(1)
	cfg.ChunkBlocks = 1
	cfg.FreshFromHead = true
	l := mustAttach(t, s, r, cfg).(*chunkLayerImpl)
	if _, err := l.Cut(ctTimeout(t)); err != nil { // the zero baseline
		t.Fatal(err)
	}
	setup := time.Now()
	for c := uint32(0); c < oneTiBChunks; c++ {
		if _, err := s.Write(c, makeBlock(ctBlockSize, byte(c%251+1))); err != nil {
			t.Fatal(err)
		}
		if c%8192 == 8191 {
			mustSyncFlush(t, s)
		}
	}
	mustSyncFlush(t, s)
	t.Logf("wrote %d chunks in %v", oneTiBChunks, time.Since(setup).Round(time.Millisecond))
	base := f.stats().head.Gen

	const ranOut = oneTiBChunks / 3
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.mu.Lock()
	r.expire, r.after = cancel, ranOut
	r.mu.Unlock()
	start := time.Now()
	if _, err := l.Cut(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("the attempt that ran out of time: %v; want its context's end", err)
	}
	if f.stats().head.Gen != base {
		t.Fatal("the attempt that ran out of time moved HEAD")
	}
	_, kept, _ := r.counts()
	t.Logf("first attempt: %d chunks uploaded before its time ran out (%v)", kept, time.Since(start).Round(time.Millisecond))
	if kept < ranOut {
		t.Fatalf("setup: %d uploads completed before the time ran out, want at least %d", kept, ranOut)
	}

	r.mu.Lock()
	r.expire, r.attempts, r.completed, r.dups = nil, 0, 0, 0
	r.mu.Unlock()
	start = time.Now()
	res, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatalf("the next attempt: %v", err)
	}
	attempts, completed, dups := r.counts()
	t.Logf("next attempt: %d uploads (%d sent again) in %v", completed, dups, time.Since(start).Round(time.Millisecond))
	if res.Head.Gen != base+1 {
		t.Fatalf("the next attempt published generation %d, want %d", res.Head.Gen, base+1)
	}
	if dups != 0 { // a resend under the same key; a resend under a new key is caught by the count below
		t.Fatalf("the next attempt sent %d chunks the attempt that ran out of time had uploaded", dups)
	}
	if want := oneTiBChunks - kept; completed != want || attempts != want {
		t.Fatalf("the next attempt uploaded %d chunks (%d attempts); want only the %d not yet uploaded", completed, attempts, want)
	}
	assertNoSessionOpen(t, f)
}
