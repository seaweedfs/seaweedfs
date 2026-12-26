package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
)

// sendFailRemote lets the first object PUT through and refuses every later
// one; lost: the second PUT is applied and only its reply is lost (the
// store refuses everything after it, the retries included).
type sendFailRemote struct {
	*fakeChunkRemote
	mu    sync.Mutex
	calls int
	lost  bool
}

func (r *sendFailRemote) Put(ctx context.Context, key string, data []byte) error {
	r.mu.Lock()
	r.calls++
	n := r.calls
	r.mu.Unlock()
	if n == 1 {
		return r.fakeChunkRemote.Put(ctx, key, data)
	}
	if r.lost && n == 2 {
		_ = r.fakeChunkRemote.Put(ctx, key, data) // applied
		return errors.New("connection reset by peer")
	}
	return errors.New("store full")
}

// SEND EVIDENCE: an attempt with two dirty chunks below the staging
// threshold uploads them under its barrier (no staging round): the first
// PUT succeeds, the second is refused; or (three chunks) the second is
// applied with its reply lost and the third refused. StagedChunks stays flat, yet objects were sent; the attempt's
// growth of PutsIssued shows every PUT it issued, the lost reply
// included. This is what the scheduler's retry rule keys on.
func TestCutSendEvidence_APartialUploadWithNoStagingCountsAsSent(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(map[bool]string{false: "second refused", true: "second applied, reply lost"}[lost], func(t *testing.T) {
			s, _ := newChunkTestStore(t)
			r := &sendFailRemote{fakeChunkRemote: newFakeChunkRemote()}
			cfg := ctConfig(1)
			cfg.FreshFromHead = true
			l := mustAttach(t, s, r, cfg).(*chunkLayerImpl)
			defer l.Close()
			if _, err := l.Cut(ctTimeout(t)); err != nil { // the zero baseline: no PUT
				t.Fatal(err)
			}
			w := newWriteLog()
			w.write(t, s, 1, 0x61)                       // chunk 0
			w.write(t, s, uint32(ctChunkBlocks)+1, 0x62) // chunk 1
			if lost {                                    // chunk 2: the lost reply's object is proven by read-back; this one is refused
				w.write(t, s, 2*uint32(ctChunkBlocks)+1, 0x63)
			}
			r.mu.Lock()
			r.calls, r.lost = 0, lost
			r.mu.Unlock()
			before := l.Stats()
			if _, err := l.Cut(failingCtx(t)); err == nil {
				t.Fatal("the attempt committed; want its second PUT to fail")
			}
			after := l.Stats()
			r.mu.Lock()
			issued := r.calls
			r.mu.Unlock()
			if issued < 2 {
				t.Fatalf("fixture: the attempt issued %d PUTs; want the first to land and a second to fail", issued)
			}
			if after.StagedChunks != before.StagedChunks {
				t.Fatalf("fixture: StagedChunks moved %d -> %d; want the case where it stays flat", before.StagedChunks, after.StagedChunks)
			}
			if got := after.PutsIssued - before.PutsIssued; got < uint64(issued) {
				t.Fatalf("the attempt issued %d object PUTs (one landed) but PutsIssued grew by %d; want every issued PUT counted, a lost reply included", issued, got)
			}
		})
	}
}

// STAGING EQUAL BYTES IS NOT A SEND: chunks written again with the bytes
// the record already holds are staged by the pre-barrier rounds (their
// count grows) but no object is PUT; PutsIssued does not move, so a
// failure of such an attempt keeps the short back-off.
func TestCutSendEvidence_StagingEqualBytesIsNotASend(t *testing.T) {
	s, f, l, w := precopyLayer(t, 2, 3)            // 3 candidates, staged before the barrier
	if _, err := l.Cut(ctTimeout(t)); err != nil { // their bytes committed
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ { // the same bytes again (precopyLayer wrote 0x10+i)
		w.write(t, s, uint32(i)*uint32(ctChunkBlocks)+1, byte(0x10+i))
	}
	before, puts := l.Stats(), putCount(f)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	after := l.Stats()
	if after.StagedChunks == before.StagedChunks {
		t.Fatalf("fixture: nothing staged (StagedChunks %d); want the equal chunks staged", after.StagedChunks)
	}
	if n := putCount(f) - puts; n != 0 || after.PutsIssued != before.PutsIssued {
		t.Fatalf("staging equal bytes issued %d PUTs (PutsIssued %d -> %d); want none: nothing was sent", n, before.PutsIssued, after.PutsIssued)
	}
}
