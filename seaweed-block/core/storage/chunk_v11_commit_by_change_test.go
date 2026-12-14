package storage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

// deltaSpyRemote records every commit check and CAS a layer sends, full or
// by change; lose makes the next CAS by change answer an unknown outcome
// without applying it (a lost request).
type deltaSpyRemote struct {
	*fakeChunkRemote
	mu                  sync.Mutex
	fullChecks, fullCAS int
	checks, deltas      []map[uint64]*chunkRef
	deltaBases          []chunkHeadVersion // the expected version of each CAS by change
	lose                bool
}

func (r *deltaSpyRemote) CheckCommit(context.Context, chunkHeadVersion, chunkHead) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fullChecks++
	return nil
}

func (r *deltaSpyRemote) CheckCommitDelta(_ context.Context, _ chunkHeadVersion, _ chunkHead, changes map[uint64]*chunkRef) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks = append(r.checks, changes)
	return nil
}

func (r *deltaSpyRemote) CASHead(ctx context.Context, e chunkHeadVersion, n chunkHead) (uint64, error) {
	r.mu.Lock()
	r.fullCAS++
	r.mu.Unlock()
	return r.fakeChunkRemote.CASHead(ctx, e, n)
}

func (r *deltaSpyRemote) CASHeadDelta(ctx context.Context, e chunkHeadVersion, n chunkHead, changes map[uint64]*chunkRef) (uint64, error) {
	r.mu.Lock()
	r.deltas = append(r.deltas, changes)
	r.deltaBases = append(r.deltaBases, e)
	lose := r.lose
	r.lose = false
	r.mu.Unlock()
	if lose {
		return 0, errors.New("spy: the request was lost")
	}
	return r.fakeChunkRemote.CASHeadDelta(ctx, e, n, changes)
}

func deltaSpyLayer(t *testing.T) (*WALStore, *chunkLayerImpl, *deltaSpyRemote) {
	t.Helper()
	s, _ := v11Store(t)
	spy := &deltaSpyRemote{fakeChunkRemote: newFakeChunkRemote()}
	cfg := ctConfig(1)
	cfg.Bitmap = nil
	return s, mustAttach(t, s, spy, cfg).(*chunkLayerImpl), spy
}

func refsOf(m map[uint64]*chunkRef) map[uint64]chunkRef {
	out := map[uint64]chunkRef{}
	for k, v := range m {
		if v == nil {
			out[k] = chunkRef{Key: "<zero>"}
		} else {
			out[k] = *v
		}
	}
	return out
}

// On the v1.1 format a cut commits by change: its check and its CAS carry
// the SAME change set, exactly the chunks the cut changed with the
// references HEAD then names, and no full check or CAS is sent. On v1.0 the
// cut still commits in full.
func TestV11CutCommitsByChange(t *testing.T) {
	t.Run("v1.1", func(t *testing.T) {
		withV11Format(t)
		s, l, spy := deltaSpyLayer(t)
		if _, err := s.Write(2*ctChunkBlocks+1, makeBlock(ctBlockSize, 0xA1)); err != nil {
			t.Fatal(err)
		}
		if _, err := l.Cut(ctTimeout(t)); err != nil {
			t.Fatal(err)
		}
		if spy.fullChecks != 0 || spy.fullCAS != 0 || len(spy.checks) != 1 || len(spy.deltas) != 1 {
			t.Fatalf("full checks %d, full CAS %d, checks by change %d, CAS by change %d; want 0, 0, 1, 1",
				spy.fullChecks, spy.fullCAS, len(spy.checks), len(spy.deltas))
		}
		got := refsOf(spy.deltas[0])
		head, err := spy.GetHead(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if want := map[uint64]chunkRef{2: head.Chunks[2]}; !reflect.DeepEqual(got, want) {
			t.Fatalf("the change set %v, want only chunk 2 as HEAD names it %v", got, want)
		}
		if fmt.Sprintf("%p", spy.checks[0]) != fmt.Sprintf("%p", spy.deltas[0]) {
			t.Fatal("the check and the CAS were given different change sets")
		}
	})
	t.Run("v1.0", func(t *testing.T) {
		v10Only(t)
		s, l, spy := deltaSpyLayer(t)
		if _, err := s.Write(2*ctChunkBlocks+1, makeBlock(ctBlockSize, 0xA1)); err != nil {
			t.Fatal(err)
		}
		if _, err := l.Cut(ctTimeout(t)); err != nil {
			t.Fatal(err)
		}
		if spy.fullChecks != 1 || spy.fullCAS != 1 || len(spy.checks) != 0 || len(spy.deltas) != 0 {
			t.Fatalf("full checks %d, full CAS %d, by change %d/%d; want the full commit only",
				spy.fullChecks, spy.fullCAS, len(spy.checks), len(spy.deltas))
		}
	})
}

// A commit by change whose outcome is unknown is settled by re-proposing the
// SAME change set at the same base (never a recomputed one, which could
// differ after later writes): the next cut's settlement sends that set,
// checked first, and HEAD ends with the change; the written chunk is not
// lost.
func TestV11UnknownCommitByChangeReproposesTheSameChanges(t *testing.T) {
	withV11Format(t)
	s, l, spy := deltaSpyLayer(t)
	want := makeBlock(ctBlockSize, 0xB2)
	if _, err := s.Write(3*ctChunkBlocks, want); err != nil {
		t.Fatal(err)
	}
	spy.lose = true
	if _, err := l.Cut(ctTimeout(t)); err == nil {
		t.Fatal("a cut whose CAS was lost reported success")
	}
	if len(spy.deltas) != 1 {
		t.Fatalf("%d CAS by change; want 1", len(spy.deltas))
	}
	lost := spy.deltas[0]
	// The lost set's values and base as sent, copied now: an in-place change
	// of the map afterwards would show in both later observations of it.
	lostRefs, lostBase := refsOf(lost), spy.deltaBases[0]
	// A later write to another chunk: the settlement must not fold it in.
	if _, err := s.Write(5*ctChunkBlocks, makeBlock(ctBlockSize, 0xC3)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if len(spy.deltas) < 2 || fmt.Sprintf("%p", spy.deltas[1]) != fmt.Sprintf("%p", lost) {
		t.Fatalf("the settlement did not re-propose the lost change set (%d CAS by change)", len(spy.deltas))
	}
	if got := refsOf(spy.deltas[1]); !reflect.DeepEqual(got, lostRefs) {
		t.Fatalf("the re-proposed change set %v differs from the lost one as sent %v", got, lostRefs)
	}
	if got := refsOf(spy.checks[1]); !reflect.DeepEqual(got, lostRefs) {
		t.Fatalf("the re-proposal's check carried %v, the lost set as sent was %v", got, lostRefs)
	}
	if spy.deltaBases[1] != lostBase {
		t.Fatalf("the re-proposal expected %+v; the lost CAS expected %+v (the same base)", spy.deltaBases[1], lostBase)
	}
	if len(spy.checks) < 2 || fmt.Sprintf("%p", spy.checks[1]) != fmt.Sprintf("%p", lost) {
		t.Fatal("the re-proposal was not checked by change first with the same set")
	}
	head, err := spy.GetHead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []uint64{3, 5} {
		if _, ok := head.Chunks[c]; !ok {
			t.Fatalf("chunk %d is not in HEAD after the settlement and the next cut: %v", c, head.Chunks)
		}
	}
}

// A cut that changes several chunks commits every one of them by change:
// the change set names each changed chunk, and HEAD ends with all of them.
// The test remotes refuse a CAS by change whose set, applied to HEAD,
// differs from the proposal (a dropped index would otherwise publish a
// HEAD that silently lost the chunk: the confirmation checks identity only).
func TestV11CutCommitsEveryChangedChunk(t *testing.T) {
	withV11Format(t)
	s, l, spy := deltaSpyLayer(t)
	for _, c := range []uint32{1, 2, 6} {
		if _, err := s.Write(c*ctChunkBlocks, makeBlock(ctBlockSize, byte(0xD0+c))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatalf("a three-chunk cut by change: %v", err)
	}
	if len(spy.deltas) != 1 || len(spy.deltas[0]) != 3 {
		t.Fatalf("change sets %v; want one naming chunks 1, 2 and 6", spy.deltas)
	}
	head, err := spy.GetHead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []uint64{1, 2, 6} {
		if _, ok := head.Chunks[c]; !ok || spy.deltas[0][c] == nil || *spy.deltas[0][c] != head.Chunks[c] {
			t.Fatalf("chunk %d: HEAD %v, change %v", c, head.Chunks[c], spy.deltas[0][c])
		}
	}
}
