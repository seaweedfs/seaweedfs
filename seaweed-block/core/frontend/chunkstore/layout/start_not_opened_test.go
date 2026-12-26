package layout

import (
	"context"
	"errors"
	"sync"
	"testing"
)

// flipHead answers Start's reads with a record held by another copy (so it
// decides to claim) and the claim's own reads with a record naming this copy
// (a previous process's write: the claim stops, errHeadMoved), every time.
type flipHead struct {
	*memHead
	mu             sync.Mutex
	reads          int
	foreign, ownly Head
}

func (f *flipHead) ReadHead(context.Context) (Head, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	if f.reads%2 == 1 {
		return f.foreign.clone(), true, nil
	}
	return f.ownly.clone(), true, nil
}

// F1: the opening's attempt bound ends
// in a typed "not opened, try later" (ErrNotOpened) with no record write of
// this process, never in an internal error.
func TestStartBoundEndsNotOpened(t *testing.T) {
	ctx := context.Background()
	base := Unclaimed(idFor("v1"), nil)
	base.Gen = 5
	foreign, ownly := base, base
	foreign.State, foreign.Holder, foreign.ClaimID, foreign.Epoch = StateLive, "other/r1", "k-other", 1
	ownly.State, ownly.Holder, ownly.ClaimID, ownly.Epoch = StateLive, "s1/r1", "k1", 1
	st := &flipHead{memHead: &memHead{h: &base}, foreign: foreign, ownly: ownly}
	line := HolderID{Epoch: 2, Holder: "s1/r1"}
	_, err := Start(ctx, st, &fakeLease{ended: true}, line, LocalRoot{Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k1", Fresh: true, CanStartFrom: anyStart})
	if !errors.Is(err, ErrNotOpened) {
		t.Fatalf("Start after %d reads: %v; want ErrNotOpened", st.reads, err)
	}
	if st.updates != 0 {
		t.Fatalf("the unopened start wrote the record %d times", st.updates)
	}
}
