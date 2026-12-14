package storage

import (
	"context"
	"testing"
	"time"
)

// stepRemote is a chunk remote whose CASHead records the context it got;
// bounds says whether it declares that it bounds its own HEAD step.
type stepRemote struct {
	chunkRemote
	bounds    bool
	deadline  bool
	budget    time.Duration
	hasBudget bool
}

func (r *stepRemote) BoundsHeadStep() bool { return r.bounds }

func (r *stepRemote) CASHead(ctx context.Context, _ chunkHeadVersion, _ chunkHead) (uint64, error) {
	_, r.deadline = ctx.Deadline()
	r.budget, r.hasBudget = ChunkHeadStepBudget(ctx)
	return 1, nil
}

// A remote that bounds its own HEAD step gets the step budget and no
// deadline for the whole call: its preparation, which grows with the volume,
// runs under the caller's budget. Any other remote gets the whole call
// bounded, as before.
func TestCASBoundsOnlyTheHeadStepOfARemoteThatBoundsIt(t *testing.T) {
	for _, c := range []struct {
		name         string
		remote       *stepRemote
		wantDeadline bool
		wantBudget   bool
	}{
		{"bounds its step", &stepRemote{bounds: true}, false, true},
		{"declares it does not", &stepRemote{bounds: false}, true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := casChunkHead(context.Background(), c.remote, chunkHeadVersion{}, chunkHead{}); err != nil {
				t.Fatal(err)
			}
			if c.remote.deadline != c.wantDeadline || c.remote.hasBudget != c.wantBudget {
				t.Fatalf("CASHead got deadline=%v budget=%v(%v); want deadline=%v budget=%v", c.remote.deadline, c.remote.hasBudget, c.remote.budget, c.wantDeadline, c.wantBudget)
			}
			if c.wantBudget && c.remote.budget != chunkHeadOperationTimeout {
				t.Fatalf("step budget %v, want %v", c.remote.budget, chunkHeadOperationTimeout)
			}
		})
	}
	// A remote without the method at all is bounded as before.
	plain := &plainCASRemote{}
	if _, err := casChunkHead(context.Background(), plain, chunkHeadVersion{}, chunkHead{}); err != nil || !plain.deadline {
		t.Fatalf("a remote without BoundsHeadStep: err=%v deadline=%v, want the whole call bounded", err, plain.deadline)
	}
}

type plainCASRemote struct {
	chunkRemote
	deadline bool
}

func (r *plainCASRemote) CASHead(ctx context.Context, _ chunkHeadVersion, _ chunkHead) (uint64, error) {
	_, r.deadline = ctx.Deadline()
	return 1, nil
}
