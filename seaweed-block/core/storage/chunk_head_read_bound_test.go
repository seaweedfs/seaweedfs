package storage

import (
	"context"
	"testing"
)

// readRemote records the context its GetHead got; bounds says whether it
// declares that it bounds its own HEAD step.
type readRemote struct {
	chunkRemote
	bounds   bool
	deadline bool
	fetch    AttachFetch
	perFetch bool
}

func (r *readRemote) BoundsHeadStep() bool { return r.bounds }

func (r *readRemote) GetHead(ctx context.Context) (chunkHead, error) {
	_, r.deadline = ctx.Deadline()
	r.fetch, r.perFetch = AttachFetchFrom(ctx)
	return chunkHead{}, nil
}

// A whole-manifest HEAD read from a remote that bounds its own step is read
// fetch by fetch: each fetch bounded by the HEAD operation limit, the read as
// a whole only by the caller (its segment count grows with the volume). Any
// other remote's read is bounded as one call, as before.
func TestAWholeHeadReadIsBoundedPerFetchWhenTheRemoteBoundsItsStep(t *testing.T) {
	stepped := &readRemote{bounds: true}
	if _, err := readChunkHead(context.Background(), stepped); err != nil {
		t.Fatal(err)
	}
	if stepped.deadline || !stepped.perFetch || stepped.fetch.Bound != chunkHeadOperationTimeout {
		t.Fatalf("a remote that bounds its step: deadline=%v per-fetch=%v bound=%v; want no deadline and a per-fetch bound of %v",
			stepped.deadline, stepped.perFetch, stepped.fetch.Bound, chunkHeadOperationTimeout)
	}
	plain := &readRemote{bounds: false}
	if _, err := readChunkHead(context.Background(), plain); err != nil {
		t.Fatal(err)
	}
	if !plain.deadline || plain.perFetch {
		t.Fatalf("a remote that does not bound its step: deadline=%v per-fetch=%v; want the whole read bounded", plain.deadline, plain.perFetch)
	}
}
