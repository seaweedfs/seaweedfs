package layout

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
)

// ErrBindingStopped refuses a record write of a binding its process has
// released (its provider closed): nothing is sent after the release.
var ErrBindingStopped = errors.New("layout: the binding was released: this process sends no further record write")

// Binding is one holder process's HEAD memory (Block 1.2, rules 1 and 2):
// the HEAD its last accepted write produced. The process reads HEAD from it
// (never a re-read value) and writes conditional on exactly its generation.
//   - A write EXPLICITLY REFUSED on its first sending means this process has
//     lost the volume: no read, no adoption, no further record write.
//   - A LOST reply (no answer) concludes nothing: the process keeps serving and
//     may send only that same write again, at the same generation. If such a
//     resend is refused, one read: the record is taken as this process's own
//     write only if it names the same holder and copy and shows exactly what
//     the write would have produced. That rests on a premise: no second live
//     incarnation of this copy exists (the local store lock).
//
// The store performs the read and the write; Binding only decides.
type Binding struct {
	settle  sync.Mutex // the one serialised point of this process's record writes
	mu      sync.Mutex
	last    Head
	pending *Head // the write whose reply was lost; only it may be sent again
	cause   HeadWriteCause
	lost    error
	settler atomic.Bool // one settlement of a lost reply runs at a time
	stopped bool        // released: no record write is sent (under mu)
	runs    sync.WaitGroup
	ctx     context.Context // ends at the release; settlement reads and resends run under it
	cancel  context.CancelFunc
}

// NewBinding binds a process to h, the HEAD its own accepted write produced.
func NewBinding(h Head) *Binding {
	ctx, cancel := context.WithCancel(context.Background())
	return &Binding{last: h.clone(), ctx: ctx, cancel: cancel}
}

// Context ends when the binding is released; a settlement runs under it.
func (b *Binding) Context() context.Context { return b.ctx }

// Stop releases the binding: no record write is sent from now on (Before
// refuses, and every send of this binding passes Before), a settlement under
// way is cancelled, and the returned channel closes once that settlement has
// ended. A write issued before the release may still land: it is this copy's
// same write at the same generation, which the next opening read decides.
func (b *Binding) Stop() (ended <-chan struct{}) {
	b.mu.Lock()
	b.stopped = true
	b.mu.Unlock()
	b.cancel()
	done := make(chan struct{})
	go func() { b.runs.Wait(); close(done) }()
	return done
}

// Lost reports why this process lost the volume, or nil.
func (b *Binding) Lost() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lost
}

// Head returns the HEAD this process's last accepted write produced.
func (b *Binding) Head() (Head, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.lost != nil {
		return Head{}, b.lost
	}
	return b.last.clone(), nil
}

// LockSettle takes the one serialised point of this process's record writes
// (rule 3): one sending or settlement at a time.
func (b *Binding) LockSettle() (unlock func()) {
	b.settle.Lock()
	return b.settle.Unlock
}

// Before admits a write of next decided on gen: gen must be this process's
// last accepted generation, and while a reply is lost only that write may go.
// resend: next is that write, sent again.
func (b *Binding) Before(gen uint64, next Head) (resend bool, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.lost != nil {
		return false, b.lost
	}
	if b.stopped {
		return false, ErrBindingStopped
	}
	if gen != b.last.Gen {
		return false, fmt.Errorf("%w: a decision on generation %d, this process last wrote %d", ErrPrecondition, gen, b.last.Gen)
	}
	if b.pending != nil {
		if !sameWrite(*b.pending, next) {
			return false, fmt.Errorf("%w: a record write whose reply was lost is unresolved; only it may be sent again", ErrBusy)
		}
		return true, nil
	}
	return false, nil
}

// Accepted records this process's write of next on gen.
func (b *Binding) Accepted(gen uint64, next Head) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := next.clone()
	n.Gen = gen + 1
	b.last, b.pending = n, nil
}

// Failed decides a write of next on gen that failed with err. refused: the
// store answered that it did not apply; resend: this sending was not the
// first. It returns readNow when the one rule-2 read must be made: only a
// refusal of the FIRST sending means the volume is lost; a refused later
// sending is unknown and settled by the read.
func (b *Binding) Failed(gen uint64, next Head, cause HeadWriteCause, err error, refused, resend bool) (readNow bool, out error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case !refused: // no answer: nothing concluded; the same write may be sent again
		n := next.clone()
		b.pending, b.cause = &n, cause
		return false, err
	case !resend: // refused on its first sending
		b.lost = fmt.Errorf("%w: this process's record write on generation %d was refused: another writer holds the record; this process has lost the volume", ErrNotHolder, gen)
		return false, b.lost
	}
	return true, nil
}

// Resolve applies the rule-2 read (h, found, rerr) after a refused resend.
func (b *Binding) Resolve(gen uint64, next Head, err error, h Head, found bool, rerr error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rerr != nil {
		return err // still no answer: the same write may be sent again
	}
	if found && h.Gen == gen+1 && h.Holder == next.Holder && h.ClaimID == next.ClaimID && sameWrite(h, next) {
		b.last, b.pending = h.clone(), nil
		return nil
	}
	b.lost = fmt.Errorf("%w: the resend of a lost record write on generation %d was refused and HEAD (now %d) is not that write: this process has lost the volume", ErrNotHolder, gen, h.Gen)
	return b.lost
}

// StartSettler reports whether the caller is to run this binding's one
// settlement of a lost reply (false: one already runs); EndSettler ends it.
// A released binding starts none.
func (b *Binding) StartSettler() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.stopped || !b.settler.CompareAndSwap(false, true) {
		return false
	}
	b.runs.Add(1)
	return true
}

// EndSettler ends the run StartSettler granted.
func (b *Binding) EndSettler() {
	b.settler.Store(false)
	b.runs.Done()
}

// Pending reports whether a record write's reply is lost and unresolved.
func (b *Binding) Pending() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pending != nil && b.lost == nil
}

// PendingWrite returns the write whose reply was lost, its generation and
// cause, to be sent again as it is.
func (b *Binding) PendingWrite() (gen uint64, next Head, cause HeadWriteCause, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pending == nil || b.lost != nil {
		return 0, Head{}, "", false
	}
	return b.last.Gen, b.pending.clone(), b.cause, true
}

// Settle applies a read of the store (h, found, rerr) made while a reply is
// lost (rule 2): exactly the lost write, naming this holder and copy, at the
// next generation is this process's own and is adopted; the record unchanged
// leaves it to be sent again (resend reports so); anything else means another
// writer holds it.
func (b *Binding) Settle(h Head, found bool, rerr error) (Head, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case b.lost != nil:
		return Head{}, b.lost
	case rerr != nil:
		return Head{}, rerr // no answer to the read either
	case b.pending == nil:
		return b.last.clone(), nil
	case found && h.Gen == b.last.Gen+1 && h.Holder == b.pending.Holder && h.ClaimID == b.pending.ClaimID && sameWrite(h, *b.pending):
		b.last, b.pending = h.clone(), nil
		return b.last.clone(), nil
	case found && h.Gen == b.last.Gen:
		return b.last.clone(), nil
	}
	b.lost = fmt.Errorf("%w: a record write's reply was lost and HEAD (now %d, found %t) is not that write: this process has lost the volume", ErrNotHolder, h.Gen, found)
	return Head{}, b.lost
}

// sameWrite: h is next as stored (generation aside).
func sameWrite(h, next Head) bool {
	n := next.clone()
	n.Gen = h.Gen
	a, err1 := h.Encode()
	c, err2 := n.Encode()
	return err1 == nil && err2 == nil && bytes.Equal(a, c)
}
