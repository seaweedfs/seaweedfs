package durable

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// errProjectionProviderClosed: a capture admission asked for the projection
// after the provider closed.
var errProjectionProviderClosed = errors.New("durable: capture admission: provider closed")

// projectionFlight is the provider's one projection reader for capture
// admissions. The projection takes the replica adapter's lock, and a capture
// admission asks for it with the capture lock held, so the wait must end
// with the cut; the read itself cannot be cancelled. The rule:
//   - at most one view.Projection() call is outstanding at any time (one
//     reader goroutine, owned by the provider: it ends when Projection
//     returns, and Close joins it within projectionReaderCloseWait, holding
//     no lock, then proceeds and logs a reader still blocked, so an adapter
//     that waits on the provider cannot deadlock shutdown);
//   - a caller uses only a read that started after the caller arrived (it
//     joins one, or waits for the running one to end and then starts or joins
//     the next), so an admission never decides on a projection read before its
//     own check, and nothing is cached across checks;
//   - every waiting caller returns when its context ends.
type projectionFlight struct {
	mu      sync.Mutex
	cur     *projectionRead // the read in progress; nil when none
	started uint64          // reads started so far
	readers sync.WaitGroup  // the reader goroutine (at most one)
}

// projectionReaderCloseWait bounds Close's join of a projection read still
// blocked on the replica adapter's lock (a var for tests).
var projectionReaderCloseWait = 5 * time.Second

// testProjectionWait, when set, runs as a caller starts waiting on read r,
// having arrived after `arrived` reads had started (tests only: a handshake
// that the caller is waiting, and a point to end its context while r
// completes).
var testProjectionWait func(r *projectionRead, arrived uint64)

type projectionRead struct {
	seq  uint64
	done chan struct{} // closed once p is set
	p    frontend.Projection
}

// projectionWithin is the volume's projection read after this call began, or
// ctx's error once ctx ends first, or errProjectionProviderClosed.
func (p *DurableProvider) projectionWithin(ctx context.Context) (frontend.Projection, error) {
	f := &p.projections
	f.mu.Lock()
	arrived := f.started
	for {
		if err := ctx.Err(); err != nil {
			f.mu.Unlock()
			return frontend.Projection{}, fmt.Errorf("durable: capture admission: %w", context.Cause(ctx))
		}
		r := f.cur
		if r == nil {
			var err error
			if r, err = p.startProjectionReadLocked(f); err != nil {
				f.mu.Unlock()
				return frontend.Projection{}, err
			}
		}
		f.mu.Unlock()
		if hook := testProjectionWait; hook != nil {
			hook(r, arrived)
		}
		select {
		case <-r.done:
		case <-ctx.Done():
		}
		// The cut's end wins over a read that completed at the same time: an
		// admission whose context ended is refused, never accepted.
		if err := ctx.Err(); err != nil {
			return frontend.Projection{}, fmt.Errorf("durable: capture admission: the volume's projection did not answer before the cut ended: %w", context.Cause(ctx))
		}
		if r.seq > arrived {
			return r.p, nil
		}
		// That read began before this call: wait for one that began after.
		f.mu.Lock()
	}
}

// startProjectionReadLocked starts the provider's one projection read (f.mu
// held, no read in progress). It is admitted under p.mu, so none starts once
// Close has marked the provider closed.
func (p *DurableProvider) startProjectionReadLocked(f *projectionFlight) (*projectionRead, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, errProjectionProviderClosed
	}
	f.readers.Add(1)
	p.mu.Unlock()
	f.started++
	r := &projectionRead{seq: f.started, done: make(chan struct{})}
	f.cur = r
	go func() {
		defer f.readers.Done()
		proj := p.view.Projection()
		f.mu.Lock()
		r.p = proj
		if f.cur == r {
			f.cur = nil
		}
		f.mu.Unlock()
		close(r.done)
	}()
	return r, nil
}

// joinProjectionReader waits for the provider's projection read to return,
// at most bound, holding no lock. It reports whether the read returned; a
// read still blocked is logged and left to end when the adapter's lock frees.
func (p *DurableProvider) joinProjectionReader(bound time.Duration) bool {
	done := make(chan struct{})
	go func() { p.projections.readers.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(bound):
		log.Printf("durable: close: a capture admission's projection read has not returned after %v (the replica adapter's lock is held); closing without it", bound)
		return false
	}
}
