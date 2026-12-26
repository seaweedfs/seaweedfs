package durable

import (
	"sync/atomic"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// Block 1.2: who may serve is decided by the record. A process whose own
// restart write was accepted on a record naming this host and this local copy
// is bound to that record; for it the provider's view answers with the
// record's line, whatever the master's projection says, so every gate that
// reads the projection admits it. Before such a write nothing changes.

// recordView is the provider's view: the master's view until the process is
// record-bound, then the accepted line, frozen: the line of its own accepted
// claim or restart write, which its chunk layer's lineage and capture check
// carry. A lapsed, missing, returning or disagreeing master never changes it;
// a new line comes only from a new own accepted write (a new attach).
type recordView struct {
	inner frontend.ProjectionView
	bound atomic.Pointer[frontend.Projection]
}

func (v *recordView) Projection() frontend.Projection {
	p := v.inner.Projection() // always read, as today (its locks and waits stay where they were)
	if b := v.bound.Load(); b != nil {
		return *b
	}
	return p
}

// LeaseLapsed passes the master's lease through to the completion checks
// while the process is not record-bound (a volume without a name, whose lease
// is its stop); a record-bound process (a named volume) has no lease.
func (v *recordView) LeaseLapsed() bool {
	if v.bound.Load() != nil {
		return false
	}
	lv, ok := v.inner.(frontend.LeaseView)
	return ok && lv.LeaseLapsed()
}

// recordLevelView keeps the inner view's lock-free format level.
type recordLevelView struct{ *recordView }

func (v recordLevelView) FormatLevelNow() uint32 {
	return v.inner.(interface{ FormatLevelNow() uint32 }).FormatLevelNow()
}

func newRecordView(inner frontend.ProjectionView) (frontend.ProjectionView, *recordView) {
	rv := &recordView{inner: inner}
	if _, ok := inner.(interface{ FormatLevelNow() uint32 }); ok {
		return recordLevelView{rv}, rv
	}
	return rv, rv
}

// recordBoundEndpointVersion: the record carries no endpoint version; a
// record-bound line uses this constant (Block 1.2).
const recordBoundEndpointVersion = 1

// RecordBound reports whether this process is bound to its volume's record by
// its own accepted claim or restart write (Block 1.2): the host's readiness
// then does not ask for a master lease.
func (p *DurableProvider) RecordBound() bool { return p.record.bound.Load() != nil }

// RecordLine is the ONE read of the record binding for a caller outside the
// provider (a named volume's host view): the bound line and true once this
// process's own claim or restart write was accepted, else false.
func (p *DurableProvider) RecordLine() (frontend.Projection, bool) {
	if b := p.record.bound.Load(); b != nil {
		return *b, true
	}
	return frontend.Projection{}, false
}
