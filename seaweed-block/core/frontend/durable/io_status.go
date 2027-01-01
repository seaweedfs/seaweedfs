package durable

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/iolatency"
)

// IOStatus counts what the frontends (NVMe, iSCSI, ublk) have asked of one
// volume since this process opened it. A write with FUA is a write and a flush.
type IOStatus struct {
	Read, Write, Flush IOOpStatus
	Discard            *IOOpStatus // nil: the volume takes no discards
}

// IOOpStatus counts the requests of one kind. Retryable and Permanent tell the
// errors apart as the NVMe/TCP and iSCSI targets do. ublk and NBD (NVMe/RDMA) have
// one answer for both, an I/O error that the guest sees.
type IOOpStatus struct {
	Latency    iolatency.Distribution // of the requests that succeeded: how many, and how long they took
	Bytes      uint64                 // that they read or wrote
	Retryable  uint64                 // requests that ended in an error which the host repeats, or takes to another path
	Permanent  uint64                 // requests that ended in any other error: the guest sees it
	InProgress uint64                 // requests that have not ended
}

type ioCounters struct{ read, write, flush, discard ioCounter }

// ioCounter is atomic throughout: it is read while a slow disk or a slow
// replica holds the locks of the I/O path.
type ioCounter struct {
	begun, bytes, retryable, permanent atomic.Uint64
	latency                            iolatency.Histogram
}

type ioRequest struct {
	counter *ioCounter
	ctx     context.Context
	start   time.Time
}

func (c *ioCounter) begin(ctx context.Context) ioRequest {
	c.begun.Add(1)
	return ioRequest{counter: c, ctx: ctx, start: time.Now()}
}

// end classifies an error as the NVMe/TCP and iSCSI targets do for their answer.
func (r ioRequest) end(n *int, err *error) {
	switch {
	case *err == nil:
		r.counter.latency.Observe(time.Since(r.start))
		if n != nil {
			r.counter.bytes.Add(uint64(*n))
		}
	case frontend.ClassifyBackendError(r.ctx, *err) == frontend.BackendErrorPermanent:
		r.counter.permanent.Add(1)
	default:
		r.counter.retryable.Add(1)
	}
}

func (c *ioCounter) status() IOOpStatus {
	// begun last: a request that ends meanwhile is not taken for more ends
	// than begins.
	s := IOOpStatus{Latency: c.latency.Snapshot(), Bytes: c.bytes.Load(), Retryable: c.retryable.Load(), Permanent: c.permanent.Load()}
	s.InProgress = c.begun.Load() - s.Latency.Count - s.Retryable - s.Permanent
	return s
}

// IOStatus takes no lock.
func (b *StorageBackend) IOStatus() IOStatus {
	s := IOStatus{Read: b.io.read.status(), Write: b.io.write.status(), Flush: b.io.flush.status()}
	if b.discardUnit != 0 {
		discard := b.io.discard.status()
		s.Discard = &discard
	}
	return s
}
