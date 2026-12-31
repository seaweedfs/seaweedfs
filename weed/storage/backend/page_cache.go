package backend

import (
	"fmt"
	"os"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/stats"
)

// Background passes that stream whole volume or shard files.
const (
	BackgroundOpCopy      = "copy"
	BackgroundOpVacuum    = "vacuum"
	BackgroundOpEcEncode  = "ec_encode"
	BackgroundOpEcRebuild = "ec_rebuild"
	BackgroundOpScrub     = "scrub"
	BackgroundOpEcScrub   = "ec_scrub"
)

const pageCacheDropWindow = 32 << 20

var pageSize = int64(os.Getpagesize())

func pageAlignedRange(start, end int64) (int64, int64) {
	start -= start % pageSize
	if r := end % pageSize; r != 0 {
		end += pageSize - r
	}
	return start, end - start
}

// ReadCacheDropper drops the page cache behind a background read pass, so one
// pass over a large disk does not evict what serving traffic keeps cached.
// Reads that move forward are coalesced and dropped every window. A nil file
// only counts bytes. Not safe for concurrent use.
type ReadCacheDropper struct {
	f                  *os.File
	op                 string
	readBytes, dropped prometheus.Counter
	spanStart, spanEnd int64
	lo, hi             int64
	readsAhead         bool // what lies between two reads may be wanted later
}

// NewReadCacheDropper sets FADV_SEQUENTIAL when sequential is true; pass false
// for a descriptor that also serves reads, since readahead state is per open file.
func NewReadCacheDropper(f *os.File, op string, sequential bool) *ReadCacheDropper {
	if !pageCacheDropSupported {
		f = nil
	}
	d := &ReadCacheDropper{
		f:         f,
		op:        op,
		readBytes: stats.VolumeServerBackgroundReadBytesCounter.WithLabelValues(op),
		dropped:   stats.VolumeServerBackgroundCacheDroppedBytesCounter.WithLabelValues(op),
		lo:        -1,
	}
	if f != nil && sequential {
		if err := adviseSequential(f); err != nil {
			d.disable(err)
		}
	}
	return d
}

// ReadAhead starts to read [off, off+n) into the page cache. The kernel does so by itself
// for one stream of reads, but not for several that take turns in the same file.
func (d *ReadCacheDropper) ReadAhead(off, n int64) {
	if d == nil || d.f == nil {
		return
	}
	d.readsAhead = true
	if err := readAhead(d.f, off, n); err != nil {
		glog.V(1).Infof("read ahead for %s on %s: %v", d.op, d.f.Name(), err)
	}
}

// Done records that [off, off+n) has been read and processed.
func (d *ReadCacheDropper) Done(off, n int64) {
	if d == nil || n <= 0 {
		return
	}
	d.readBytes.Add(float64(n))
	if d.f == nil {
		return
	}
	if d.lo < 0 || off < d.lo {
		d.lo = off
	}
	if off+n > d.hi {
		d.hi = off + n
	}
	gap := int64(pageCacheDropWindow)
	if d.readsAhead {
		gap = 0
	}
	if d.spanEnd > d.spanStart && (off < d.spanStart || off > d.spanEnd+gap) {
		d.flush()
	}
	if d.spanEnd == d.spanStart {
		d.spanStart, d.spanEnd = off, off
	}
	if off+n > d.spanEnd {
		d.spanEnd = off + n
	}
	if d.spanEnd-d.spanStart >= pageCacheDropWindow {
		d.flush()
	}
}

func (d *ReadCacheDropper) flush() {
	if d.spanEnd > d.spanStart {
		d.drop(d.spanStart, d.spanEnd)
	}
	d.spanStart = d.spanEnd
}

func (d *ReadCacheDropper) drop(start, end int64) {
	if d.f == nil {
		return
	}
	off, n := pageAlignedRange(start, end)
	if err := dropPages(d.f, off, n); err != nil {
		d.disable(err)
		return
	}
	d.dropped.Add(float64(end - start))
}

func (d *ReadCacheDropper) disable(err error) {
	glog.V(1).Infof("page cache drop for %s on %s disabled: %v", d.op, d.f.Name(), err)
	d.f = nil
}

// Close drops whatever is left, then the whole range read, which also covers
// the pages straddling window edges. It must run before the file is closed.
func (d *ReadCacheDropper) Close() {
	if d == nil || d.f == nil {
		return
	}
	d.flush()
	if d.lo >= 0 && d.hi > d.lo {
		if off, n := pageAlignedRange(d.lo, d.hi); n > 0 {
			_ = dropPages(d.f, off, n)
		}
	}
	d.f = nil
}

// WriteCacheDropper keeps a background sequential write out of the page cache:
// each window starts writeback when it fills, and the window before it is
// waited on and dropped. It never fsyncs; durability stays with the caller.
// It works through its own open file description, since waiting on writeback
// consumes the error the caller's fsync must still report. A nil file is
// inert. Not safe for concurrent use.
type WriteCacheDropper struct {
	f                      *os.File
	op                     string
	dropped                prometheus.Counter
	err                    error
	base, prev, start, pos int64
}

// NewWriteCacheDropper tracks writes that begin at offset base.
func NewWriteCacheDropper(f *os.File, op string, base int64) *WriteCacheDropper {
	var own *os.File
	if pageCacheDropSupported && f != nil {
		var err error
		if own, err = reopenPrivate(f); err != nil {
			glog.V(1).Infof("page cache drop for %s on %s disabled: %v", op, f.Name(), err)
		}
	}
	return &WriteCacheDropper{
		f:       own,
		op:      op,
		dropped: stats.VolumeServerBackgroundCacheDroppedBytesCounter.WithLabelValues(op),
		base:    base, prev: base, start: base, pos: base,
	}
}

// Wrote records that the next n bytes have been written.
func (d *WriteCacheDropper) Wrote(n int64) {
	if d == nil || d.f == nil || n <= 0 {
		return
	}
	d.pos += n
	if d.pos-d.start < pageCacheDropWindow {
		return
	}
	if err := startWriteback(d.f, d.start, d.pos-d.start); err != nil {
		d.fail(err)
		return
	}
	if d.start > d.prev {
		if err := waitWriteback(d.f, d.prev, d.start-d.prev); err != nil {
			d.fail(err)
			return
		}
		d.drop(d.prev, d.start)
	}
	d.prev, d.start = d.start, d.pos
}

func (d *WriteCacheDropper) drop(start, end int64) {
	off, n := pageAlignedRange(start, end)
	if err := dropPages(d.f, off, n); err != nil {
		d.disable(err)
		return
	}
	d.dropped.Add(float64(end - start))
}

func (d *WriteCacheDropper) disable(err error) {
	glog.V(1).Infof("page cache drop for %s on %s disabled: %v", d.op, d.f.Name(), err)
	d.f.Close()
	d.f = nil
}

// fail keeps a writeback error for Close. Once the wait has reported it, a
// descriptor opened later no longer sees it, so a caller that never fsyncs
// must fail on it.
func (d *WriteCacheDropper) fail(err error) {
	if d.err == nil {
		d.err = fmt.Errorf("%s writeback: %w", d.op, err)
	}
	d.disable(err)
}

// Close waits for the trailing windows and drops the whole range written. It
// returns any writeback error seen since the dropper was made.
func (d *WriteCacheDropper) Close() error {
	if d == nil {
		return nil
	}
	if d.f == nil {
		return d.err
	}
	if d.pos > d.prev {
		if err := waitWriteback(d.f, d.prev, d.pos-d.prev); err != nil {
			d.fail(err)
			return d.err
		}
		d.dropped.Add(float64(d.pos - d.prev))
	}
	if off, n := pageAlignedRange(d.base, d.pos); n > 0 {
		_ = dropPages(d.f, off, n)
	}
	d.f.Close()
	d.f = nil
	return nil
}
