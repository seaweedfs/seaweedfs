package backend

import (
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// MaxDiskReads is how many reads one disk may have at a time, which is more than
// a disk works on at once. One that hangs keeps a thread for each of its reads,
// and the Go runtime ends a process that has 10,000 threads.
const MaxDiskReads = 512

// DiskHangTime is how long a disk may take to finish any of MaxDiskReads reads
// before others are refused. A var for tests to shorten it.
var DiskHangTime = 10 * time.Second

// ErrDiskHangs refuses a read, so that the client asks another replica, or the
// server other EC shards, at once. The filer repeats a delete that is told to try
// again, and gives up on others.
var ErrDiskHangs = errors.New("the disk does not answer, try again later")

// DiskReads counts the reads of one disk.
type DiskReads struct {
	dir     string
	running chan struct{}
	// fullSince is when a read found MaxDiskReads others, as the time since
	// processStart, and 0 once one of them has ended.
	fullSince atomic.Int64
	warned    atomic.Int64 // the fullSince that the log has
}

var (
	processStart = time.Now()
	diskReads    sync.Map // *DiskReads by directory
)

// DiskReadsOf returns what counts the reads of the files in dir: a volume server
// has one directory on each disk.
func DiskReadsOf(dir string) *DiskReads {
	dir = filepath.Clean(dir)
	reads, ok := diskReads.Load(dir)
	if !ok {
		reads, _ = diskReads.LoadOrStore(dir, &DiskReads{dir: dir, running: make(chan struct{}, MaxDiskReads)})
	}
	return reads.(*DiskReads)
}

// Begin waits until the disk may have one more read. End has to follow unless it
// fails.
func (d *DiskReads) Begin() error {
	select {
	case d.running <- struct{}{}:
		return nil
	default:
		return d.wait()
	}
}

func (d *DiskReads) End() {
	<-d.running
	if d.fullSince.Load() != 0 {
		d.fullSince.Store(0)
	}
}

// wait goes on for as long as reads end, each of which lets another begin.
func (d *DiskReads) wait() error {
	for {
		now := time.Since(processStart)
		d.fullSince.CompareAndSwap(0, int64(now))
		since := d.fullSince.Load()
		if since == 0 {
			since = int64(now) // one has ended just now
		}
		left := time.Duration(since) + DiskHangTime - now
		if left <= 0 {
			if d.warned.Swap(since) != since {
				glog.Warningf("disk %s: none of %d reads has ended for %v, refusing others until one does", d.dir, MaxDiskReads, DiskHangTime)
			}
			return ErrDiskHangs
		}
		timer := time.NewTimer(left)
		select {
		case d.running <- struct{}{}:
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
