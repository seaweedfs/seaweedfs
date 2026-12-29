package backend

import (
	"errors"
	"os"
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

// diskHangTime is how long a disk may take to finish any of MaxDiskReads reads
// before others are refused.
var diskHangTime = 10 * time.Second

// ErrDiskHangs refuses a read, so that the client asks another replica, or the
// server other EC shards, at once.
var ErrDiskHangs = errors.New("the disk does not answer")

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

// DiskReadsOf returns what counts the reads of the disk with the file: a volume
// server has a directory on each.
func DiskReadsOf(f *os.File) *DiskReads {
	var dir string
	if f != nil { // else the read fails
		dir = filepath.Dir(f.Name())
	}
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
		left := time.Duration(since) + diskHangTime - now
		if left <= 0 {
			if d.warned.Swap(since) != since {
				glog.Warningf("disk %s: none of %d reads has ended for %v, refusing others until one does", d.dir, MaxDiskReads, diskHangTime)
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
