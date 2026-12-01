package topic

import (
	"sync"
	"sync/atomic"
	"time"
)

// PartitionFenceName is the partition directory entry naming the one broker allowed to write it.
const PartitionFenceName = ".fence"

// PartitionFence is the fence this broker stored; every write requires its token unchanged.
type PartitionFence struct {
	Path  string
	Epoch int64
	Token string
	lost  atomic.Bool

	logFileTimeLock   sync.Mutex
	newestLogFileTime time.Time
}

func PartitionFencePath(t Topic, p Partition) string {
	return PartitionDir(t, p) + "/" + PartitionFenceName
}

// MarkLost records that another broker has taken the fence.
func (f *PartitionFence) MarkLost() {
	f.lost.Store(true)
}

func (f *PartitionFence) IsLost() bool {
	return f.lost.Load()
}

// NoteLogFileTime records a log file already named by start second t.
func (f *PartitionFence) NoteLogFileTime(t time.Time) {
	if f == nil {
		return
	}
	f.logFileTimeLock.Lock()
	defer f.logFileTimeLock.Unlock()
	if t.After(f.newestLogFileTime) {
		f.newestLogFileTime = t
	}
}

// LogFileTime is the time to name a window starting at startTime by. It is never
// before a log file already named, so names keep offset order across leaders' clocks.
func (f *PartitionFence) LogFileTime(startTime time.Time) time.Time {
	if f == nil {
		return startTime
	}
	f.logFileTimeLock.Lock()
	defer f.logFileTimeLock.Unlock()
	if startTime.Before(f.newestLogFileTime) {
		return f.newestLogFileTime
	}
	f.newestLogFileTime = startTime
	return startTime
}
