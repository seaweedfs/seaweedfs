package topic

import (
	"sync"
	"sync/atomic"
	"time"
)

// PartitionFenceName is the partition directory entry naming the one broker allowed to write it.
const PartitionFenceName = ".fence"

// PartitionFence is the fence this broker stored; every write requires its current token.
type PartitionFence struct {
	Path  string
	Epoch int64
	mu    sync.Mutex
	token string
	lost  atomic.Bool

	logFileTimeLock   sync.Mutex
	newestLogFileTime time.Time
}

func NewPartitionFence(path string, epoch int64, token string) *PartitionFence {
	return &PartitionFence{Path: path, Epoch: epoch, token: token}
}

func PartitionFencePath(t Topic, p Partition) string {
	return PartitionDir(t, p) + "/" + PartitionFenceName
}

// Token is the etag of the fence entry as this broker last wrote it.
func (f *PartitionFence) Token() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.token
}

// Hold replaces the token after this broker rewrote the fence.
func (f *PartitionFence) Hold(token string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.token = token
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
