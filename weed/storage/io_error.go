package storage

import (
	"errors"
	"sync"
	"syscall"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
)

const IoErrorTolerance = 3

type IoErrorTracker struct {
	lastIoError        error
	lastIoErrorCount   int32
	lastSyncError      error
	failedSyncs        int32 // in a row, also counted in lastIoErrorCount
	ioErrorQuarantined bool
	lastIoErrorLock    sync.RWMutex
}

func (t *IoErrorTracker) checkReadWriteError(err error) {
	if err == nil {
		t.clearIoError()
		return
	}
	if isStorageIoError(err) {
		t.noteIoError(err)
		return
	}
	if errors.Is(err, backend.ErrDiskHangs) {
		return // the disk was not asked
	}
	t.clearIoError()
}

// checkSyncError keeps a count of its own of the syncs that fail in a row. A
// disk that cannot write still takes appends into the page cache and serves
// reads, and their success must not hide the failed syncs.
func (t *IoErrorTracker) checkSyncError(err error) {
	if err != nil {
		t.checkReadWriteError(err)
	}
	t.lastIoErrorLock.Lock()
	defer t.lastIoErrorLock.Unlock()
	if err == nil {
		t.lastSyncError, t.failedSyncs = nil, 0
	} else if isStorageIoError(err) {
		t.lastSyncError = err
		t.failedSyncs++
	}
}

func isStorageIoError(err error) bool {
	if errors.Is(err, syscall.EIO) {
		return true
	}
	if isWindowsStorageIoError(err) {
		return true
	}
	return false
}

func (t *IoErrorTracker) noteIoError(err error) {
	t.lastIoErrorLock.Lock()
	defer t.lastIoErrorLock.Unlock()
	t.lastIoError = err
	t.lastIoErrorCount++
	stats.VolumeServerStorageIoErrorCounter.Inc()
}

func (t *IoErrorTracker) clearIoError() {
	t.lastIoErrorLock.Lock()
	defer t.lastIoErrorLock.Unlock()
	t.lastIoError = nil
	t.lastIoErrorCount = 0
}

func (t *IoErrorTracker) resetIoErrorState() {
	t.lastIoErrorLock.Lock()
	defer t.lastIoErrorLock.Unlock()
	t.lastIoError = nil
	t.lastIoErrorCount = 0
	t.lastSyncError = nil
	t.failedSyncs = 0
	t.ioErrorQuarantined = false
}

func (t *IoErrorTracker) markIoQuarantined() {
	t.lastIoErrorLock.Lock()
	defer t.lastIoErrorLock.Unlock()
	t.ioErrorQuarantined = true
}

func (t *IoErrorTracker) getIoErrorState() (error, int32, bool) {
	t.lastIoErrorLock.RLock()
	defer t.lastIoErrorLock.RUnlock()
	if t.failedSyncs > t.lastIoErrorCount {
		return t.lastSyncError, t.failedSyncs, t.ioErrorQuarantined
	}
	return t.lastIoError, t.lastIoErrorCount, t.ioErrorQuarantined
}
