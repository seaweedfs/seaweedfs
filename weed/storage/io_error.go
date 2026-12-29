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
	return t.lastIoError, t.lastIoErrorCount, t.ioErrorQuarantined
}
