package durable

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// SetTestAfterChunkResolve installs the test-only hook CutVolume runs right
// after it resolves the volume's handle and layer.
func SetTestAfterChunkResolve(p *DurableProvider, f func()) { p.testAfterChunkResolve = f }

// SetTestDetachStopIO replaces DetachVolume's StopIO call (test-only).
func SetTestDetachStopIO(p *DurableProvider, f func(ctx context.Context) error) {
	p.testDetachStopIO = f
}

// SetTestDetachTrace observes DetachVolume's stages and deadlines (test-only).
func SetTestDetachTrace(p *DurableProvider, f func(stage string, deadline time.Time)) {
	p.testDetachTrace = f
}

// SetTestChunkLoopTrace observes the cut loop's periodic cuts: "due" with the
// last cut it decided from, then "cut" with whether it was skipped
// (test-only; set before the volume opens).
func SetTestChunkLoopTrace(p *DurableProvider, f func(event string, lastCutNs int64, skipped bool)) {
	p.testChunkLoopTrace = f
}

// SetTestBeforeIOLock runs f in the backend's admission, right before the I/O
// lock (test-only).
func SetTestBeforeIOLock(b frontend.Backend, f func()) { b.(*StorageBackend).testBeforeIOLock = f }

// SetTestDrainLetGo runs f in a stop's drain, right after it let new calls in
// (test-only).
func SetTestDrainLetGo(b frontend.Backend, f func()) { b.(*StorageBackend).testDrainLetGo = f }

// SetTestBeforeAttachWait observes the first registered readiness wait.
func SetTestBeforeAttachWait(b frontend.Backend, f func()) {
	b.(*StorageBackend).testBeforeReadReadyWait = f
}

func SetTestAfterGate(b frontend.Backend, f func()) { b.(*StorageBackend).testAfterGate = f }

func StopFlipAt(b frontend.Backend) time.Time { return b.(*StorageBackend).StopFlipAt() }

func StopIOForTest(ctx context.Context, b frontend.Backend, evidence string) error {
	return b.(*StorageBackend).StopIO(ctx, evidence)
}

// SetTestChunkFenced replaces the check that the provider installs at attach.
func SetTestChunkFenced(b frontend.Backend, f func() bool) {
	sb := b.(*StorageBackend)
	sb.mu.Lock()
	defer sb.mu.Unlock()
	sb.chunkFenced = f
}

// SetTestAttachPending puts b back to "recovered, not attached yet".
func SetTestAttachPending(b frontend.Backend) {
	b.(*StorageBackend).setChunkAttachPending("test: not attached")
}

// SetTestWriteFailed makes the volume's open store say that a write of it
// failed (test-only).
func SetTestWriteFailed(p *DurableProvider, volumeID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	h.storage = writeFailedStore{h.storage}
}

type writeFailedStore struct{ storage.LogicalStorage }

func (writeFailedStore) WriteFailed() bool { return true }

// SetTestWALStoreFactory replaces the opening and the making of the volume's
// store (test-only).
func SetTestWALStoreFactory(p *DurableProvider, f func(path string, create bool) (*storage.WALStore, error)) {
	p.testWALStoreFactory = f
}

// StoreForTest is the volume's open store.
func StoreForTest(p *DurableProvider, volumeID string) *storage.WALStore {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.volumes[volumeID].storage.(*storage.WALStore)
}

// SlowGuardForTest lets do run before a guard is taken away, which may hang.
func SlowGuardForTest(t testing.TB, do func()) {
	t.Cleanup(func() { removeGuard = os.Remove })
	removeGuard = func(path string) error { do(); return os.Remove(path) }
}

// LetGoForTest closes the lock's file as the kernel does when a process is gone.
func LetGoForTest(h *HostHold) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.lock != nil {
		_ = h.lock.Close()
		h.lock = nil
	}
}
