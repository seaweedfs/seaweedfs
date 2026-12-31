package durable

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

var (
	// ErrUncleanEnd: the volume's guard is there. A process of this volume did not close its local store
	// since the host was booted. Final in this boot.
	ErrUncleanEnd = errors.New("durable: since this host was booted a process of the volume did not close its local store, or a release-hold did not come to its end")
	// ErrGuardUnknown: the guard could not be looked for or left. Restartable.
	ErrGuardUnknown = errors.New("durable: the volume's guard on this host could not be read or written")
)

var removeGuard = os.Remove // a var only for a test: it may hang

// HostHold is what one process holds of a volume on this host: the lock that
// keeps a second process away and, if one was left, the guard: a file on a
// memory file system that stays behind a process which did not close the
// volume's local store itself, or saw a write or sync of it fail. A process
// takes the hold before it touches the volume's directory and hands it to the
// provider (ProviderConfig.HostHold), so the lock is never let go between.
// The zero value holds nothing; a nil hold does nothing.
type HostHold struct {
	mu     sync.Mutex
	lock   *os.File
	guard  string // left by this process and still there; "" otherwise
	given  bool   // the provider has it, and lets it go
	opened bool   // the local store may have been written, and no clean close ended it

	by      time.Time // the end of the time for a clean close; zero: none
	closed  bool      // the clean close was in time
	remains bool      // but the guard is not known to be gone
	kept    bool      // it was late: the guard and the lock stay
	last    func()    // OnCleanEnd
}

// Take takes the volume's lock in dir ("": HostVolumeLockDir).
func (h *HostHold) Take(dir, volumeID string) error {
	if h == nil {
		return nil
	}
	if dir == "" {
		dir = HostVolumeLockDir
	}
	if err := makeVolumeLockDir(dir); err != nil {
		return fmt.Errorf("%w %s: %w; %s", ErrVolumeLockDirUnavailable, dir, err, volumeLockCure)
	}
	lock, err := lockVolume(dir, volumeID)
	h.lock = lock
	return err
}

// Guard refuses if there is a guard at path; with leave it leaves one.
func (h *HostHold) Guard(path string, leave bool) error {
	if h == nil {
		return nil
	}
	_, err := os.Lstat(path)
	switch {
	case err == nil:
		return fmt.Errorf("%w: %s is there", ErrUncleanEnd, path)
	case !errors.Is(err, os.ErrNotExist):
		return fmt.Errorf("%w: %w", ErrGuardUnknown, err)
	case !leave:
		return nil
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrGuardUnknown, err)
	}
	_ = f.Close() // it is empty: that it exists is all it says
	h.guard = path
	return nil
}

// CloseBy sets the end of the time for a clean close. The close looks at it itself:
// one that ends then or later is late, also if nobody has called Limit yet.
func (h *HostHold) CloseBy(end time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.by = end
}

// Limit ends the time for a clean close. clean: the store was closed without an
// error before; guardRemains: but the guard is not known to be gone, so no start of
// this boot may be let in. If not clean, guard and lock stay from here on, also if
// the close ends a moment later. It waits for no call of a disk.
func (h *HostHold) Limit() (clean, guardRemains bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return true, h.remains
	}
	h.kept = true
	return false, false
}

// OnCleanEnd: last runs once, after this process has closed the store without a
// failed write or sync and its guard is gone, and before the lock is let go. After
// any other end, or with nil, it does not run.
func (h *HostHold) OnCleanEnd(last func()) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last = last
}

// storeOpening is called right before the first call that can write to the local
// store: from here only a clean close takes the guard away.
func (h *HostHold) storeOpening() {
	if h != nil {
		h.mu.Lock()
		h.opened = true
		h.mu.Unlock()
	}
}

// storeClosed: this process closed the store, and none of its writes and syncs
// had failed, but for want of room.
func (h *HostHold) storeClosed() {
	if h != nil {
		h.mu.Lock()
		h.opened = false
		h.mu.Unlock()
	}
}

// release lets the lock go. The guard goes first, so that the next holder of
// the lock finds none; it stays if the store was not closed clean. What OnCleanEnd
// gave runs between the two, and only if the guard is known to be gone. After the time
// for the close it does nothing: the kernel lets the lock go when the process is
// gone. What it does is decided under mu, and done outside of it.
func (h *HostHold) release() {
	if h == nil {
		return
	}
	h.mu.Lock()
	if h.kept = h.kept || !h.by.IsZero() && !time.Now().Before(h.by); h.kept {
		h.mu.Unlock()
		return
	}
	lock, guard, last, clean := h.lock, h.guard, h.last, !h.opened
	h.lock, h.guard, h.last = nil, "", nil
	if clean { // else the guard stays
		h.closed = true
		h.remains = h.remains || guard != ""
	}
	h.mu.Unlock()

	if clean && guard != "" {
		err := removeGuard(guard) // if it stays, the next start is refused
		if clean = err == nil || errors.Is(err, os.ErrNotExist); clean {
			h.mu.Lock()
			h.remains = false
			h.mu.Unlock()
		}
	}
	if last != nil && clean {
		last()
	}
	if lock != nil {
		_ = lock.Close()
	}
}

// End lets go what the provider never got: a start that ended before its store.
func (h *HostHold) End() {
	if h == nil {
		return
	}
	h.mu.Lock()
	given := h.given
	h.mu.Unlock()
	if !given {
		h.release()
	}
}
