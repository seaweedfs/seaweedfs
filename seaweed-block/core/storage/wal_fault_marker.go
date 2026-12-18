package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/internal/faultseam"
	"os"
	"path/filepath"
	"time"
)

// The durable WAL fault marker.
//
// A failed fsync of the store's file leaves the failed pages clean in the page
// cache but not on the device; a restart that read the WAL through the cache
// would accept those writes, and a later flush would succeed for data that is
// not on disk. So the first process (or tool) that consumes a WAL fsync error
// persists a fault marker on ANOTHER filesystem (the marker directory, on the
// root filesystem) before it reports the error, and every later open refuses
// while the marker is there, until an operator clear removes it.
//
// The marker is also the clear's only record (C9): one file,
// written by durable replace (temp file, fsync, rename, fsync of the
// directory), so its phase and its existence change together.

// ErrFaultMarked: the store has a durable WAL fault marker; it is not opened
// until an operator clears the fault.
var ErrFaultMarked = errors.New("storage: the store has a WAL fault marker: it is not opened until an operator clears the fault")

const (
	faultMarkerSuffix = ".wal-fault"
	dirtyMarkSuffix   = ".wal-dirty"
)

// markerStem names one store's marks in the marker directory: the store
// file's base name and a short hash of its absolute path, so two stores with
// the same base name in different roots never share a mark.
func markerStem(storePath string) string {
	abs, err := filepath.Abs(storePath)
	if err != nil {
		abs = storePath
	}
	sum := sha256.Sum256([]byte(filepath.Clean(abs)))
	return filepath.Base(storePath) + "." + hex.EncodeToString(sum[:6])
}

// FaultMarkerPath is the store's fault marker in markerDir.
func FaultMarkerPath(markerDir, storePath string) string {
	return filepath.Join(markerDir, markerStem(storePath)+faultMarkerSuffix)
}

// DirtyMarkPath is the store's dirty mark in markerDir.
func DirtyMarkPath(markerDir, storePath string) string {
	return filepath.Join(markerDir, markerStem(storePath)+dirtyMarkSuffix)
}

// faultRecord is the fault marker's content. Phase is empty for a fault the
// serving side recorded; a clear writes its phase and generations (C9).
type faultRecord struct {
	Version   int    `json:"version"`
	StorePath string `json:"store_path"`
	StoreUUID string `json:"store_uuid,omitempty"`
	Phase     string `json:"phase,omitempty"`
	// OrigBoot is the boot the fault was recorded in; LastBoot the last boot
	// that may have mutated the store (armed by every clear attempt before
	// its first mutation). C7 (B): a clear runs only in a later boot.
	OrigBoot string `json:"orig_boot,omitempty"`
	LastBoot string `json:"last_boot,omitempty"`
	G0       uint64 `json:"g0,omitempty"`
	G1       uint64 `json:"g1,omitempty"`
	// TgtG is the clear's target generation ((D)): fixed at
	// locked->recovered from the selected generation and persisted before any
	// generation mutation; a resume uses it and never recomputes selected+1.
	// DECLARED: nothing sets it until the real bump lands.
	TgtG   uint64 `json:"tgt_g,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// writeDurable replaces path with data durably: a temp file in the same
// directory, fsynced, renamed over path, then the directory fsynced. A crash
// leaves the old content or the new, never a partial file.
// writeDurableStepForTest sees each durable step of writeDurable that
// succeeded ("file-synced", then "dir-synced") with the bytes written. Nil
// in production.
var writeDurableStepForTest func(path string, data []byte, step string)

// The sync operations writeDurable calls, so a test can make the sync
// ITSELF report an error (a writer that ignores it must fail the test).
var (
	durableFileSync = func(f *os.File, data []byte) error { return f.Sync() }
	durableDirSync  = func(dir string, data []byte) error {
		if h := faultseam.DurableDirSync; h != nil { // a test seam; nil in production
			if err := h(dir, data); err != nil {
				return err
			}
		}
		return syncDir(dir)
	}
)

// errDurableRenamedNotSynced: writeDurable's rename landed but the directory
// sync after it failed: the new content is visible and may not survive a
// crash (the old content may come back).
var errDurableRenamedNotSynced = errors.New("storage: the record was renamed into place but its directory sync failed")

func writeDurable(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := durableFileSync(tmp, data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if h := writeDurableStepForTest; h != nil {
		h(path, data, "file-synced")
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := durableDirSync(dir, data); err != nil {
		return fmt.Errorf("%w: %w", errDurableRenamedNotSynced, err)
	}
	if h := writeDurableStepForTest; h != nil {
		h(path, data, "dir-synced")
	}
	return nil
}

// faultMarkerPresent reports whether the store's fault marker exists. Any
// error other than "not there" is reported, never read as absent.
func faultMarkerPresent(markerDir, storePath string) (bool, error) {
	_, err := os.Stat(FaultMarkerPath(markerDir, storePath))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

// entryBarrierSync syncs the marker directory at a serving entry (a seam for
// tests).
var entryBarrierSync = syncDir

// ErrEntryBarrier: the serving entry could not sync the marker directory, so
// the namespace it would read is not established.
var ErrEntryBarrier = errors.New("storage: the WAL fault marker directory could not be synced at open: the volume is not served")

// refuseIfFaultMarked is the open's check, before it reads the WAL. The
// serving-entry barrier: under the flock, the marker directory is
// synced BEFORE the namespace is read, so a visibly unlinked marker means the
// clear's finalization is durable; a failed sync refuses.
func refuseIfFaultMarked(markerDir, storePath string, f *os.File) error {
	if markerDir == "" {
		return nil
	}
	if err := entryBarrierSync(markerDir); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrEntryBarrier, markerDir, err)
	}
	st, _, err := readMarkerState(markerDir, storePath, f)
	switch {
	case st == markerNone && err == nil, st == markerCleared:
		return nil
	case err != nil && st == markerNone:
		return fmt.Errorf("storage: read the WAL fault marker of %s: %w", storePath, err)
	case err != nil:
		return fmt.Errorf("%w (%s): %v", ErrFaultMarked, FaultMarkerPath(markerDir, storePath), err)
	}
	return fmt.Errorf("%w (%s)", ErrFaultMarked, FaultMarkerPath(markerDir, storePath))
}

// The marker file's state for a store: none, a fault (any record that is not
// a matching cleared record), or the CLEARED record of a completed clear.
type markerState int

const (
	markerNone markerState = iota
	markerFault
	markerCleared
)

// markerStoreGeneration is the store's durable identity generation, read on
// the locked descriptor, that a cleared record must name (a seam: tests that
// double the clear's generation double it too).
var markerStoreGeneration = func(f *os.File) (uint64, error) { return durableClearGeneration(f, ossSlotImplAcceptor) }

// readMarkerState classifies the store's marker file. A cleared record counts
// as "no fault" ONLY when it names this store (its UUID) and the store's
// CURRENT identity generation; any other cleared record, and an unreadable
// or malformed file, is a fault, reported with the reason as err.
func readMarkerState(markerDir, storePath string, f *os.File) (markerState, faultRecord, error) {
	present, err := faultMarkerPresent(markerDir, storePath)
	if err != nil {
		return markerNone, faultRecord{}, err
	}
	if !present {
		return markerNone, faultRecord{}, nil
	}
	rec, err := readFaultRecord(FaultMarkerPath(markerDir, storePath))
	if err != nil {
		return markerFault, faultRecord{}, err
	}
	if rec.Phase != clearPhaseCleared {
		return markerFault, rec, nil
	}
	uuid, err := storeIdentityAt(f)
	if err != nil {
		return markerFault, rec, fmt.Errorf("a cleared record, and the store's identity is unreadable: %w", err)
	}
	gen, err := markerStoreGeneration(f)
	if err != nil {
		return markerFault, rec, fmt.Errorf("a cleared record, and the store's generation is unreadable: %w", err)
	}
	if rec.TgtG == 0 || rec.StoreUUID != hex.EncodeToString(uuid[:]) || rec.TgtG != gen {
		return markerFault, rec, fmt.Errorf("%w: the cleared record names store %q at generation %d; the store is %x at generation %d",
			ErrClearRecordMismatch, rec.StoreUUID, rec.TgtG, uuid[:], gen)
	}
	return markerCleared, rec, nil
}

// persistFaultMarker records a fault the serving side consumed. An existing
// marker (a clear's record, or an earlier fault) is kept as it is and synced
// again with its directory; otherwise a fresh record is written durably.
func (s *WALStore) persistFaultMarker(reason error) error {
	if s.faultMarkerDir == "" {
		return nil
	}
	path := FaultMarkerPath(s.faultMarkerDir, s.path)
	if h := faultseam.MarkerWrite; h != nil { // a test seam; nil in production
		h(path)
	}
	if present, err := faultMarkerPresent(s.faultMarkerDir, s.path); err != nil {
		return err
	} else if present {
		// An earlier fault (or a clear in progress) is kept and synced again.
		// A completed clear's CLEARED record, or an unreadable file, is
		// superseded by this fault's record through the same atomic replace.
		if rec, rerr := readFaultRecord(path); rerr == nil && rec.Phase != clearPhaseCleared {
			return resyncFile(path)
		}
	}
	// The UUID captured at open: a slot fsync can fail while its
	// publication holds descMu, so no publisher lock is taken here.
	rec := faultRecord{Version: 1, StorePath: s.path, StoreUUID: s.storeUUIDHex, Reason: errString(reason)}
	// The faulting boot is the original and the last mutating boot. An
	// unknown boot leaves the binding empty: the marker still refuses every
	// open, and a later clear refuses an unknown binding.
	if id, err := currentBootID(); err == nil {
		rec.OrigBoot, rec.LastBoot = id, id
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return writeDurable(path, data)
}

// resyncFile fsyncs an existing file and its directory (a marker left by an
// interrupted create may not be durable yet).
func resyncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

// recordFault runs in the latch's winner when the store consumes a WAL fsync
// or append error: the fault is already fenced in memory, and every caller
// that finds it (stickyIOFault, a later latch) waits until this records it.
//
// One absolute fatal deadline is owned by the first latch: when a marker
// directory and a FailStop are configured, the hard exit is armed HERE, at
// the latch, for faultFatalAfter (4 s), before the marker write starts and
// before FailStop can be called, so nothing in or after the callback extends
// it. It covers the marker write and the process and transport teardown.
//
//   - The marker is durable within faultMarkerWriteDeadline (3 s): the
//     fatal timer is stopped and every waiter is released with the fault.
//   - It is not (an error or the deadline): FailStop is called. It only
//     schedules the supervisor's exit and returns, so the waiters, this
//     caller included, are never released while the process lives: no
//     fault is reported without a durable marker. The armed hard exit ends
//     the process at 4 s from the latch at the latest.
//   - No marker directory, or no FailStop (library use): no fatal timer, and
//     the waiters are released with the fault. That mode has NO
//     marker-before-report guarantee.
func (s *WALStore) recordFault(reason error) {
	if h := recordFaultForTest; h != nil {
		h()
	}
	if s.faultMarkerDir == "" {
		s.markFaultRecorded()
		return
	}
	var fatal *time.Timer
	if s.failStop != nil {
		fatal = time.AfterFunc(faultFatalAfter, func() {
			faultFatalExit(fmt.Errorf("the fault marker of %s was not durable within %s of the fault (%v)", s.path, faultFatalAfter, reason))
		})
	}
	done := make(chan error, 1)
	go func() { done <- s.persistFaultMarker(reason) }()
	var err error
	select {
	case err = <-done:
	case <-time.After(faultMarkerWriteDeadline):
		err = fmt.Errorf("the marker write did not finish within %s", faultMarkerWriteDeadline)
	}
	if err == nil {
		if fatal != nil {
			fatal.Stop()
		}
		s.markFaultRecorded()
		return
	}
	failErr := fmt.Errorf("storage: the WAL fault marker of %s could not be written: %w (fault: %v)", s.path, err, reason)
	if s.failStop == nil {
		s.markFaultRecorded() // library use: no marker-before-report guarantee
		return
	}
	s.failStop(failErr)   // schedules the exit; the armed hard exit bounds it
	s.waitFaultRecorded() // released only by the process exit (or a test's release seam)
}

// recordFaultForTest sees each recordFault call (a seam for tests).
var recordFaultForTest func()

// The fatal-deadline budget, inside the 5 s guest-visible wait (C.W): the
// marker write may take up to faultMarkerWriteDeadline; the hard exit fires
// faultFatalAfter after the first latch (armed at the latch, before FailStop).
// faultFatalExit is that hard exit (a seam for tests).
var (
	faultMarkerWriteDeadline = 3 * time.Second
	faultFatalAfter          = 4 * time.Second
	// The hard exit does NO blocking work before it exits: no logging (a full
	// or stopped stderr pipe could block it past the budget). The
	// diagnostics are the supervisor's, from the FailStop path.
	faultFatalExit = func(error) { os.Exit(70) }
)

// releaseFaultWaitersForTest ends the blocked waiters of a store whose marker
// could not be written; production never calls it (the process exits).
func (s *WALStore) releaseFaultWaitersForTest() { s.markFaultRecorded() }

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// ---- the dirty mark (projection S5; C11 schedule (i)) ----
//
// The dirty mark names this boot. It is persisted before any WAL append past
// synced and at the start of every recovery (before the replay sync), and it is
// removed when a Sync reaches the head with no other Sync in flight, under the
// store mutex, so no append can slip between the recheck and the unlink. A
// same-boot open that finds it refuses (wal_unclean): the previous process
// stopped with writes the page cache may hold but the disk may not. Keeping
// the mark longer is always safe; it only adds refusals.

// dirtyMarkDirSync syncs the marker directory after the dirty mark's unlink
// (a seam for tests).
var dirtyMarkDirSync = syncDir

// The review-of-record refusals.
var (
	// ErrPageCacheNotDropped: the clear's page-cache drop advice failed (or
	// is unavailable on this platform).
	ErrPageCacheNotDropped = errors.New("storage: clear: the store's page-cache drop failed")
	// ErrBootIdentityUnknown: this boot's identity, or a dirty mark's, is
	// missing or invalid, so same-boot cannot be decided.
	ErrBootIdentityUnknown = errors.New("storage: the boot identity is unknown or invalid: same-boot cannot be decided")
)

// ErrWALUnclean: the store's dirty mark is from this boot.
var ErrWALUnclean = errors.New("storage: the store stopped with unflushed writes in this boot: it is not opened until a host reboot or an operator clear")

// ensureDirtyMarkLocked persists the dirty mark if it is not set. Caller holds
// s.mu. A mark that cannot be written refuses the append and stops the
// process: without it a same-boot restart would serve the cached pages.
func (s *WALStore) ensureDirtyMarkLocked(force bool) error {
	if s.faultMarkerDir == "" || (s.dirtyMarked && !force) {
		return nil
	}
	id, err := currentBootID()
	if err == nil {
		err = writeDurable(DirtyMarkPath(s.faultMarkerDir, s.path), []byte(id))
	}
	if err != nil {
		failErr := fmt.Errorf("storage: the dirty mark of %s could not be written: %w", s.path, err)
		if s.failStop != nil {
			s.failStop(failErr)
		}
		return failErr
	}
	s.dirtyMarked = true
	return nil
}

// clearDirtyMarkLocked removes the dirty mark when synced reached the head.
// Caller holds s.mu. A failed removal leaves the mark (safe).
func (s *WALStore) clearDirtyMarkLocked() {
	if s.faultMarkerDir == "" || !s.dirtyMarked {
		return
	}
	path := DirtyMarkPath(s.faultMarkerDir, s.path)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return
	}
	// The mark is gone from the namespace: the next append re-marks, even
	// if the unlink is not durable yet (a mark that reappears after a crash
	// only adds a refusal).
	s.dirtyMarked = false
	_ = dirtyMarkDirSync(filepath.Dir(path))
}

// refuseIfDirtyThisBoot is the open's same-boot check, before the start's own
// dirty mark is written.
func refuseIfDirtyThisBoot(markerDir, storePath string) error {
	if markerDir == "" {
		return nil
	}
	dirty, err := dirtyMarkOfThisBoot(markerDir, storePath)
	if err != nil {
		return fmt.Errorf("storage: read the dirty mark of %s: %w", storePath, err)
	}
	if dirty {
		return fmt.Errorf("%w (%s)", ErrWALUnclean, DirtyMarkPath(markerDir, storePath))
	}
	return nil
}

// validBootID: the canonical boot UUID shape (Linux boot_id: 8-4-4-4-12
// lowercase hex), or, in a non-Linux build only, its development sentinel.
// Anything else is unknown, never another boot.
func validBootID(id string) bool {
	if devBootSentinel != "" && id == devBootSentinel {
		return true
	}
	if len(id) != 36 {
		return false
	}
	for i, c := range id {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
				return false
			}
		}
	}
	return true
}
