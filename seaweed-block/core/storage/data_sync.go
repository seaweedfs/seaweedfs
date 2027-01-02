package storage

import (
	"fmt"
	"io"
	"log"
	"os"
)

// Data-only sync applies to WAL/extent data. Descriptor slots, chunk maps,
// creation and directory operations retain full fsync.
func configuredDataSyncMode() (string, error) {
	mode := os.Getenv("SWBLOCK_SYNC")
	if mode == "" || mode == "auto" {
		return "auto", nil
	}
	switch mode {
	case "fsync":
		return mode, nil
	case "fdatasync":
		return mode, dataSyncSupported()
	default:
		return "", fmt.Errorf("storage: invalid SWBLOCK_SYNC %q", mode)
	}
}

func selectedDataSyncMode(f *os.File) (string, string, error) {
	mode, err := configuredDataSyncMode()
	if err != nil {
		return "", "", err
	}
	reason := "explicit SWBLOCK_SYNC override"
	if mode == "auto" {
		mode, reason = defaultDataSyncMode(f)
	}
	return mode, reason, nil
}

// DataSyncStatus is immutable for the lifetime of an open volume.
type DataSyncStatus struct {
	Mode   string // the data-file sync call in use (fsync or fdatasync)
	Reason string // why it was chosen (an explicit SWBLOCK_SYNC, or the automatic choice)
}

func (s *WALStore) DataSyncPolicy() DataSyncStatus { return s.dataSyncStatus }

func newDataFileSync(f *os.File) (func() error, error) {
	sync, _, err := bindDataFileSync(f, false)
	return sync, err
}

// bindDataFileSync chooses the one sync of the data file. holes: the store makes
// holes in it, and only a full fsync makes a hole safe.
func bindDataFileSync(f *os.File, holes bool) (func() error, DataSyncStatus, error) {
	mode, reason, err := selectedDataSyncMode(f)
	if err != nil {
		return nil, DataSyncStatus{}, err
	}
	if holes && mode != "fsync" {
		mode, reason = "fsync", "holes need a full fsync"
	}
	status := DataSyncStatus{Mode: mode, Reason: reason}
	log.Printf("storage: WAL/extent sync=%s file=%s reason=%s", mode, f.Name(), reason)
	if mode == "fsync" {
		return f.Sync, status, nil
	}
	return func() error { return fdatasyncFile(f) }, status, nil
}

// Configuration errors must not create or initialize a volume file.
func validateNewStorePolicy() error {
	if _, err := configuredDataSyncMode(); err != nil {
		return err
	}
	_, err := configuredAllocationMode()
	return err
}

func configuredAllocationMode() (string, error) {
	mode := os.Getenv("SWBLOCK_ALLOCATION")
	prezero := os.Getenv("SWBLOCK_PREZERO")
	if prezero != "" && prezero != "0" && prezero != "1" {
		return "", fmt.Errorf("storage: invalid SWBLOCK_PREZERO %q", prezero)
	}
	if prezero == "1" {
		if mode != "" && mode != "prezero" {
			return "", fmt.Errorf("storage: SWBLOCK_PREZERO conflicts with SWBLOCK_ALLOCATION %q", mode)
		}
		mode = "prezero"
	}
	switch mode {
	case "", "sparse":
		return "sparse", nil
	case "fallocate":
		return "", fmt.Errorf("storage: fallocate allocation is disabled; use sparse or explicit prezero")
	case "prezero":
		return mode, dataSyncSupported()
	default:
		return "", fmt.Errorf("storage: invalid SWBLOCK_ALLOCATION %q", mode)
	}
}

// prezeroSync syncs one prezero slice; tests replace it to order or fail it.
var prezeroSync = func(f *os.File) error { return f.Sync() }

// Only newly-created files reach this hook, and the part that Grow adds to one;
// existing bytes are never rewritten: from is where the new ones start. sync
// makes a slice durable: in an open store it must go through syncFile, because
// one failed fsync is all that the kernel tells of a guest write it lost.
// Each synced slice is reported to progress (nil: not reported).
func prezeroNewStore(f *os.File, sync func() error, from, size int64, progress *recoveryReporter) error {
	mode, err := configuredAllocationMode()
	if err != nil {
		return err
	}
	if mode == "sparse" {
		return nil
	}
	zero := make([]byte, 1<<20)
	// Allocation/size/extent metadata must be fully durable before the check:
	// every slice is synced, the last one included.
	err = syncedSlices(uint64(size-from), func(base, n uint64) error {
		for off := uint64(0); off < n; {
			b := zero[:min(uint64(len(zero)), n-off)]
			w, err := f.WriteAt(b, from+int64(base+off))
			if err != nil {
				return fmt.Errorf("storage: prezero: %w", err)
			}
			if w != len(b) {
				return io.ErrShortWrite
			}
			off += uint64(w)
		}
		return sync()
	}, progress)
	if err != nil {
		return err
	}
	if err := verifyInitializedFile(f, from, size); err != nil {
		return fmt.Errorf("storage: prezero verification: %w", err)
	}
	log.Printf("storage: prezero FIEMAP verified initialized file=%s bytes=%d", f.Name(), size-from)
	return nil
}
