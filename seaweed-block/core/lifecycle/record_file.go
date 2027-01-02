package lifecycle

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
)

// ErrLifecycleRecoveryRequired means a failed persistence operation may have
// changed disk. Reopen the store before making further mutations.
var ErrLifecycleRecoveryRequired = errors.New("lifecycle: store recovery required")

// RecordPersistenceError identifies the operation whose durable outcome is
// uncertain. A process host can fail-stop rather than remain alive and poisoned.
type RecordPersistenceError struct {
	Store  string
	Record string
	Err    error
}

func (e *RecordPersistenceError) Error() string {
	return fmt.Sprintf("lifecycle: persist store %q record %q: %v", e.Store, e.Record, e.Err)
}

func (e *RecordPersistenceError) Unwrap() error { return e.Err }

// PersistenceFailureHandler is called synchronously after a failed I/O has
// poisoned a store. It must not reenter a store; production exits the process.
type PersistenceFailureHandler func(*RecordPersistenceError)

// Only a write that may have touched disk poisons the store; a marshal error
// happens before any I/O, so the caller can correct the input and retry.
func latchPersistenceFailure(err error, prior *error, handler PersistenceFailureHandler) {
	var failure *RecordPersistenceError
	if !errors.As(err, &failure) {
		return
	}
	*prior = err
	if handler != nil {
		handler(failure)
	}
}

func recoveryRequired(writeErr error) error {
	if writeErr == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrLifecycleRecoveryRequired, writeErr)
}

// Hooks are installed only in isolated subprocess tests. Production uses
// the real filesystem operations; one helper owns all publication seams.
type durableRecordHooks struct {
	crash       func(string)
	fileSync    func(*os.File) error
	dirSync     func(string) error
	batchSyncfs *bool
	fsSync      func(*os.File) error
	statfsType  func(dir string, fsType uint32) uint32
}

var durableRecordHooksForTest atomic.Pointer[durableRecordHooks]

// writeRecordDurably implements INV-LIFECYCLE-STORE-DURABLE-001 for puts and
// replacements. A post-rename error may leave the new record on disk.
func writeRecordDurably(dir, name string, raw []byte) error {
	if err := writeRecordBeforeDirectorySync(dir, name, raw); err != nil {
		return &RecordPersistenceError{Store: dir, Record: name, Err: err}
	}
	if err := syncRecordDirectory(dir); err != nil {
		return &RecordPersistenceError{Store: dir, Record: name, Err: err}
	}
	return nil
}

// WriteRecordFile replaces dir/name with raw, durably. After an error the file
// may be the old or the new one.
func WriteRecordFile(dir, name string, raw []byte) error {
	return writeRecordDurably(dir, name, raw)
}

type recordWrite struct {
	name string
	raw  []byte
}

// A startup import makes all changed data durable before rename, then shares
// a directory barrier before publication. A failed step leaves complete old/new
// names. Linux >= 5.8 on ext4, xfs, btrfs or tmpfs uses one syncfs for staged
// temps; other systems sync each.
func writeRecordBatchDurably(dir string, records []recordWrite) error {
	if len(records) == 0 {
		return nil
	}
	useSyncfs := recordBatchSyncfsSupported(dir)
	hooks := durableRecordHooksForTest.Load()
	if hooks != nil && hooks.batchSyncfs != nil {
		useSyncfs = *hooks.batchSyncfs
	}
	if useSyncfs {
		return writeRecordBatchWithSyncfs(dir, records)
	}
	for _, record := range records {
		if err := writeRecordBeforeDirectorySync(dir, record.name, record.raw); err != nil {
			return &RecordPersistenceError{Store: dir, Record: record.name, Err: err}
		}
	}
	if err := syncRecordDirectory(dir); err != nil {
		return &RecordPersistenceError{Store: dir, Record: "<import-step>", Err: err}
	}
	return nil
}

// importDurabilityMode reports the batch persistence path for records under dir.
// Single-record mutations always retain their file and directory fsyncs.
func importDurabilityMode(dir string) string {
	if recordBatchSyncfsSupported(dir) {
		return "syncfs (Linux >= 5.8, local filesystem)"
	}
	return "per-file fsync (syncfs writeback error reporting unavailable)"
}

func writeRecordBatchWithSyncfs(dir string, records []recordWrite) error {
	// Opening before any write samples the filesystem's writeback errseq.
	fd, err := os.Open(dir)
	if err != nil {
		return &RecordPersistenceError{Store: dir, Record: "<import-step>", Err: err}
	}
	defer fd.Close()
	hooks := durableRecordHooksForTest.Load()
	if hooks != nil && hooks.crash != nil {
		hooks.crash("batch-open")
	}
	temps := make([]string, 0, len(records))
	defer func() {
		for _, temp := range temps {
			_ = os.Remove(temp)
		}
	}()
	for _, record := range records {
		temp, err := writeRecordTemp(dir, record.name, record.raw, false)
		if err != nil {
			return &RecordPersistenceError{Store: dir, Record: record.name, Err: err}
		}
		temps = append(temps, temp)
	}
	fsSync := syncRecordFilesystem
	if hooks != nil && hooks.fsSync != nil {
		fsSync = hooks.fsSync
	}
	// Never retry a failed syncfs: it consumes the writeback error. The caller
	// poisons the store; recovery creates fresh temps for any subsequent import.
	if hooks != nil && hooks.crash != nil {
		hooks.crash("before-syncfs")
	}
	if err := fsSync(fd); err != nil {
		return &RecordPersistenceError{Store: dir, Record: "<import-step>", Err: fmt.Errorf("lifecycle: sync record filesystem: %w", err)}
	}
	if hooks != nil && hooks.crash != nil {
		hooks.crash("after-syncfs")
	}
	for i, record := range records {
		if hooks != nil && hooks.crash != nil {
			hooks.crash("before-rename")
		}
		if err := os.Rename(temps[i], filepath.Join(dir, record.name)); err != nil {
			return &RecordPersistenceError{Store: dir, Record: record.name, Err: err}
		}
		if hooks != nil && hooks.crash != nil {
			hooks.crash("after-rename")
		}
	}
	if err := syncRecordDirectory(dir); err != nil {
		return &RecordPersistenceError{Store: dir, Record: "<import-step>", Err: err}
	}
	return nil
}

func writeRecordBeforeDirectorySync(dir, name string, raw []byte) error {
	temp, err := writeRecordTemp(dir, name, raw, true)
	if err != nil {
		return err
	}
	defer os.Remove(temp)
	hooks := durableRecordHooksForTest.Load()
	if hooks != nil && hooks.crash != nil {
		hooks.crash("before-rename")
	}
	if err := os.Rename(temp, filepath.Join(dir, name)); err != nil {
		return fmt.Errorf("lifecycle: rename record %s: %w", name, err)
	}
	if hooks != nil && hooks.crash != nil {
		hooks.crash("after-rename")
	}
	return nil
}

func writeRecordTemp(dir, name string, raw []byte, syncFile bool) (temp string, resultErr error) {
	f, err := os.CreateTemp(dir, name+".*.tmp")
	if err != nil {
		return "", fmt.Errorf("lifecycle: temp record %s: %w", name, err)
	}
	defer func() {
		if resultErr != nil {
			_ = os.Remove(f.Name())
		}
	}()
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		return "", fmt.Errorf("lifecycle: write record %s: %w", name, err)
	}
	hooks := durableRecordHooksForTest.Load()
	fileSync := f.Sync
	if hooks != nil && hooks.fileSync != nil {
		fileSync = func() error { return hooks.fileSync(f) }
	}
	if syncFile {
		if err := fileSync(); err != nil {
			_ = f.Close()
			return "", fmt.Errorf("lifecycle: sync record %s: %w", name, err)
		}
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("lifecycle: close record %s: %w", name, err)
	}
	return f.Name(), nil
}

func syncRecordDirectory(dir string) error {
	hooks := durableRecordHooksForTest.Load()
	dirSync := syncBindingParent
	if hooks != nil && hooks.dirSync != nil {
		dirSync = hooks.dirSync
	}
	if err := dirSync(dir); err != nil {
		return fmt.Errorf("lifecycle: sync record directory %s: %w", dir, err)
	}
	return nil
}
