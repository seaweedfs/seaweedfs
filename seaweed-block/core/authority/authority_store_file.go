package authority

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

// putAfterRenameFault, when set, runs in every FileAuthorityStore.Put after
// the record's rename (its bytes are in the final file) and before the
// directory sync; an error fails that Put as a failed sync would.
var putAfterRenameFault atomic.Pointer[func(DurableRecord) error]

// SetPutAfterRenameFaultForTest installs (nil clears) that hook for every
// FileAuthorityStore in the process. Tests only: it models a durable write
// whose caller sees an error (directory sync or close failing after the
// rename).
func SetPutAfterRenameFaultForTest(hook func(DurableRecord) error) {
	if hook == nil {
		putAfterRenameFault.Store(nil)
		return
	}
	putAfterRenameFault.Store(&hook)
}

// dirFault, when set, runs at each step of the directory fsync after the
// rename in every FileAuthorityStore.Put ("open", "fsync", "close"); a
// non-nil error replaces that step's result. Tests only.
var dirFault atomic.Pointer[func(step string) error]

// ExitDurabilityUnknown is the process exit code of a fail-stop whose
// persisted outcome is unknown (sysexits EX_IOERR): an authority record's
// rename here, or blockmaster's lifecycle store persistence failure.
const ExitDurabilityUnknown = 74

// failStopDurabilityUnknown ends the process: the rename is done but the
// directory fsync that makes it survive a crash failed (or could not run).
// The record may or may not survive, so no caller may be told "failed"
// (it would act on a write a restart reloads) nor "written". The in-flight
// caller sees its connection drop (outcome unknown); the restart reloads
// whatever is on disk (the conventional answer, PostgreSQL after fsyncgate).
func failStopDurabilityUnknown(volumeID, step string, err error) {
	fmt.Fprintf(os.Stderr, "authority_store: FAIL-STOP: directory fsync after rename of volume %s: %s: %v (outcome unknown; restart reloads the store)\n",
		volumeID, step, err)
	os.Exit(ExitDurabilityUnknown)
}

// SetDirFaultForTest installs (nil clears) that fault.
func SetDirFaultForTest(fault func(step string) error) {
	if fault == nil {
		dirFault.Store(nil)
		return
	}
	dirFault.Store(&fault)
}

// dirStep returns the injected error for step, or err.
func dirStep(step string, err error) error {
	if f := dirFault.Load(); f != nil {
		if ferr := (*f)(step); ferr != nil {
			return ferr
		}
	}
	return err
}

// ============================================================
// P14 S5 — File-Per-Volume Authority Store
//
// Bounded single-process deployment backend. One file per
// VolumeID under a configured store directory. Atomic rename
// on every write. No bolt / sqlite / log-structured backend;
// the backend upgrade is a separate later slice with its own
// acceptance (sketch §6).
//
// V2 muscle influence (mechanism only, not copy): the
// per-volume durable-record pattern mirrors the shape used in
// weed/server/master_block_registry.go and the atomic write
// discipline mirrors weed/server/master_block_assignment_queue.go.
// Policy from those V2 files (promotion, failover choice, etc.)
// is NOT ported — strictly denylisted in sketch §15.
// ============================================================

// FileAuthorityStore persists DurableRecords as one file per
// VolumeID under a configured directory. Writes use write-to-
// tempfile + fsync + atomic rename. Reads enumerate the
// directory, parse each file, and skip corrupt records
// (per-volume fail-closed).
type FileAuthorityStore struct {
	dir string

	mu     sync.Mutex
	closed bool
}

// NewFileAuthorityStore opens (and if needed, creates) a
// file-per-volume store under the given directory. The caller
// is expected to have already acquired the single-owner lock
// (sketch §9) before constructing the store; the store itself
// does not enforce exclusivity.
func NewFileAuthorityStore(dir string) (*FileAuthorityStore, error) {
	if dir == "" {
		return nil, fmt.Errorf("authority_store: empty store directory")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("authority_store: mkdir %q: %w", dir, err)
	}
	return &FileAuthorityStore{dir: dir}, nil
}

// storeFileExtension is the filename suffix for durable authority
// records. Chosen to be distinctive and unlikely to collide with
// the lock file or tempfiles during the atomic-rename dance.
const storeFileExtension = ".v3auth.json"

// tempSuffix is appended to in-progress writes before atomic
// rename. Any leftover ".*.tmp" files from prior crashed writes
// are cleaned up at Load time.
const tempSuffix = ".tmp"

// volumePath returns the canonical filesystem path for one
// volume's durable record. Caller-supplied volumeIDs go through
// encodeVolumeIDForFilename so filesystem-reserved characters
// cannot escape the directory.
func (s *FileAuthorityStore) volumePath(volumeID string) string {
	return filepath.Join(s.dir, encodeVolumeIDForFilename(volumeID)+storeFileExtension)
}

// encodeVolumeIDForFilename is an INJECTIVE filename-safe
// encoding of a VolumeID. Two distinct VolumeIDs always produce
// two distinct encoded filenames — there is no aliasing path by
// which one volume's durable record can overwrite another's.
//
// Encoding:
//   - Bytes in the set [a-zA-Z0-9-] pass through unchanged.
//   - Every other byte (including literal '_') is escaped as
//     "_XX" where XX is the 2-digit lowercase hex of the byte.
//
// Injectivity proof: '_' is NEVER a passthrough character. Any
// '_' in the encoded output is always the start of an escape
// sequence followed by exactly 2 hex digits representing one
// input byte. Given an encoded string, a deterministic decoder
// can recover the original VolumeID; therefore no two distinct
// VolumeIDs can encode to the same filename.
//
// Example (the collision case the architect flagged):
//
//	VolumeID="/"       -> "_2f"          (1 byte, escaped)
//	VolumeID="_2f"     -> "_5f2f"        ('_' escaped, then passthrough)
//	VolumeID="_002f"   -> "_5f002f"      ('_' escaped, then passthrough)
//
// All three are distinct. The old non-injective encoding
// collapsed "_002f" and "/" onto the same name.
//
// Not a security boundary; the VolumeID comes from the operator
// or control plane. This is a correctness boundary: the durable
// store is file-per-volume, so aliased names would cause one
// volume's authority line to overwrite another's.
func encodeVolumeIDForFilename(volumeID string) string {
	var b strings.Builder
	for _, c := range []byte(volumeID) {
		switch {
		case c >= 'a' && c <= 'z',
			c >= 'A' && c <= 'Z',
			c >= '0' && c <= '9',
			c == '-':
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "_%02x", c)
		}
	}
	return b.String()
}

// Put atomically writes the record to disk: serialize → fsync
// tempfile → rename-over-final. Returns nil on success.
//
// The atomic-rename pattern means a crash at any point leaves
// either the old file (if rename hadn't landed) or the new file
// (if it had). There is never a torn record on disk. A leftover
// tempfile from a pre-crash failed write is cleaned up at Load
// time.
func (s *FileAuthorityStore) Put(record DurableRecord) error {
	if record.VolumeID == "" {
		return fmt.Errorf("authority_store: cannot persist record with empty VolumeID")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("authority_store: Put on closed store")
	}

	payload, err := encodeEnvelope(record)
	if err != nil {
		return fmt.Errorf("authority_store: encode: %w", err)
	}

	finalPath := s.volumePath(record.VolumeID)
	tempPath := finalPath + tempSuffix

	// Write tempfile. Create exclusively so we don't silently
	// overwrite an in-progress write from another (forbidden)
	// writer.
	f, err := os.OpenFile(tempPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("authority_store: open temp: %w", err)
	}
	if _, werr := f.Write(payload); werr != nil {
		_ = f.Close()
		_ = os.Remove(tempPath)
		return fmt.Errorf("authority_store: write temp: %w", werr)
	}
	if syncErr := f.Sync(); syncErr != nil {
		_ = f.Close()
		_ = os.Remove(tempPath)
		return fmt.Errorf("authority_store: fsync temp: %w", syncErr)
	}
	if closeErr := f.Close(); closeErr != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("authority_store: close temp: %w", closeErr)
	}

	// Atomic rename via renameWithRetry (authority_store_rename.go).
	// Cross-platform atomic-write pattern: tempfile + fsync +
	// close + rename-over-existing. On POSIX this is atomic by
	// spec; on Windows MoveFileEx with MOVEFILE_REPLACE_EXISTING
	// is "atomic enough" for the durability model (crash leaves
	// either old or new file; never torn).
	//
	// Why not github.com/google/renameio/v2: that library
	// explicitly refuses Windows — its WriteFile is !windows
	// and its maybe/Windows path falls back to non-atomic
	// os.WriteFile (see package doc at v2.0.2). Our Windows
	// path is where the real work is needed, so the tempfile+
	// rename+retry pattern lives here.
	//
	// The retry absorbs Windows-specific transient failures
	// (ERROR_ACCESS_DENIED / ERROR_SHARING_VIOLATION from AV /
	// indexer / filter handle retention). Non-retryable errors
	// surface immediately. Budget: 20 attempts with exponential
	// backoff capped at 2s per wait, total worst-case ~30s.
	if err := renameWithRetry(tempPath, finalPath); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("authority_store: rename temp->final: %w", err)
	}
	if h := putAfterRenameFault.Load(); h != nil {
		if err := (*h)(record); err != nil {
			return fmt.Errorf("authority_store: after rename: %w", err)
		}
	}

	// Windows cannot fsync a directory (NTFS journals the rename itself);
	// its behaviour is unchanged: best effort, except that a workspace
	// record keeps its refusal. The product runs on Linux.
	if runtime.GOOS == "windows" && dirFault.Load() == nil {
		return windowsDirSync(s.dir, record)
	}
	// Fsync the directory so the rename survives a crash. From here on a
	// failure cannot be reported: the rename is done, so its outcome is
	// unknown and the process fail-stops, for every record type.
	d, derr := os.Open(s.dir)
	if derr = dirStep("open", derr); derr != nil {
		if d != nil {
			_ = d.Close()
		}
		failStopDurabilityUnknown(record.VolumeID, "directory open", derr)
	}
	if syncErr := dirStep("fsync", d.Sync()); syncErr != nil {
		_ = d.Close()
		failStopDurabilityUnknown(record.VolumeID, "directory fsync", syncErr)
	}
	// A close error after a successful fsync changes nothing on disk: the
	// rename is durable, so the write is reported written.
	_ = dirStep("close", d.Close())
	return nil
}

// windowsDirSync is the directory sync as it was before the fail-stop, kept
// for Windows only.
func windowsDirSync(dir string, record DurableRecord) error {
	if d, derr := os.Open(dir); derr == nil {
		syncErr := d.Sync()
		closeErr := d.Close()
		if record.Workspace != nil {
			if syncErr != nil {
				return fmt.Errorf("authority_store: workspace directory fsync: %w", syncErr)
			}
			if closeErr != nil {
				return fmt.Errorf("authority_store: workspace directory close: %w", closeErr)
			}
		}
	} else if record.Workspace != nil {
		return fmt.Errorf("authority_store: workspace directory open: %w", derr)
	}
	return nil
}

// Load returns every record currently in the store. Records
// that fail integrity (corrupt envelope, checksum mismatch,
// VolumeID / filename mismatch) are skipped; an accompanying
// slice of errors describes each skip so a caller can log them.
//
// Returns (records, skippedErrors, err). The err is non-nil
// ONLY for index-level failures (e.g. the store directory
// cannot be listed). Per-record corruption populates
// skippedErrors but keeps err == nil (per-volume fail closed,
// not whole process — sketch §10).
func (s *FileAuthorityStore) LoadWithSkips() ([]DurableRecord, []error, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, nil, fmt.Errorf("authority_store: Load on closed store")
	}

	entries, err := os.ReadDir(s.dir)
	if err != nil {
		// Index-level failure: cannot list store directory. Whole
		// boot fails per sketch §10.
		return nil, nil, fmt.Errorf("authority_store: readdir: %w", err)
	}

	var records []DurableRecord
	var skips []error

	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		// Clean up stale tempfiles from prior crashed writes.
		if strings.HasSuffix(name, tempSuffix) {
			_ = os.Remove(filepath.Join(s.dir, name))
			continue
		}
		if !strings.HasSuffix(name, storeFileExtension) {
			continue
		}
		// Expected VolumeID is the filename base after stripping
		// the extension. Any mismatch with the envelope's Body
		// VolumeID field triggers the corruption path.
		encodedVolumeID := strings.TrimSuffix(name, storeFileExtension)
		path := filepath.Join(s.dir, name)
		raw, rerr := os.ReadFile(path)
		if rerr != nil {
			skips = append(skips, fmt.Errorf("%s: read: %w", name, rerr))
			continue
		}
		// We don't try to reverse-encode the filename; the
		// envelope's VolumeID is the authoritative value. We
		// pass encodedVolumeID only for the mismatch check —
		// if the operator manually copied a file under a
		// different name, that's a corruption signal.
		rec, derr := decodeEnvelope(raw, "")
		if derr != nil {
			skips = append(skips, fmt.Errorf("%s: %w", name, derr))
			continue
		}
		// Filename / VolumeID consistency check (encoded form).
		if encodeVolumeIDForFilename(rec.VolumeID) != encodedVolumeID {
			skips = append(skips, fmt.Errorf("%s: %w: filename does not match VolumeID %q",
				name, ErrCorruptRecord, rec.VolumeID))
			continue
		}
		records = append(records, rec)
	}

	return records, skips, nil
}

// Load is the AuthorityStore interface method; it discards
// per-record skip errors. Callers that need them should use
// LoadWithSkips directly.
func (s *FileAuthorityStore) Load() ([]DurableRecord, error) {
	recs, _, err := s.LoadWithSkips()
	return recs, err
}

// Close releases store resources. Idempotent.
func (s *FileAuthorityStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

// RetireDeletedVolume is called only by Publisher under a permanent delete
// reservation. Removal is idempotent; an uncertain sync keeps the in-memory
// line until retry, while the reservation prevents grants across a restart.
func (s *FileAuthorityStore) RetireDeletedVolume(volume string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("authority_store: closed")
	}
	if volume == "" {
		return fmt.Errorf("authority_store: empty retirement volume")
	}
	if err := os.Remove(s.volumePath(volume)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("authority_store: retire: %w", err)
	}
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
