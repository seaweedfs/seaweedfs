package storage

// BACKLOG 116 slice "clear finish + B3-B6".
//
// B4: the clear's finish never leaves a moment without fault evidence. It
// publishes a CLEARED record over the fault marker by one atomic rename (after
// both slots carry the target generation and the dirty mark's removal is
// synced). Open reads a cleared record as "no fault" only when it names this
// store and its CURRENT identity generation; anything else refuses. A failure
// before the rename keeps the fault; a failure after the rename, before its
// directory sync, is an uncertain outcome whose rerun is idempotent; a later
// fault supersedes the cleared record by the same atomic rename.
//
// B3: the marker directory takes a durable probe file at every open, so a
// directory that cannot hold the marker refuses before serving; whether it
// shares the store's device is reported, not refused.
//
// B5: the fault fields are set before the store's background workers start.
//
// B6: no production code binds a metadata factory, so no store a factory owns
// exists for the offline enrollment to write into.

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

func readMarkerRecordForTest(t *testing.T, markerDir, path string) faultRecord {
	t.Helper()
	raw, err := os.ReadFile(FaultMarkerPath(markerDir, path))
	if err != nil {
		t.Fatalf("read the marker file: %v", err)
	}
	var rec faultRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("decode the marker file: %v", err)
	}
	return rec
}

func storeUUIDHexForTest(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	id, err := storeIdentityAt(f)
	if err != nil {
		t.Fatal(err)
	}
	return hexString(id[:])
}

func hexString(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, 0, 2*len(b))
	for _, c := range b {
		out = append(out, digits[c>>4], digits[c&15])
	}
	return string(out)
}

// B4: a completed clear leaves a CLEARED record naming this store and its
// new generation where the fault marker was, never an absent file; the store
// then opens.
func TestClearPublishesAClearedRecordInPlaceOfTheMarker(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
		t.Fatalf("ClearFault: %+v %v", res, err)
	}
	rec := readMarkerRecordForTest(t, markerDir, path)
	g, err := StoreGeneration(path)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Phase != clearPhaseCleared || rec.TgtG != g || rec.StoreUUID != storeUUIDHexForTest(t, path) {
		t.Fatalf("after the clear the marker file holds phase %q tgt %d uuid %q; want %q at generation %d for this store", rec.Phase, rec.TgtG, rec.StoreUUID, clearPhaseCleared, g)
	}
	if _, err := os.Stat(DirtyMarkPath(markerDir, path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the dirty mark remains: %v", err)
	}
	s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatalf("open after the clear: %v", err)
	}
	_ = s.Close()
}

// B4: a failure before the rename keeps the fault: the marker still refuses,
// and a rerun completes the clear without a second bump.
func TestClearFailureBeforeTheRenameKeepsTheFault(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	g0, _ := StoreGeneration(path)
	old := durableFileSync
	durableFileSync = func(f *os.File, data []byte) error {
		if strings.Contains(string(data), `"phase":"`+clearPhaseCleared+`"`) {
			return errors.New("injected: the cleared record's file sync fails")
		}
		return old(f, data)
	}
	_, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	durableFileSync = old
	if err == nil {
		t.Fatal("the clear reported success with its cleared record unwritten")
	}
	if rec := readMarkerRecordForTest(t, markerDir, path); rec.Phase == clearPhaseCleared {
		t.Fatal("the cleared record is in place although its write failed before the rename")
	}
	if s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir}); !errors.Is(err, ErrFaultMarked) {
		if s != nil {
			_ = s.Close()
		}
		t.Fatalf("open after a failure before the rename: %v; want ErrFaultMarked", err)
	}
	inBoot(t, bootC) // the failed clear armed boot B as the last mutating boot
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
		t.Fatalf("the rerun: %+v %v", res, err)
	}
	if g, _ := StoreGeneration(path); g != g0+1 {
		t.Fatalf("generation after the rerun %d; want %d (one bump)", g, g0+1)
	}
}

// B4: the rename landed but its directory sync failed: the outcome is
// uncertain (reported as such), and a rerun is idempotent (the same target
// generation, the same record, no second bump).
func TestClearSyncFailureAfterTheRenameIsUncertainAndTheRerunIsIdempotent(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	g0, _ := StoreGeneration(path)
	old := durableDirSync
	durableDirSync = func(dir string, data []byte) error {
		if strings.Contains(string(data), `"phase":"`+clearPhaseCleared+`"`) {
			return errors.New("injected: the directory sync after the cleared record's rename fails")
		}
		return old(dir, data)
	}
	_, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	durableDirSync = old
	if !errors.Is(err, ErrClearOutcomeUncertain) {
		t.Fatalf("a sync failure after the rename: %v; want ErrClearOutcomeUncertain", err)
	}
	first := readMarkerRecordForTest(t, markerDir, path)
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
	if err != nil || !res.AlreadyCleared {
		t.Fatalf("the rerun: %+v %v; want AlreadyCleared", res, err)
	}
	if g, _ := StoreGeneration(path); g != g0+1 {
		t.Fatalf("generation after the rerun %d; want %d (no second bump)", g, g0+1)
	}
	if again := readMarkerRecordForTest(t, markerDir, path); again.Phase != clearPhaseCleared || again.TgtG != first.TgtG {
		t.Fatalf("the rerun left phase %q tgt %d; want the same cleared record at %d", again.Phase, again.TgtG, first.TgtG)
	}
}

// B4: a cleared record that names another generation or another store, or is
// malformed, is not "no fault": open refuses.
func TestAClearedRecordThatDoesNotMatchRefusesTheOpen(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
		t.Fatalf("ClearFault: %+v %v", res, err)
	}
	good := readMarkerRecordForTest(t, markerDir, path)
	for name, edit := range map[string]func(r *faultRecord){
		"an older generation": func(r *faultRecord) { r.TgtG-- },
		"another store":       func(r *faultRecord) { r.StoreUUID = strings.Repeat("0", 32) },
		"no generation":       func(r *faultRecord) { r.TgtG = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			rec := good
			edit(&rec)
			if err := writeFaultRecord(FaultMarkerPath(markerDir, path), rec); err != nil {
				t.Fatal(err)
			}
			if s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir}); err == nil {
				_ = s.Close()
				t.Fatalf("a cleared record with %s opened the store", name)
			}
		})
	}
	t.Run("malformed", func(t *testing.T) {
		if err := os.WriteFile(FaultMarkerPath(markerDir, path), []byte("{not json"), 0o600); err != nil {
			t.Fatal(err)
		}
		if s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir}); err == nil {
			_ = s.Close()
			t.Fatal("a malformed marker file opened the store")
		}
	})
}

// B4: a later fault writes a new marker over the cleared record (the same
// atomic replace), and the store refuses again.
func TestALaterFaultSupersedesTheClearedRecord(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	if res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil || !res.Cleared {
		t.Fatalf("ClearFault: %+v %v", res, err)
	}
	s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatalf("open after the clear: %v", err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	s.noteFsyncFailure(errors.New("injected: a later WAL fsync EIO"))
	_ = s.Close()
	if rec := readMarkerRecordForTest(t, markerDir, path); rec.Phase == clearPhaseCleared {
		t.Fatal("the later fault left the cleared record in place")
	}
	if s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir}); !errors.Is(err, ErrFaultMarked) {
		if s != nil {
			_ = s.Close()
		}
		t.Fatalf("open after the later fault: %v; want ErrFaultMarked", err)
	}
}

// B3: a marker directory that cannot take a durable file refuses the open
// before serving (not at the first fault, where only FailStop is left).
func TestAnOpenRefusesAMarkerDirectoryThatCannotTakeAFile(t *testing.T) {
	if runtime.GOOS != "linux" || os.Geteuid() == 0 {
		t.Skip("needs a non-root Linux process: directory permissions are the probe's subject")
	}
	path := filepath.Join(t.TempDir(), "v1.bin")
	markerDir := t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if err := os.Chmod(markerDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(markerDir, 0o700) })
	if s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir}); !errors.Is(err, ErrFaultMarkerDirUnwritable) {
		if s != nil {
			_ = s.Close()
		}
		t.Fatalf("open with a read-only marker directory: %v; want ErrFaultMarkerDirUnwritable", err)
	}
}

// B3: whether the marker directory shares the store's device is reported
// (shared, separate, or unknown), never refused.
func TestFaultMarkerDirDeviceIsReportedNotRefused(t *testing.T) {
	markers, root := t.TempDir(), t.TempDir()
	for _, c := range []struct {
		devOf func(string) (uint64, error)
		want  string
	}{
		{func(string) (uint64, error) { return 7, nil }, FaultMarkerDirDeviceShared},
		{func(p string) (uint64, error) {
			if p == filepath.Clean(markers) {
				return 7, nil
			}
			return 8, nil
		}, FaultMarkerDirDeviceSeparate},
		{func(string) (uint64, error) { return 0, errDeviceUnknown }, FaultMarkerDirDeviceUnknown},
	} {
		if got := faultMarkerDirDevice(markers, root, c.devOf); got != c.want {
			t.Fatalf("device state %q; want %q", got, c.want)
		}
	}
}

// B5: the store's background workers start with the fault fields already
// set, so a fault they meet at once is recorded under the configured marker
// directory and FailStop (never as an unconfigured library store).
func TestTheFaultFieldsAreSetBeforeTheWorkersStart(t *testing.T) {
	markerDir := t.TempDir()
	var sawDir string
	var sawFailStop, sawUUID bool
	old := workersStartForTest
	workersStartForTest = func(s *WALStore) {
		sawDir, sawFailStop, sawUUID = s.faultMarkerDir, s.failStop != nil, s.storeUUIDHex != ""
	}
	t.Cleanup(func() { workersStartForTest = old })
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "v1.bin"), 32, 4096, WALStoreOptions{FaultMarkerDir: markerDir, FailStop: func(error) {}})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if sawDir != markerDir || !sawFailStop || !sawUUID {
		t.Fatalf("at the workers' start: marker dir %q, FailStop %v, store UUID %v; want all set", sawDir, sawFailStop, sawUUID)
	}
}

// B6: no non-test file in the module binds a metadata factory (the
// composite-literal key or an assignment), so no factory-owned store exists
// for the offline enrollment to write into.
func TestNoProductionCodeBindsAMetadataFactory(t *testing.T) {
	set := regexp.MustCompile(`\bMetadataFactory\s*(:[^=]|=[^=])`)
	root := filepath.Join("..", "..")
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name := d.Name(); name == "vendor" || name == "testdata" || strings.HasPrefix(name, ".") && p != root {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(b), "\n") {
			if set.MatchString(line) {
				t.Errorf("%s:%d binds a metadata factory in production code: %s", p, i+1, strings.TrimSpace(line))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// markerHoldsTheClearedRecord reports whether the store's marker file holds a
// completed clear's record (the finish never leaves an absent marker).
func markerHoldsTheClearedRecord(t *testing.T, markerDir, path string) bool {
	t.Helper()
	rec, err := readFaultRecord(FaultMarkerPath(markerDir, path))
	return err == nil && rec.Phase == clearPhaseCleared
}
