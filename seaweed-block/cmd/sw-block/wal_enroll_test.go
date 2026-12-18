package main

// sw-block ops wal-enroll: the offline enrollment of an existing store, so
// the descriptor intent cell protects it. The store is a real v1.1.4 store
// (core/storage/testdata/upgrade_v114), rebuilt from its sparse fixture.

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/faultseam"
)

// v114StoreForEnroll rebuilds the v1.1.4 store's files in a temporary
// directory and returns the store path.
func v114StoreForEnroll(t *testing.T) string {
	t.Helper()
	dir := filepath.Join("..", "..", "core", "storage", "testdata", "upgrade_v114")
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var man map[string]struct {
		Size   int64   `json:"size"`
		Pages  []int64 `json:"pages"`
		SHA256 string  `json:"sha256"`
	}
	if err := json.Unmarshal(raw, &man); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "v1.bin")
	for name, target := range map[string]string{"store": path, "chunkmap": path + ".chunkmap"} {
		sf := man[name]
		gz, err := os.Open(filepath.Join(dir, name+".pages.gz"))
		if err != nil {
			t.Fatal(err)
		}
		zr, err := gzip.NewReader(gz)
		if err != nil {
			t.Fatal(err)
		}
		pages, err := io.ReadAll(zr)
		_ = gz.Close()
		if err != nil {
			t.Fatal(err)
		}
		img := make([]byte, sf.Size)
		for i, off := range sf.Pages {
			copy(img[off:off+4096], pages[i*4096:(i+1)*4096])
		}
		if sum := sha256.Sum256(img); hex.EncodeToString(sum[:]) != sf.SHA256 {
			t.Fatalf("%s: the rebuilt image is not the recorded v1.1.4 file", name)
		}
		if err := os.WriteFile(target, img, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

// runEnroll runs the enrollment with the operator's statement that the host
// was freshly booted and nothing has opened the store since.
func runEnroll(t *testing.T, path, markerDir, lockDir string) (int, string, string) {
	t.Helper()
	return runEnrollArgs(t, path, markerDir, lockDir, "--after-fresh-boot")
}

func runEnrollArgs(t *testing.T, path, markerDir, lockDir string, extra ...string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	args := append([]string{"ops", "wal-enroll", "--path", path, "--fault-marker-dir", markerDir, "--volume-id", "v1", "--volume-lock-dir", lockDir}, extra...)
	code := run(args, &out, &errb)
	return code, out.String(), errb.String()
}

// The chunk-state field of both descriptor slots (bytes 306 of slot A at 0
// and slot B at 4096): above 1 is refused by a v1.1.4 decoder.
func slotChunkStates(t *testing.T, path string) [2]uint16 {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return [2]uint16{binary.LittleEndian.Uint16(raw[306:]), binary.LittleEndian.Uint16(raw[4096+306:])}
}

func TestOpsWALEnrollEnrollsAnExistingStoreThatThenServesItsData(t *testing.T) {
	path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
	if before := slotChunkStates(t, path); before[0] > 1 || before[1] > 1 {
		t.Fatalf("setup: the v1.1.4 store already carries the cell bit %v", before)
	}
	code, out, errb := runEnroll(t, path, markers, locks)
	if code != ops.VolumeStatusExitOK || !strings.HasPrefix(out, "enrolled: ") {
		t.Fatalf("enroll: exit %d, stdout %q, stderr %q; want 0 and 'enrolled: '", code, out, errb)
	}
	// The downgrade fence: both slots now carry the cell bit, which a v1.1.4
	// decoder refuses as a newer format.
	if after := slotChunkStates(t, path); after[0] <= 1 || after[1] <= 1 {
		t.Fatalf("after enrollment the slots' chunk-state is %v; want both above 1 (refused by v1.1.4)", after)
	}
	// SW_BLOCK_ENROLL_OUT keeps a copy of the v1.1.4 store before and after
	// enrollment, for the downgrade check by a binary built at v1.1.4.
	if out := os.Getenv("SW_BLOCK_ENROLL_OUT"); out != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(out, "enrolled.bin"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if raw, err = os.ReadFile(path + ".chunkmap"); err == nil {
			err = os.WriteFile(filepath.Join(out, "enrolled.bin.chunkmap"), raw, 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
		orig := v114StoreForEnroll(t)
		for _, sfx := range []string{"", ".chunkmap"} {
			raw, err := os.ReadFile(orig + sfx)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(out, "original.bin"+sfx), raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	s, err := storage.OpenWALStoreWithOptions(path, storage.WALStoreOptions{FaultMarkerDir: markers})
	if err != nil {
		t.Fatalf("open after enrollment: %v", err)
	}
	defer s.Close()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	got, err := s.Read(3)
	if err != nil || !bytes.Equal(got, bytes.Repeat([]byte{0x5c}, 4096)) {
		t.Fatalf("LBA 3 after enrollment: %v; want v1.1.4's 0x5c", err)
	}
}

func TestOpsWALEnrollASecondRunIsATypedNoOp(t *testing.T) {
	path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
	if code, out, errb := runEnroll(t, path, markers, locks); code != ops.VolumeStatusExitOK {
		t.Fatalf("first enroll: exit %d %q %q", code, out, errb)
	}
	before, _ := os.ReadFile(path)
	code, out, errb := runEnroll(t, path, markers, locks)
	if code != ops.VolumeStatusExitOK || !strings.HasPrefix(out, "already enrolled: ") {
		t.Fatalf("second enroll: exit %d, stdout %q, stderr %q; want 0 and 'already enrolled: '", code, out, errb)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("the second enroll changed the store")
	}
}

func TestOpsWALEnrollRefusesAHeldVolume(t *testing.T) {
	path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
	release, err := lockVolumeOnHostForClear(locks, "v1")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	before, _ := os.ReadFile(path)
	code, out, errb := runEnroll(t, path, markers, locks)
	if code != ops.VolumeStatusExitUnhealthy || !strings.HasPrefix(out, "held: ") {
		t.Fatalf("enroll of a held volume: exit %d, stdout %q, stderr %q; want 1 and 'held: '", code, out, errb)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("the refused enroll changed the store")
	}
}

// A refusal of the enrollment itself (here: the store has a WAL fault marker)
// is a typed operator line, exit 1, and changes nothing.
func TestOpsWALEnrollRefusesAFaultMarkedStore(t *testing.T) {
	path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
	if err := os.WriteFile(storage.FaultMarkerPath(markers, path), []byte(`{"version":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(path)
	code, out, errb := runEnroll(t, path, markers, locks)
	if code != ops.VolumeStatusExitUnhealthy || !strings.HasPrefix(out, "refused: ") {
		t.Fatalf("enroll of a fault-marked store: exit %d, stdout %q, stderr %q; want 1 and 'refused: '", code, out, errb)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("the refused enroll changed the store")
	}
}

func TestOpsWALEnrollNeedsItsArguments(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run([]string{"ops", "wal-enroll", "--path", "x"}, &out, &errb); code != ops.VolumeStatusExitInvalid {
		t.Fatalf("enroll without --fault-marker-dir and --volume-id: exit %d; want %d", code, ops.VolumeStatusExitInvalid)
	}
}

// The fresh-boot precondition is an operator statement the store cannot fully
// observe: without --after-fresh-boot the enrollment refuses, prints the
// procedure, and changes nothing.
func TestOpsWALEnrollRequiresTheFreshBootStatement(t *testing.T) {
	path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
	before, _ := os.ReadFile(path)
	code, out, errb := runEnrollArgs(t, path, markers, locks)
	if code != ops.VolumeStatusExitUnhealthy || !strings.HasPrefix(out, "fresh boot required: ") ||
		!strings.Contains(out, "reboot the host") || !strings.Contains(out, "--after-fresh-boot") {
		t.Fatalf("enroll without --after-fresh-boot: exit %d, stdout %q, stderr %q; want 1, 'fresh boot required: ', the procedure and the flag", code, out, errb)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("the refused enroll changed the store")
	}
}

// The part of the precondition the store can see: a dirty mark of this boot is
// a potential mutation in this boot, and refuses even with the statement.
func TestOpsWALEnrollRefusesADirtyMarkOfThisBoot(t *testing.T) {
	path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
	s, err := storage.OpenWALStoreWithOptions(path, storage.WALStoreOptions{FaultMarkerDir: markers})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(7, make([]byte, 4096)); err != nil { // unsynced: this boot's dirty mark
		t.Fatal(err)
	}
	_ = s.Close()
	if _, err := os.Stat(storage.DirtyMarkPath(markers, path)); err != nil {
		t.Fatalf("setup: no dirty mark of this boot: %v", err)
	}
	before, _ := os.ReadFile(path)
	code, out, errb := runEnroll(t, path, markers, locks)
	if code != ops.VolumeStatusExitUnhealthy || !strings.HasPrefix(out, "reboot first: ") {
		t.Fatalf("enroll with a dirty mark of this boot: exit %d, stdout %q, stderr %q; want 1 and 'reboot first: '", code, out, errb)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("the refused enroll changed the store")
	}
}

// storeBytes is the store file and its chunk map, for an unchanged check.
func storeBytes(t *testing.T, path string) []byte {
	t.Helper()
	a, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path + ".chunkmap")
	if err != nil {
		t.Fatal(err)
	}
	return append(a, b...)
}

// patchSlot rewrites one descriptor slot (0 = A, 1 = B) with edit applied and
// its CRC32C resealed, so the slot stays CRC-valid.
func patchSlot(t *testing.T, path string, slot int, edit func(b []byte)) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b := make([]byte, 4096)
	if _, err := f.ReadAt(b, int64(slot)*4096); err != nil {
		t.Fatal(err)
	}
	edit(b)
	binary.LittleEndian.PutUint32(b[4092:], crc32.Checksum(b[:4092], crc32.MakeTable(crc32.Castagnoli)))
	if _, err := f.WriteAt(b, int64(slot)*4096); err != nil {
		t.Fatal(err)
	}
}

// olderSlot is the slot with the lower slot generation (bytes 72..80).
func olderSlot(t *testing.T, path string) int {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if binary.LittleEndian.Uint64(raw[72:]) < binary.LittleEndian.Uint64(raw[4096+72:]) {
		return 0
	}
	return 1
}

// Each refusal before any write is a typed line with exit 1 and leaves the
// store and its chunk map byte-identical.
func TestOpsWALEnrollRefusalsAreTypedAndUnchanged(t *testing.T) {
	cases := []struct {
		name  string
		flag  bool
		setup func(t *testing.T, path, markers string) (release func())
		// locks: setup holds a lock that keeps the file unreadable (Windows)
		// until release, so the unchanged check runs after release.
		locks  bool
		prefix string
	}{
		{name: "the store file is locked by another opener", flag: true, locks: true, prefix: "held: ",
			setup: func(t *testing.T, path, _ string) func() {
				f, err := os.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := storage.LockWALStoreFile(f); err != nil {
					t.Fatal(err)
				}
				return func() { _ = f.Close() }
			}},
		{name: "foreign bytes in the cell page", flag: true, prefix: "refused: ",
			setup: func(t *testing.T, path, _ string) func() {
				f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				if _, err := f.Write(bytes.Repeat([]byte{0xab}, 4096)); err != nil {
					t.Fatal(err)
				}
				return func() {}
			}},
		{name: "a half-done chunk-state format-1 upgrade", flag: true, prefix: "refused: ",
			setup: func(t *testing.T, path, _ string) func() {
				// The older slot is upgraded (format 1 with its epoch), the newer
				// one is not: the valid slots disagree on format 1.
				patchSlot(t, path, olderSlot(t, path), func(b []byte) {
					binary.LittleEndian.PutUint16(b[306:], 1)
					binary.LittleEndian.PutUint64(b[312:], 7)
				})
				return func() {}
			}},
		{name: "fenced slots with a damaged cell", flag: true, prefix: "refused: ",
			setup: func(t *testing.T, path, markers string) func() {
				if code, out, errb := runEnroll(t, path, markers, t.TempDir()); code != ops.VolumeStatusExitOK {
					t.Fatalf("setup enroll: exit %d %q %q", code, out, errb)
				}
				f, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				st, err := f.Stat()
				if err != nil {
					t.Fatal(err)
				}
				// The cell is the store's last page: flip one byte of it.
				b := make([]byte, 1)
				off := st.Size() - 4096 + 40
				if _, err := f.ReadAt(b, off); err != nil {
					t.Fatal(err)
				}
				b[0] ^= 0xff
				if _, err := f.WriteAt(b, off); err != nil {
					t.Fatal(err)
				}
				return func() {}
			}},
		{name: "an earlier-boot dirty mark without the statement", flag: false, prefix: "fresh boot required: ",
			setup: func(t *testing.T, path, markers string) func() {
				if err := os.WriteFile(storage.DirtyMarkPath(markers, path), []byte("00000000-0000-4000-8000-0000000000e1\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				return func() {}
			}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
			var before []byte
			if c.locks {
				before = storeBytes(t, path)
			}
			release := c.setup(t, path, markers)
			if !c.locks {
				before = storeBytes(t, path)
			}
			var code int
			var out, errb string
			if c.flag {
				code, out, errb = runEnroll(t, path, markers, locks)
			} else {
				code, out, errb = runEnrollArgs(t, path, markers, locks)
			}
			release()
			if code != ops.VolumeStatusExitUnhealthy || !strings.HasPrefix(out, c.prefix) {
				t.Fatalf("exit %d, stdout %q, stderr %q; want 1 and %q", code, out, errb, c.prefix)
			}
			if !bytes.Equal(before, storeBytes(t, path)) {
				t.Fatal("the refused enroll changed the store")
			}
		})
	}
}

// A failure after the enrollment's first write is outcome-uncertain (its own
// line, exit 3); after a fresh boot the rerun completes the enrollment and
// the store serves its data.
func TestOpsWALEnrollAFailureAfterTheFirstWriteIsOutcomeUncertain(t *testing.T) {
	for _, at := range []string{"cell-written", "published-1"} {
		t.Run(at, func(t *testing.T) {
			path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
			faultseam.EnrollStep = func(step string) error {
				if step == at {
					return errors.New("injected failure at " + step)
				}
				return nil
			}
			code, out, errb := runEnroll(t, path, markers, locks)
			faultseam.EnrollStep = nil
			if code != 3 || !strings.HasPrefix(out, "outcome uncertain: ") || !strings.Contains(out, "do not start the volume") {
				t.Fatalf("enroll failing at %s: exit %d, stdout %q, stderr %q; want 3 and 'outcome uncertain: ... do not start the volume'", at, code, out, errb)
			}
			if code, out, errb := runEnroll(t, path, markers, locks); code != ops.VolumeStatusExitOK || !strings.HasPrefix(out, "enrolled: ") {
				t.Fatalf("the rerun after %s: exit %d, stdout %q, stderr %q; want 0 and 'enrolled: '", at, code, out, errb)
			}
			if after := slotChunkStates(t, path); after[0] <= 1 || after[1] <= 1 {
				t.Fatalf("after the rerun the slots' chunk-state is %v; want both fenced", after)
			}
			s, err := storage.OpenWALStoreWithOptions(path, storage.WALStoreOptions{FaultMarkerDir: markers})
			if err != nil {
				t.Fatalf("open after the rerun: %v", err)
			}
			defer s.Close()
			if _, err := s.Recover(); err != nil {
				t.Fatal(err)
			}
			if got, err := s.Read(3); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{0x5c}, 4096)) {
				t.Fatalf("LBA 3 after the rerun: %v; want v1.1.4's 0x5c", err)
			}
		})
	}
}

// cellPage is the store's intent-cell page (its last page once enrolled).
func cellPage(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw[len(raw)-4096:]
}

// enrollCompletedAndServes checks the completion boundary after a reported
// enrollment: both slots valid and fenced, the store opens (normal and
// read-only) and serves the fixture's data.
func enrollCompletedAndServes(t *testing.T, path, markers string) {
	t.Helper()
	if st := slotChunkStates(t, path); st[0]&2 == 0 || st[1]&2 == 0 {
		t.Fatalf("after the enrollment the slots' chunk-state is %v; want both fenced", st)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if raw[305] != 0 || raw[4096+305] != 0 {
		t.Fatalf("after the enrollment the migration phases are %d/%d; want both normal", raw[305], raw[4096+305])
	}
	r, err := storage.OpenReadOnly(path)
	if err != nil {
		t.Fatalf("read-only open after the enrollment: %v", err)
	}
	got, rerr := r.Read(3)
	_ = r.Close()
	if rerr != nil || !bytes.Equal(got, bytes.Repeat([]byte{0x5c}, 4096)) {
		t.Fatalf("read-only LBA 3 after the enrollment: %v; want v1.1.4's 0x5c", rerr)
	}
	s, err := storage.OpenWALStoreWithOptions(path, storage.WALStoreOptions{FaultMarkerDir: markers})
	if err != nil {
		t.Fatalf("open after the enrollment: %v", err)
	}
	defer s.Close()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Read(3); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{0x5c}, 4096)) {
		t.Fatalf("LBA 3 after the enrollment: %v; want v1.1.4's 0x5c", err)
	}
}

// An enrolled store whose older slot is a valid PREPARED slot without the
// cell bit is an interrupted enrollment, not an enrolled one: the command
// completes it (or refuses unchanged), never "already enrolled".
func TestOpsWALEnrollDoesNotReportPreparedPeerAsAlreadyEnrolled(t *testing.T) {
	path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
	if code, out, errb := runEnroll(t, path, markers, locks); code != ops.VolumeStatusExitOK || !strings.HasPrefix(out, "enrolled: ") {
		t.Fatalf("setup enroll: exit %d %q %q", code, out, errb)
	}
	older := olderSlot(t, path)
	patchSlot(t, path, older, func(b []byte) {
		b[305] = 1                                     // MigrationPrepared
		binary.LittleEndian.PutUint64(b[72:], 1)       // a prepared slot's slot generation
		b[272] = 0                                     // BaseNone
		cs := binary.LittleEndian.Uint16(b[306:]) &^ 2 // no cell bit
		binary.LittleEndian.PutUint16(b[306:], cs)
	})
	// What the serving open does with this image is recorded, not judged
	// here: today it selects the fenced normal slot and opens.
	if s, err := storage.OpenWALStoreWithOptions(path, storage.WALStoreOptions{FaultMarkerDir: markers}); err == nil {
		_ = s.Close()
		t.Logf("the serving open accepts the prepared-peer image")
	} else {
		t.Logf("the serving open refuses the prepared-peer image: %v", err)
	}
	before := storeBytes(t, path)
	code, out, errb := runEnroll(t, path, markers, locks)
	switch {
	case strings.HasPrefix(out, "already enrolled: "):
		t.Fatalf("the prepared-peer image reported %q (exit %d): an incomplete enrollment is not a no-op", out, code)
	case code == ops.VolumeStatusExitOK && strings.HasPrefix(out, "enrolled: "):
		enrollCompletedAndServes(t, path, markers)
	case code == ops.VolumeStatusExitUnhealthy && strings.HasPrefix(out, "refused: "):
		if !bytes.Equal(before, storeBytes(t, path)) {
			t.Fatal("the refusal changed the store")
		}
	default:
		t.Fatalf("exit %d, stdout %q, stderr %q; want a completion ('enrolled: ') or an unchanged refusal", code, out, errb)
	}
}

// The second slot written and its intent not yet retired (an interrupted
// enrollment in an earlier boot): after a fresh boot the command completes it,
// or refuses unchanged, never "already enrolled". A healthy retired pair is
// still the byte-identical no-op.
func TestOpsWALEnrollDoesNotReportPendingCellAsAlreadyEnrolled(t *testing.T) {
	const bootA, bootB = "aaaaaaaa-0000-4000-8000-00000000000a", "bbbbbbbb-0000-4000-8000-00000000000b"
	boot := bootA
	faultseam.BootID = func() (string, error) { return boot, nil }
	t.Cleanup(func() { faultseam.BootID = nil })
	path, markers, locks := v114StoreForEnroll(t), t.TempDir(), t.TempDir()
	faultseam.EnrollStep = func(step string) error {
		if step == "slot-2-written" {
			return errors.New("injected: the host dies before the second intent is retired")
		}
		return nil
	}
	code, out, errb := runEnroll(t, path, markers, locks)
	faultseam.EnrollStep = nil
	if code != 3 {
		t.Fatalf("setup: the interrupted enroll: exit %d %q %q; want 3", code, out, errb)
	}
	if st := slotChunkStates(t, path); st[0]&2 == 0 || st[1]&2 == 0 {
		t.Fatalf("setup: the slots' chunk-state is %v; want a fenced pair", st)
	}
	pending := cellPage(t, path)
	boot = bootB // a fresh boot
	before := storeBytes(t, path)
	code, out, errb = runEnroll(t, path, markers, locks)
	switch {
	case strings.HasPrefix(out, "already enrolled: "):
		t.Fatalf("a pending cell reported %q (exit %d): an interrupted enrollment is not a no-op", out, code)
	case code == ops.VolumeStatusExitOK && strings.HasPrefix(out, "enrolled: "):
		if bytes.Equal(pending, cellPage(t, path)) {
			t.Fatal("'enrolled' with the cell still pending")
		}
		enrollCompletedAndServes(t, path, markers)
	case code == ops.VolumeStatusExitUnhealthy && strings.HasPrefix(out, "refused: "):
		if !bytes.Equal(before, storeBytes(t, path)) {
			t.Fatal("the refusal changed the store")
		}
	default:
		t.Fatalf("exit %d, stdout %q, stderr %q; want a completion ('enrolled: ') or an unchanged refusal", code, out, errb)
	}
	// Now healthy and retired: the next run is the byte-identical no-op.
	healthy := storeBytes(t, path)
	if code, out, errb := runEnroll(t, path, markers, locks); code != ops.VolumeStatusExitOK || !strings.HasPrefix(out, "already enrolled: ") {
		if strings.HasPrefix(out, "refused: ") {
			return // the refusal branch above: nothing completed, nothing to no-op
		}
		t.Fatalf("the healthy pair: exit %d %q %q; want 0 and 'already enrolled: '", code, out, errb)
	}
	if !bytes.Equal(healthy, storeBytes(t, path)) {
		t.Fatal("the no-op changed the store")
	}
}
