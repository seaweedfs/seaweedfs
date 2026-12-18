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
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/storage"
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
