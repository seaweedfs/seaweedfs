package storage

// The upgrade gate: a store created by the v1.1.4 release (testdata/
// upgrade_v114, real v1.1.4 bytes) opens with this build, normally and
// read-only, and serves what v1.1.4 wrote. A patch release must not make an
// existing volume unopenable.

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
)

type sparseFile struct {
	Size   int64   `json:"size"`
	Pages  []int64 `json:"pages"`
	SHA256 string  `json:"sha256"`
}

// v114StoreForTest rebuilds the v1.1.4 store's files in a temporary directory
// and returns the store path.
func v114StoreForTest(t *testing.T) string {
	t.Helper()
	const dir = "testdata/upgrade_v114"
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var man map[string]sparseFile
	if err := json.Unmarshal(raw, &man); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "v1.bin")
	for name, target := range map[string]string{"store": path, "chunkmap": path + ".chunkmap"} {
		sf, ok := man[name]
		if !ok {
			t.Fatalf("manifest has no %s", name)
		}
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
		if len(pages) != len(sf.Pages)*4096 {
			t.Fatalf("%s: %d page bytes for %d pages", name, len(pages), len(sf.Pages))
		}
		img := make([]byte, sf.Size)
		for i, off := range sf.Pages {
			copy(img[off:off+4096], pages[i*4096:(i+1)*4096])
		}
		if sum := sha256.Sum256(img); hex.EncodeToString(sum[:]) != sf.SHA256 {
			t.Fatalf("%s: rebuilt image does not match the recorded v1.1.4 file", name)
		}
		if err := os.WriteFile(target, img, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func TestUpgradeAV114StoreOpensAndServesItsData(t *testing.T) {
	want := bytes.Repeat([]byte{0x5c}, 4096)
	t.Run("normal", func(t *testing.T) {
		path := v114StoreForTest(t)
		s, err := OpenWALStore(path)
		if err != nil {
			t.Fatalf("a v1.1.4 store does not open after the upgrade: %v", err)
		}
		defer s.Close()
		if _, err := s.Recover(); err != nil {
			t.Fatalf("recover: %v", err)
		}
		got, err := s.Read(3)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("LBA 3 after the upgrade: %v (first byte %#x); want v1.1.4's 0x5c", err, firstByte(got))
		}
	})
	t.Run("read-only", func(t *testing.T) {
		path := v114StoreForTest(t)
		r, err := OpenReadOnly(path)
		if err != nil {
			t.Fatalf("a v1.1.4 store does not open read-only after the upgrade: %v", err)
		}
		defer r.Close()
		got, err := r.Read(3)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("read-only LBA 3 after the upgrade: %v (first byte %#x); want v1.1.4's 0x5c", err, firstByte(got))
		}
	})
}

func firstByte(b []byte) byte {
	if len(b) == 0 {
		return 0
	}
	return b[0]
}
