package master

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The v1.0.0 store-attestation file of the master. testdata/golden-v1.0.0
// was written by goldenAttestations on the v1.0.0 tag checkout (see the
// README there) and is never regenerated on main. A master upgraded first
// reads it.

const goldenAttestationDir = "testdata/golden-v1.0.0"

const goldenAttestationFix = "the store-attestation file format changed from v1.0.0. Fix it by restoring the store, or by the format path (a version bump, and a refusal of the old format first); never by rewriting the fixture"

// goldenAttestationAtV100 is store-attestations.json's git blob hash as
// written on the v1.0.0 tag checkout.
const goldenAttestationAtV100 = "b151a79ebf529518e4d86542204c6df99e7c64b5"

// goldenAttestations writes the file under dir through the store's own
// steps: a volume opened for two replicas and its first ready noted, then
// an attestation of both replicas' stores.
func goldenAttestations(t *testing.T, dir string) {
	t.Helper()
	s, err := loadStoreAttestations(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.open("v1", []string{"r1", "r2"}); err != nil {
		t.Fatal(err)
	}
	if err := s.record(attestation("v1", "r1", 3, map[string]storage.StoreID{"r1": storeID(0x11), "r2": storeID(0x22)})); err != nil {
		t.Fatal(err)
	}
	if err := s.record(attestation("v2", "r1", 1, map[string]storage.StoreID{"r1": storeID(0x33)})); err != nil {
		t.Fatal(err)
	}
}

// TestWriteGoldenV100Attestations writes the fixture when SW_GOLDEN_WRITE
// names a directory. It is run once, on the v1.0.0 tag checkout; on main it
// is a no-op.
func TestWriteGoldenV100Attestations(t *testing.T) {
	dir := os.Getenv("SW_GOLDEN_WRITE")
	if dir == "" {
		t.Skip("set SW_GOLDEN_WRITE on the v1.0.0 tag checkout to write the fixture")
	}
	goldenAttestations(t, dir)
}

func readGoldenAttestations(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(goldenAttestationDir, storeAttestationFile))
	if err != nil {
		t.Fatal(err)
	}
	return bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n")) // text; git stores it with LF
}

func TestAttestationGoldenFileIsTheV100File(t *testing.T) {
	b := readGoldenAttestations(t)
	h := sha1.New()
	fmt.Fprintf(h, "blob %d\x00", len(b))
	h.Write(b)
	if got := hex.EncodeToString(h.Sum(nil)); got != goldenAttestationAtV100 {
		t.Fatalf("%s: blob %s, written on v1.0.0 as %s: %s", storeAttestationFile, got, goldenAttestationAtV100, goldenAttestationFix)
	}
}

// Today's store writes the v1.0.0 file for the same steps.
func TestAttestationsWriteTheV100File(t *testing.T) {
	dir := t.TempDir()
	goldenAttestations(t, dir)
	got, err := os.ReadFile(filepath.Join(dir, storeAttestationFile))
	if err != nil {
		t.Fatal(err)
	}
	if want := readGoldenAttestations(t); !bytes.Equal(got, want) {
		t.Fatalf("%s\n got  %s\n want %s", goldenAttestationFix, got, want)
	}
}

// Today's store loads the v1.0.0 file as the same attested stores: the
// upgrade path of a master upgraded first.
func TestAttestationsReadTheV100File(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), readGoldenAttestations(t), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := loadStoreAttestations(dir)
	if err != nil {
		t.Fatalf("load the v1.0.0 attestations: %v: %s", err, goldenAttestationFix)
	}
	for _, c := range []struct {
		vol, replica string
		want         storage.StoreID
	}{{"v1", "r1", storeID(0x11)}, {"v1", "r2", storeID(0x22)}, {"v2", "r1", storeID(0x33)}} {
		if got, ok := s.lookup(c.vol, c.replica); !ok || got != c.want {
			t.Errorf("%s/%s: store %x found=%t, want %x: %s", c.vol, c.replica, got, ok, c.want, goldenAttestationFix)
		}
	}
}
