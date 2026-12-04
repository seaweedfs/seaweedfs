package storage

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
)

// goldenFixMessage is the failure text of every golden check.
const goldenFixMessage = "the on-disk encoding changed from v1.0.0. Fix it by restoring the encoder, or by the format path (a version bump, and a refusal of the old format first); never by rewriting the fixture"

// goldenWriteRecord is the single-block write record of the v1.0.0 format:
// the batch vector's header fields (LSN 7, DurableLSN 6, cursor 128, the
// barrier nonce) with one block of 0x71 at LBA 3.
func goldenWriteRecord() walEntryV3 {
	e := v3TestBarrier()
	e.Type = walEntryWrite
	e.LBA = 3
	e.Length = v3TestBlockSize
	e.Data = bytes.Repeat([]byte{0x71}, int(v3TestBlockSize))
	return e
}

// TestWriteGoldenV100Write writes write.bin when SW_GOLDEN_WRITE names a
// directory. It is run once, on the v1.0.0 tag checkout; on main it is a
// no-op.
func TestWriteGoldenV100Write(t *testing.T) {
	dir := os.Getenv("SW_GOLDEN_WRITE")
	if dir == "" {
		t.Skip("set SW_GOLDEN_WRITE on the v1.0.0 tag checkout to write the fixture")
	}
	b, err := encodeWALEntryV3(goldenWriteRecord(), v3TestBlockSize, v3TestNumBlocks)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "write.bin"), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// The single-block write record encodes to the v1.0.0 bytes, and the
// scanner's decode of those bytes is the same record (the decode replay
// reads it through).
func TestWALEntryV3_WriteRecordIsTheV100Bytes(t *testing.T) {
	want, err := os.ReadFile("testdata/format_v3/write.bin")
	if err != nil {
		t.Fatal(err)
	}
	e := goldenWriteRecord()
	got, err := encodeWALEntryV3(e, v3TestBlockSize, v3TestNumBlocks)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("write record: %s", goldenFixMessage)
	}
	decoded, err := decodeWALEntryV3(want, v3TestBlockSize, v3TestNumBlocks)
	if err != nil {
		t.Fatalf("write record: decode: %v: %s", err, goldenFixMessage)
	}
	if !reflect.DeepEqual(decoded, e) {
		t.Fatalf("write record: decoded %+v: %s", decoded, goldenFixMessage)
	}
}

// gitBlobHash is git's object id of a file's content.
func gitBlobHash(b []byte) string {
	h := sha1.New()
	fmt.Fprintf(h, "blob %d\x00", len(b))
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

// formatV3AtV100 is every file of testdata/format_v3 as the v1.0.0 tag
// (bef007fd) holds it (git ls-tree), plus write.bin and chunkpresence.txt,
// generated on that tag checkout. A fixture edit fails here, so it cannot hide a format change.
var formatV3AtV100 = map[string]string{
	"README.md": "b035e86b4e4cb477aa7e0f92e355e2e3c23462b8",
	"additional-vectors.json": "c8399b6697ff837cee3139074e77b20aa1e2af3a",
	"barrier.bin": "c28d4e1ad88c88ad004811da8fc605fb5ac26abc",
	"barrier.json": "14fb93c55eba2b08f7578b387c38d9a05c52da58",
	"batch.bin": "6ba0b912316e7e4fa6ba86d09547c12e82d273fd",
	"reference-page.bin": "86e42ad3b9d80e330ca1fbcf35a3bb08445a9ac4",
	"reference-root.bin": "7dbe8217883fde48395c371e9995238a5d9d5c3f",
	"slot/EXPECTED.txt": "4c79c1f2b1c4358036b8061cb1465384b9874b46",
	"slot/gen_slot_vectors.py": "8e2ce8bf304c55e59bfb9b11127201aa77047b30",
	"slot/neg-basestate3.bin": "aeed5ce12a88409ac9422858df494b11694e97bd",
	"slot/neg-coverage.bin": "2608670e6a624835c6ec2843e2193eff680228b6",
	"slot/neg-covered-mismatch.bin": "bfc6c608267b2df9c7b0df77714c51f6b92ee83d",
	"slot/neg-crc.bin": "4a01efe656d0b87752597fc087ff433843d055bd",
	"slot/neg-flags.bin": "3b4ddbb90c6ce6c788271cd7f045a89c82e8da92",
	"slot/neg-gen0.bin": "fe57b5f9c82be63a8b742435d3ed511571d45c40",
	"slot/neg-head.bin": "2df8c031ba9474e2375dc9953c071de7aaaec97c",
	"slot/neg-implv1.bin": "7c5f421af09e2c29e475463bc2300eedfed4977e",
	"slot/neg-installing-zero-id.bin": "b36c5af7275e1a12f3026a775e4ba6a4bec8cb1f",
	"slot/neg-nonce0.bin": "88ec10278c1c1b630428594e831bad47e0cd1435",
	"slot/neg-none-with-id.bin": "d84777ced167347b1a59d5b0a01af18787c91b0a",
	"slot/neg-phase1-gen2.bin": "c85f59a49c30562d80f22a9b8640c89aaa9353c5",
	"slot/neg-phase1-installing.bin": "929cad5799ed82f3aec837d616a21febc39548a1",
	"slot/neg-phase2.bin": "679becc9a81fc07a61d0572823bcb80ec920e63a",
	"slot/neg-reserved-306.bin": "431d25de00ec69a739f58ec97e1bcad2cf878f69",
	"slot/neg-reserved-320.bin": "a58b0a712d496cac2994e98a48731d942ecd975b",
	"slot/neg-reserved-88.bin": "9415239f92f1c503936fffd4e3742c6af79ceef4",
	"slot/neg-walofs.bin": "7065b81d2ffbdabe4305b798b200eb6185d34bf8",
	"slot/neg-wmode2.bin": "2f8f3bb688cdeec791d85099248ce642f8b8bf10",
	"slot/pair-equal-gen-A.bin": "e30403d5531b8c8191968d3b7806c29c4f1dca08",
	"slot/pair-equal-gen-B.bin": "cceffb0c0bd13eb13a9143b86b0e6b40eaa237c3",
	"slot/slot-installing.bin": "b8d748a6bf7e21190fa765d3955291ab7072288e",
	"slot/slot-prepared.bin": "1d97c60a36430d6eee934206d172835b51b52ab0",
	"slot/slot-ref.bin": "de0e54a73d0735d91d648a538386b2e1af1564bd",
	"slot/slot-strict.bin": "2e0e805b91bcb23d74a2f4d07b0518b74751f604",
	"trim.bin": "c662538d82a4b075a295db9d5d3bd34315fd9265",
	"chunkpresence.txt": "d06c82ca8c5d1f4f2fe41b246f62dd25e7606130",
	"write.bin": "1d64f4c41851e7606f45b9846355cf7f3c18fb84",
}

// The format_v3 fixtures are byte-identical to the v1.0.0 tag's.
func TestFormatV3FixturesAreTheV100Files(t *testing.T) {
	entries, err := os.ReadDir("testdata/format_v3")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			sub, err := os.ReadDir(filepath.Join("testdata/format_v3", e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range sub {
				names = append(names, e.Name()+"/"+s.Name())
			}
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for _, name := range names {
		seen[name] = true
		b, err := os.ReadFile(filepath.Join("testdata/format_v3", filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		if filepath.Ext(name) != ".bin" {
			// A text fixture is checked out with the platform's line endings;
			// git hashes it with LF.
			b = bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n"))
		}
		want, ok := formatV3AtV100[name]
		switch {
		case !ok:
			t.Errorf("%s: not a v1.0.0 fixture (a new vector needs generating on the v1.0.0 tag and its hash here)", name)
		case gitBlobHash(b) != want:
			t.Errorf("%s: blob %s, v1.0.0 has %s: %s", name, gitBlobHash(b), want, goldenFixMessage)
		}
	}
	for name := range formatV3AtV100 {
		if !seen[name] {
			t.Errorf("%s: a v1.0.0 fixture is missing", name)
		}
	}
}

// goldenPresence is the .chunkpresence file of a fresh-from-HEAD volume
// whose HEAD names chunks 1, 2 and 5 (absent), with one block of chunk 5
// written locally and flushed (a local block of an absent chunk).
func goldenPresence(t *testing.T) []byte {
	t.Helper()
	src := make([]byte, ctNumBlocks*ctBlockSize)
	for _, lba := range []int{1 * ctChunkBlocks, 2*ctChunkBlocks + 3, 5 * ctChunkBlocks} {
		copy(src[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x30+lba)))
	}
	f := newFakeChunkRemote()
	f.seedHead(t, src, 10, 1)
	s, _ := newChunkTestStore(t)
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(2)
	cfg.FreshFromHead = true
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	if _, err := s.Write(uint32(5*ctChunkBlocks+2), makeBlock(ctBlockSize, 0xc5)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if err := l.persistPresence(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(l.presencePath())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestWriteGoldenV100Presence writes chunkpresence.txt when SW_GOLDEN_WRITE
// names a directory. It is run once, on the v1.0.0 tag checkout; on main it
// is a no-op.
func TestWriteGoldenV100Presence(t *testing.T) {
	dir := os.Getenv("SW_GOLDEN_WRITE")
	if dir == "" {
		t.Skip("set SW_GOLDEN_WRITE on the v1.0.0 tag checkout to write the fixture")
	}
	if err := os.WriteFile(filepath.Join(dir, "chunkpresence.txt"), goldenPresence(t), 0o644); err != nil {
		t.Fatal(err)
	}
}

// The chunk presence file is the v1.0.0 file for the same volume, and
// today's layer loads that file as the absent chunks and local block it
// names.
func TestChunkPresenceIsTheV100File(t *testing.T) {
	v10Only(t) // the v1.0 presence file
	want, err := os.ReadFile("testdata/format_v3/chunkpresence.txt")
	if err != nil {
		t.Fatal(err)
	}
	want = bytes.ReplaceAll(want, []byte("\r\n"), []byte("\n")) // text; git stores it with LF
	if got := goldenPresence(t); !bytes.Equal(got, want) {
		t.Fatalf("chunk presence: %s\n got  %q\n want %q", goldenFixMessage, got, want)
	}
	s, _ := newChunkTestStore(t)
	l := mustAttach(t, s, newFakeChunkRemote(), ctConfig(1)).(*chunkLayerImpl)
	if err := os.WriteFile(l.presencePath(), want, 0o644); err != nil {
		t.Fatal(err)
	}
	l.stMu.Lock()
	l.absent, l.localBlocks = map[uint64]bool{}, map[uint64]bool{}
	l.stMu.Unlock()
	if err := l.loadPresence(); err != nil {
		t.Fatalf("load the v1.0.0 presence file: %v: %s", err, goldenFixMessage)
	}
	l.stMu.Lock()
	absent, local := sortedKeys(l.absent), sortedKeys(l.localBlocks)
	l.stMu.Unlock()
	if !reflect.DeepEqual(absent, []uint64{1, 2, 5}) || !reflect.DeepEqual(local, []uint64{5*ctChunkBlocks + 2}) {
		t.Fatalf("loaded absent %v local %v; want absent [1 2 5] local [%d]: %s", absent, local, 5*ctChunkBlocks+2, goldenFixMessage)
	}
}
