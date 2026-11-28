package authority

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// The v1.0.0 files of the master's authority store: the durable authority
// lines and the forced-move lost ranges. testdata/golden-v1.0.0 was written
// by goldenAuthority on the v1.0.0 tag checkout (see the README there) and is
// never regenerated on main. A master upgraded first reads these files.

const goldenAuthorityDir = "testdata/golden-v1.0.0"

const goldenFixMessage = "the authority store's file format changed from v1.0.0. Fix it by restoring the store, or by the format path (a version bump, and a refusal of the old format first); never by rewriting the fixture"

var goldenRecords = []DurableRecord{
	{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 2, DataAddr: "10.0.0.1:7001", CtrlAddr: "10.0.0.1:7002", WriteSeq: 7, Incarnation: "inc-1"},
	{VolumeID: "v2", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "10.0.0.2:7001", CtrlAddr: "10.0.0.2:7002", WriteSeq: 1},
}

var goldenRanges = []WorkspaceLostRange{
	{RequestID: "move-1", NewEpoch: 3, OldReplicaID: "r1", OldEpoch: 2, LostAfterLSN: 40, LostUntilNS: 1795800000000000000},
}

// goldenAuthority writes the store's files under dir through its own API.
func goldenAuthority(t *testing.T, dir string) {
	t.Helper()
	s, err := NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range goldenRecords {
		if err := s.Put(r); err != nil {
			t.Fatalf("put %s: %v", r.VolumeID, err)
		}
	}
	if err := s.PutWorkspaceLostRanges("v1", goldenRanges); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestWriteGoldenV100Authority writes the fixtures when SW_GOLDEN_WRITE names
// a directory. It is run once, on the v1.0.0 tag checkout; on main it is a
// no-op.
func TestWriteGoldenV100Authority(t *testing.T) {
	dir := os.Getenv("SW_GOLDEN_WRITE")
	if dir == "" {
		t.Skip("set SW_GOLDEN_WRITE on the v1.0.0 tag checkout to write the fixtures")
	}
	goldenAuthority(t, dir)
}

func goldenAuthorityFiles(t *testing.T, root string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasPrefix(d.Name(), ".") || d.Name() == "README.md" {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		out[filepath.ToSlash(rel)] = bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n"))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// goldenAuthorityAtV100 is each fixture file's git blob hash as written on
// the v1.0.0 tag checkout.
var goldenAuthorityAtV100 = map[string]string{
	"v1.lostrange.json": "cb4200c2742a7c784d4eb2d1beed61a212053608",
	"v1.v3auth.json": "88642d0ed99d19635e1ff3d2bd2082ecc319643e",
	"v2.v3auth.json": "fb7a6a3cd8d2c81c955fc130566f6ae93c677c91",
}

func TestAuthorityGoldenFilesAreTheV100Files(t *testing.T) {
	files := goldenAuthorityFiles(t, goldenAuthorityDir)
	for name, b := range files {
		want, ok := goldenAuthorityAtV100[name]
		h := sha1.New()
		fmt.Fprintf(h, "blob %d\x00", len(b))
		h.Write(b)
		switch got := hex.EncodeToString(h.Sum(nil)); {
		case !ok:
			t.Errorf("%s: not a v1.0.0 fixture", name)
		case got != want:
			t.Errorf("%s: blob %s, written on v1.0.0 as %s: %s", name, got, want, goldenFixMessage)
		}
	}
	for name := range goldenAuthorityAtV100 {
		if _, ok := files[name]; !ok {
			t.Errorf("%s: a v1.0.0 fixture is missing", name)
		}
	}
}

// Today's store writes the v1.0.0 files for the same records.
func TestAuthorityStoreWritesTheV100Files(t *testing.T) {
	dir := t.TempDir()
	goldenAuthority(t, dir)
	got, want := goldenAuthorityFiles(t, dir), goldenAuthorityFiles(t, goldenAuthorityDir)
	var names []string
	for n := range want {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if !bytes.Equal(got[n], want[n]) {
			t.Errorf("%s: %s\n got  %s\n want %s", n, goldenFixMessage, got[n], want[n])
		}
	}
	for n := range got {
		if _, ok := want[n]; !ok {
			t.Errorf("%s: written today, not in v1.0.0: %s", n, goldenFixMessage)
		}
	}
}

// Today's store loads the v1.0.0 files as the same records and lost ranges:
// the upgrade path of a master upgraded first.
func TestAuthorityStoreReadsTheV100Files(t *testing.T) {
	dir := t.TempDir()
	for name, b := range goldenAuthorityFiles(t, goldenAuthorityDir) {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s, err := NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	recs, skips, err := s.LoadWithSkips()
	if err != nil || len(skips) != 0 {
		t.Fatalf("load the v1.0.0 authority records: %v, skipped %v: %s", err, skips, goldenFixMessage)
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].VolumeID < recs[j].VolumeID })
	if !reflect.DeepEqual(recs, goldenRecords) {
		t.Fatalf("records: got %+v, want %+v: %s", recs, goldenRecords, goldenFixMessage)
	}
	ranges, skipped, err := s.LoadWorkspaceLostRanges()
	if err != nil || len(skipped) != 0 {
		t.Fatalf("load the v1.0.0 lost ranges: %v, skipped %v: %s", err, skipped, goldenFixMessage)
	}
	if !reflect.DeepEqual(ranges["v1"], goldenRanges) {
		t.Fatalf("lost ranges of v1: got %+v, want %+v: %s", ranges["v1"], goldenRanges, goldenFixMessage)
	}
}
