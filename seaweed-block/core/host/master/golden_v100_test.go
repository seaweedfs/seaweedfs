package master

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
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

// Until the format finalize (level 0) today's store writes the v1.0.0 file
// itself, byte for byte. The finalize writes this version's envelope around
// the same volumes, {"format":2,"format_level":1,"volumes":<the v1.0.0
// bytes>}: the one change since v1.0.0, by the format path, and a v1.0.x
// master refuses it at start (TestAV100MasterRefusesTheAttestationEnvelope).
func TestAttestationsWriteTheV100FileUntilTheFinalize(t *testing.T) {
	dir := t.TempDir()
	goldenAttestations(t, dir)
	got, err := os.ReadFile(filepath.Join(dir, storeAttestationFile))
	if err != nil {
		t.Fatal(err)
	}
	if want := readGoldenAttestations(t); !bytes.Equal(got, want) {
		t.Fatalf("level 0: %s\n got  %s\n want %s", goldenAttestationFix, got, want)
	}
	s, err := loadStoreAttestations(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.finalize(); err != nil {
		t.Fatal(err)
	}
	got, err = os.ReadFile(filepath.Join(dir, storeAttestationFile))
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte(`{"format":2,"format_level":1,"volumes":`), readGoldenAttestations(t)...), '}')
	if !bytes.Equal(got, want) {
		t.Fatalf("after the finalize: %s\n got  %s\n want %s", goldenAttestationFix, got, want)
	}
}

// A v1.0.x master decodes store-attestations.json as a bare map of volume
// records (json.Unmarshal into map[string]attestedStores, its
// loadStoreAttestations), and its New returns that error before it listens
// or publishes. Until the finalize the file is that map, so a v1.0.x master
// starts (going back works); the finalize's envelope fails that decode.
// Today's master reads both forms, and a start (ensureEnvelope) leaves a
// v1.0.x store in its form.
func TestAV100MasterRefusesTheAttestationEnvelope(t *testing.T) {
	dir := t.TempDir()
	goldenAttestations(t, dir)
	b, err := os.ReadFile(filepath.Join(dir, storeAttestationFile))
	if err != nil {
		t.Fatal(err)
	}
	var v100 map[string]attestedStores // v1.0.x's decode, verbatim
	if err := json.Unmarshal(b, &v100); err != nil {
		t.Fatalf("level 0: a v1.0.x master's decode refused the file written now: %v", err)
	}
	s, err := loadStoreAttestations(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ensureEnvelope(); err != nil {
		t.Fatal(err)
	}
	if after, _ := os.ReadFile(filepath.Join(dir, storeAttestationFile)); !bytes.Equal(after, b) {
		t.Fatalf("a level-0 start rewrote the v1.0.x file: %s", after)
	}
	if _, err := s.finalize(); err != nil {
		t.Fatal(err)
	}
	b, err = os.ReadFile(filepath.Join(dir, storeAttestationFile))
	if err != nil {
		t.Fatal(err)
	}
	v100 = nil
	if err := json.Unmarshal(b, &v100); err == nil {
		t.Fatalf("after the finalize, a v1.0.x master's decode accepted the file: %v", v100)
	}
	if bad := readAttestations(dir); len(bad) != 0 {
		t.Fatalf("today's master does not read its own envelope: %v", bad)
	}
	// An envelope of a later format is refused by this master too.
	if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), []byte(`{"format":3,"volumes":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadStoreAttestations(dir); err == nil {
		t.Fatal("this master accepted attestation format 3")
	}
}

// wantAttestations is the v1.0.0 file's content, written out independently
// of the store: every volume's primary, epoch, stores and initial replicas.
var wantAttestations = map[string]attestedStores{
	"v1": {Primary: "r1", Epoch: 3, Stores: map[string]string{"r1": "11111111111111111111111111111111", "r2": "22222222222222222222222222222222"}, Initial: []string{"r1", "r2"}},
	"v2": {Primary: "r1", Epoch: 1, Stores: map[string]string{"r1": "33333333333333333333333333333333"}},
}

// readAttestations loads dir and returns how the loaded attestations differ
// from the v1.0.0 ones, and whether the stores are found by replica.
func readAttestations(dir string) []string {
	s, err := loadStoreAttestations(dir)
	if err != nil {
		return []string{"load: " + err.Error()}
	}
	var bad []string
	s.mu.Lock()
	got := map[string]attestedStores{}
	for k, v := range s.vols {
		got[k] = v
	}
	s.mu.Unlock()
	if !reflect.DeepEqual(got, wantAttestations) {
		bad = append(bad, fmt.Sprintf("attestations: got %+v, want %+v", got, wantAttestations))
	}
	for _, c := range []struct {
		vol, replica string
		want         storage.StoreID
	}{{"v1", "r1", storeID(0x11)}, {"v1", "r2", storeID(0x22)}, {"v2", "r1", storeID(0x33)}} {
		if id, ok := s.lookup(c.vol, c.replica); !ok || id != c.want {
			bad = append(bad, fmt.Sprintf("%s/%s: store %x found=%t, want %x", c.vol, c.replica, id, ok, c.want))
		}
	}
	return bad
}

// Today's store loads the v1.0.0 file as the same attestations, complete:
// the upgrade path of a master upgraded first.
func TestAttestationsReadTheV100File(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), readGoldenAttestations(t), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, b := range readAttestations(dir) {
		t.Errorf("%s: %s", b, goldenAttestationFix)
	}
}

// Controls: the read check sees a dropped initial set and a reset epoch.
func TestAttestationReadCheckSeesLostState(t *testing.T) {
	for _, c := range []struct{ name, from, to string }{
		{"v1's initial replicas", `,"initial":["r1","r2"]`, ``},
		{"v1's epoch", `"epoch":3`, `"epoch":0`},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := readGoldenAttestations(t)
			m := bytes.Replace(b, []byte(c.from), []byte(c.to), 1)
			if bytes.Equal(m, b) {
				t.Fatalf("setup: %q not in the fixture", c.from)
			}
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), m, 0o644); err != nil {
				t.Fatal(err)
			}
			if len(readAttestations(dir)) == 0 {
				t.Fatalf("losing %s passes the read check", c.name)
			}
		})
	}
}

// The envelope's volumes are an explicit object: a missing or null one is
// refused (never read as no attestations), {} is no volumes. A v1.0.x file
// whose volumes are named "format" or "volumes" is still read as the bare
// map it is.
func TestAttestationEnvelopeNeedsItsVolumesObject(t *testing.T) {
	load := func(body string) (*storeAttestations, error) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return loadStoreAttestations(dir)
	}
	for _, body := range []string{`{"format":2}`, `{"format":2,"volumes":null}`, `{"format":2, "volumes" : null }`, `{"format":2,"volumes":[]}`, `{"format":2,"volumes":"x"}`, `{"format":2,"volumes":{},"Volumes":null}`} {
		if _, err := load(body); err == nil {
			t.Errorf("%s was read (as no attestations)", body)
		}
	}
	if s, err := load(`{"format":2,"volumes":{}}`); err != nil || len(s.vols) != 0 || !s.enveloped {
		t.Errorf("an empty volumes object: %v %+v", err, s)
	}
	s, err := load(`{"format":{"primary":"r1","epoch":2,"stores":{}},"volumes":{"primary":"r2","epoch":3,"stores":{}}}`)
	if err != nil || s.enveloped || s.vols["format"].Primary != "r1" || s.vols["volumes"].Primary != "r2" {
		t.Errorf("a v1.0.x file with volumes named format and volumes: %v %+v", err, s)
	}
}

// The finalize's envelope write fails when its directory fsync fails, and
// an envelope already on disk is fsynced again (file and directory) on every
// start: a finalize (or start) that renamed it in and then failed its
// directory fsync must not leave the next start serving on an envelope that
// may not survive a crash.
func TestAttestationEnvelopeIsSyncedAtEveryStart(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), readGoldenAttestations(t), 0o644); err != nil {
		t.Fatal(err)
	}
	saved := syncAttestationDir
	t.Cleanup(func() { syncAttestationDir = saved })
	syncs := 0
	syncAttestationDir = func(string) error { syncs++; return errors.New("injected directory fsync failure") }
	s, err := loadStoreAttestations(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.finalize(); err == nil || s.level() != 1 {
		t.Fatalf("a failed directory fsync keeps the possibly-written envelope selected until fail-stop: err=%v level=%d", err, s.level())
	}
	// The process restarts: the envelope is on disk (the rename happened).
	s, err = loadStoreAttestations(dir)
	if err != nil || !s.enveloped {
		t.Fatalf("restart: %v enveloped=%v", err, s != nil && s.enveloped)
	}
	syncs = 0
	if err := s.ensureEnvelope(); err == nil || syncs != 1 {
		t.Fatalf("restart with the directory fsync still failing: err=%v, %d directory fsyncs (want an error after one)", err, syncs)
	}
	syncAttestationDir = func(string) error { syncs++; return nil }
	syncs = 0
	if err := s.ensureEnvelope(); err != nil || syncs != 1 {
		t.Fatalf("restart: err=%v, %d directory fsyncs, want one before serving", err, syncs)
	}
}

// The envelope round-trips: loading a written envelope and writing it again
// gives the same bytes.
func TestAttestationEnvelopeRoundTrips(t *testing.T) {
	dir := t.TempDir()
	goldenAttestations(t, dir)
	s, err := loadStoreAttestations(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.finalize(); err != nil {
		t.Fatal(err)
	}
	first, err := os.ReadFile(filepath.Join(dir, storeAttestationFile))
	if err != nil {
		t.Fatal(err)
	}
	s, err = loadStoreAttestations(dir)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	err = s.persist(s.vols)
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	again, err := os.ReadFile(filepath.Join(dir, storeAttestationFile))
	if err != nil || !bytes.Equal(first, again) {
		t.Fatalf("round trip changed the envelope (%v): %s / %s", err, first, again)
	}
}

// master.New at level 1 refuses to serve when the attestation envelope
// cannot be made durable: it returns the error before it listens.
func TestMasterNewRefusesWhenTheEnvelopeIsNotDurable(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), []byte(`{"format":2,"format_level":1,"volumes":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	saved := syncAttestationDir
	t.Cleanup(func() { syncAttestationDir = saved })
	syncAttestationDir = func(string) error { return errors.New("injected directory fsync failure") }
	h, err := New(Config{AuthorityStoreDir: dir, Listen: "127.0.0.1:0"})
	if err == nil {
		h.Start()
		closeTestMaster(t, h)
		t.Fatal("master.New served with a failed attestation envelope fsync")
	}
	if !strings.Contains(err.Error(), "injected directory fsync failure") {
		t.Fatalf("master.New failed for another reason: %v", err)
	}
}

// A v1.0.x file that is null holds no attestations (as v1.0.x read it); a
// level-0 start leaves it as it is, and the finalize writes an envelope
// with an explicit {} that the next start reads.
func TestAV100NullAttestationFileMigrates(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), []byte("null"), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := loadStoreAttestations(dir)
	if err != nil || len(s.vols) != 0 {
		t.Fatalf("a null v1.0.x file: %v %+v", err, s)
	}
	if err := s.ensureEnvelope(); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, storeAttestationFile)); string(b) != "null" {
		t.Fatalf("a level-0 start rewrote the null file: %s", b)
	}
	if _, err := s.finalize(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, storeAttestationFile))
	if err != nil || string(b) != `{"format":2,"format_level":1,"volumes":{}}` {
		t.Fatalf("finalized to %s (%v)", b, err)
	}
	if _, err := loadStoreAttestations(dir); err != nil {
		t.Fatalf("the next start refuses the finalized file: %v", err)
	}
}
