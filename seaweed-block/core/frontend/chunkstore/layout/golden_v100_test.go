package layout

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

// The v1.0.0 layout encodings: HEAD (in each state it is written in),
// VOLUME, segment and root, from fixed inputs. The fixtures in
// testdata/golden-v1.0.0 were written by this generator on the v1.0.0 tag
// checkout (see the README there) and are never regenerated on main.

const goldenDir = "testdata/golden-v1.0.0"

// goldenFixMessage is the failure text of every golden check.
const goldenFixMessage = "the on-disk encoding changed from v1.0.0. Fix it by restoring the encoder, or by the format path (a version bump, and a refusal of the old format first); never by rewriting the fixture"

func goldenID(b byte) VolumeID {
	var id VolumeID
	for i := range id {
		id[i] = b + byte(i)
	}
	return id
}

// goldenLayout builds every fixture from fixed inputs.
func goldenLayout(t *testing.T) map[string][]byte {
	t.Helper()
	src, tgt := goldenID(0x10), goldenID(0x40)
	out := map[string][]byte{}
	put := func(name string, b []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		out[name] = b
	}
	ch1 := NameChunk(1, bytes.Repeat([]byte{0x5a}, 4096))
	ch7 := NameChunk(7, bytes.Repeat([]byte{0xa7}, 4096))
	manifest := map[uint64]Ref{
		1: {Owner: "src", OwnerID: src, Chunk: ch1},
		7: {Owner: "src", OwnerID: src, Chunk: ch7},
	}
	root, segs, err := Build(manifest)
	if err != nil {
		t.Fatal(err)
	}
	rn, rb, err := NameRoot(root)
	put("root.bin", rb, err)
	names := make([]SegName, 0, len(segs))
	for n := range segs {
		names = append(names, n)
	}
	sort.Slice(names, func(a, b int) bool { return names[a].Shard < names[b].Shard })
	for i, n := range names {
		out["segment-"+string(rune('0'+i))+".bin"] = segs[n]
	}
	vol, err := (Volume{ID: src, Name: "src", Format: VolumeFormat, Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}}).Encode()
	put("volume.bin", vol, err)

	unclaimed, err := Unclaimed(src, nil).Encode()
	put("head-unclaimed.bin", unclaimed, err)
	live := Head{
		VolumeID: src, Epoch: 3, Holder: "node-a/r1", ClaimID: "claim-1",
		Activity: Activity{Kind: ActIdle}, Current: &rn, Position: 42, State: StateLive,
		Snapshots: map[string]Snapshot{
			"daily": {Root: rn, Position: 40, Meta: SnapshotMeta{CreatedNs: 1795800000000000000, Class: ClassScheduled, Labels: map[string]string{"k": "v"}},
				Dependents: []Dependent{{Target: "tgt", TargetID: tgt, Root: rn}}},
			"keep": {Root: rn, Position: 41, Meta: SnapshotMeta{CreatedNs: 1795800001000000000, Class: ClassPinned, ExpiresNs: 1795900000000000000}},
		},
	}
	b, err := live.Encode()
	put("head-live-snapshots.bin", b, err)
	snap := live
	snap.Activity = Activity{Kind: ActSnap, Session: "s-0001"}
	b, err = snap.Encode()
	put("head-snap-session.bin", b, err)
	clean := live
	clean.Activity = Activity{Kind: ActClean, Session: "c-0001"}
	b, err = clean.Encode()
	put("head-clean-session.bin", b, err)
	detached := live
	detached.State = StateDetached
	b, err = detached.Encode()
	put("head-detached.bin", b, err)
	deleting := live
	deleting.Snapshots = nil
	deleting.State = StateDeleting
	b, err = deleting.Encode()
	put("head-deleting.bin", b, err)
	tomb := Head{VolumeID: tgt, Activity: Activity{Kind: ActIdle}, State: StateDeleted}
	b, err = tomb.Encode()
	put("head-tombstone.bin", b, err)
	return out
}

// TestWriteGoldenV100 writes the fixtures when SW_GOLDEN_WRITE names a
// directory. It is run once, on the v1.0.0 tag checkout; on main it is a
// no-op.
func TestWriteGoldenV100(t *testing.T) {
	dir := os.Getenv("SW_GOLDEN_WRITE")
	if dir == "" {
		t.Skip("set SW_GOLDEN_WRITE on the v1.0.0 tag checkout to write the fixtures")
	}
	for name, b := range goldenLayout(t) {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func readGolden(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(goldenDir, name))
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return b
}

// Today's encoders produce the v1.0.0 bytes from the same inputs, and the
// fixture set is exactly the generator's.
func TestLayoutEncodingsAreTheV100Bytes(t *testing.T) {
	got := goldenLayout(t)
	entries, err := os.ReadDir(goldenDir)
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]bool{}
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".bin" {
			files[e.Name()] = true
		}
	}
	for name := range got {
		if !files[name] {
			t.Errorf("%s: no v1.0.0 fixture (the generator gained an output; a new kind needs a fixture from the tag)", name)
		}
	}
	for name := range files {
		b, ok := got[name]
		if !ok {
			t.Errorf("%s: a v1.0.0 fixture the generator no longer produces", name)
			continue
		}
		if want := readGolden(t, name); !bytes.Equal(b, want) {
			t.Errorf("%s: %s\n got  %s\n want %s", name, goldenFixMessage, hex.EncodeToString(b), hex.EncodeToString(want))
		}
	}
}

// goldenAtV100 is each fixture's git blob hash as written on the v1.0.0
// tag checkout. A fixture edit fails here, so it cannot hide a format change.
var goldenAtV100 = map[string]string{
	"head-clean-session.bin": "7016a05571254c23794b469e213056c682bb5373",
	"head-deleting.bin": "d790a67071549b07bff1f3dd56c16eda5fa26d57",
	"head-detached.bin": "00e72a4222045c64a4b640f75b89bb4e01a6102f",
	"head-live-snapshots.bin": "c70763ccaf1d363461ed9f4d089305cd4c431ce0",
	"head-snap-session.bin": "1cf9c307780e61fc5c6d5d8638d3d84db318f887",
	"head-tombstone.bin": "b0edd6abf0ab54fa6e73697190bae09b57ea1db5",
	"head-unclaimed.bin": "f519aadbfb53a928bc44b17a2c78a1115fcbb927",
	"root.bin": "690c5464e34b2ec14f7a3675d29bff4fa973822b",
	"segment-0.bin": "d8e126128b9dba2db149b4bb4ccec69f466597a3",
	"volume.bin": "315104ffb82768de219a93ecd4a1ac23597d19d2",
}

// The layout fixtures are the bytes written on the v1.0.0 tag.
func TestLayoutGoldenFixturesAreTheV100Files(t *testing.T) {
	for name, want := range goldenAtV100 {
		b := readGolden(t, name)
		h := sha1.New()
		fmt.Fprintf(h, "blob %d\x00", len(b))
		h.Write(b)
		if got := hex.EncodeToString(h.Sum(nil)); got != want {
			t.Errorf("%s: blob %s, written on v1.0.0 as %s: %s", name, got, want, goldenFixMessage)
		}
	}
}

// Every v1.0.0 fixture decodes, and encodes again to the same bytes.
func TestLayoutV100FixturesRoundTrip(t *testing.T) {
	check := func(name string, again []byte, err error) {
		t.Helper()
		if err != nil {
			t.Errorf("%s: decode/encode: %v: %s", name, err, goldenFixMessage)
			return
		}
		if want := readGolden(t, name); !bytes.Equal(again, want) {
			t.Errorf("%s: decode then encode differs: %s", name, goldenFixMessage)
		}
	}
	for _, c := range []struct {
		name string
		vol  VolumeID
	}{
		{"head-unclaimed.bin", goldenID(0x10)}, {"head-live-snapshots.bin", goldenID(0x10)}, {"head-snap-session.bin", goldenID(0x10)},
		{"head-detached.bin", goldenID(0x10)}, {"head-clean-session.bin", goldenID(0x10)}, {"head-deleting.bin", goldenID(0x10)}, {"head-tombstone.bin", goldenID(0x40)},
	} {
		h, err := DecodeHead(readGolden(t, c.name), 5, c.vol)
		if err != nil {
			check(c.name, nil, err)
			continue
		}
		b, err := h.Encode()
		check(c.name, b, err)
	}
	v, err := DecodeVolume(readGolden(t, "volume.bin"))
	if err == nil {
		b, e := v.Encode()
		check("volume.bin", b, e)
	} else {
		check("volume.bin", nil, err)
	}
	r, err := DecodeRoot(readGolden(t, "root.bin"))
	if err == nil {
		b, e := r.Encode()
		check("root.bin", b, e)
	} else {
		check("root.bin", nil, err)
	}
	for _, name := range []string{"segment-0.bin"} {
		s, err := DecodeSegment(readGolden(t, name))
		if err == nil {
			b, e := s.Encode()
			check(name, b, e)
		} else {
			check(name, nil, err)
		}
	}
}

// A v1.0.0 holder stopped mid-cleaning leaves its clean session open in
// HEAD. Today's Start over those bytes ends it: the same root restarting
// (its claim) ends the cleaning; a new claim (a move) claims an idle HEAD.
func TestStartOverAV100CleaningHead(t *testing.T) {
	g := Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
	for _, tc := range []struct {
		name  string
		line  HolderID
		local LocalRoot
	}{
		{"same root restarts", HolderID{Epoch: 3, Holder: "node-a/r1"}, LocalRoot{Geometry: g, ClaimID: "claim-1", Position: 42}},
		{"a new claim", HolderID{Epoch: 4, Holder: "node-b/r1"}, LocalRoot{Geometry: g, ClaimID: "claim-2", Fresh: true, CanStartFrom: anyStart}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := DecodeHead(readGolden(t, "head-clean-session.bin"), 9, goldenID(0x10))
			if err != nil {
				t.Fatalf("decode: %v: %s", err, goldenFixMessage)
			}
			if h.Activity.Kind != ActClean {
				t.Fatalf("setup: fixture activity %+v", h.Activity)
			}
			st := &memHead{h: &h}
			got, err := Start(context.Background(), st, &fakeLease{ended: true}, tc.line, tc.local)
			if err != nil {
				t.Fatalf("start over a v1.0.0 cleaning HEAD: %v", err)
			}
			if got.Activity.Kind != ActIdle || st.h.Activity.Kind != ActIdle || st.updates != 1 {
				t.Fatalf("cleaning not ended: returned %+v, stored %+v (%d writes)", got.Activity, st.h.Activity, st.updates)
			}
			if got.ClaimID != tc.local.ClaimID || got.Epoch != tc.line.Epoch {
				t.Fatalf("HEAD after start: epoch %d claim %q; want %d %q", got.Epoch, got.ClaimID, tc.line.Epoch, tc.local.ClaimID)
			}
		})
	}
}
