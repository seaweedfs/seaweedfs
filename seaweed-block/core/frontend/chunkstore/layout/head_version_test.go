package layout

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func u64(v uint64) *uint64 { return &v }

// A v1.1 HEAD (version 1) carries its sizes and an ext object kept as raw
// bytes: it decodes, and encodes back to the same bytes (the canonical
// check holds with ext re-emitted verbatim). A v1.0 HEAD's bytes are
// unchanged: no version field is written when the version is 0.
func TestHeadVersion1RoundTripsWithItsExtVerbatim(t *testing.T) {
	root := RootName{Hash: Sum([]byte("image"))}
	h := idleHead()
	h.Current, h.Position = &root, 9
	h.Version, h.CurrentBytes = HeadVersion1, u64(4096)
	h.Ext = json.RawMessage(`{"later":{"a":1}}`)
	h.Snapshots = map[string]Snapshot{"s1": {Root: root, Gen: 7, Position: 9, ManifestBytes: u64(4096)}}
	b, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(b, []byte(`{"version":1,`)) {
		t.Fatalf("a v1.1 HEAD does not start with its version: %s", b)
	}
	back, err := DecodeHead(b, h.Gen, h.VolumeID)
	if err != nil {
		t.Fatal(err)
	}
	if back.Version != HeadVersion1 || back.CurrentBytes == nil || *back.CurrentBytes != 4096 || string(back.Ext) != string(h.Ext) {
		t.Fatalf("decoded %+v", back)
	}
	if s := back.Snapshots["s1"]; s.ManifestBytes == nil || *s.ManifestBytes != 4096 {
		t.Fatalf("snapshot size lost: %+v", s)
	}
	again, err := back.Encode()
	if err != nil || !bytes.Equal(again, b) {
		t.Fatalf("v1.1 HEAD not canonical after a round trip: %s / %s (%v)", again, b, err)
	}

	v0 := idleHead()
	b0, err := v0.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b0, []byte(`"version"`)) || bytes.Contains(b0, []byte(`"ext"`)) || bytes.Contains(b0, []byte(`bytes"`)) {
		t.Fatalf("a v1.0 HEAD's bytes changed: %s", b0)
	}
}

// Decoding by version: a HEAD of a newer version is refused as newer
// (ErrHeadNewerVersion, which wraps ErrMalformed so every final refusal of
// a malformed HEAD stays final for it, and names a newer binary as the
// cure); a v1.0 HEAD (no version) that
// carries a v1.1 field is malformed; a known version still refuses an
// unknown top-level field (later fields go in ext).
func TestHeadDecodeByVersion(t *testing.T) {
	root := RootName{Hash: Sum([]byte("image"))}
	h := idleHead()
	h.Current, h.Position = &root, 9
	h.Version, h.CurrentBytes = HeadVersion1, u64(10)
	b, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	newer := bytes.Replace(b, []byte(`{"version":1,`), []byte(`{"version":2,`), 1)
	if _, err := DecodeHead(newer, 1, h.VolumeID); !errors.Is(err, ErrHeadNewerVersion) || !errors.Is(err, ErrMalformed) {
		t.Fatalf("a newer HEAD: %v; want ErrHeadNewerVersion, wrapping ErrMalformed", err)
	}
	v0WithSize := bytes.Replace(b, []byte(`{"version":1,`), []byte(`{`), 1)
	if _, err := DecodeHead(v0WithSize, 1, h.VolumeID); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a v1.0 HEAD with a v1.1 field: %v; want ErrMalformed", err)
	}
	unknownTop := bytes.Replace(b, []byte(`{"version":1,`), []byte(`{"version":1,"surprise":1,`), 1)
	if _, err := DecodeHead(unknownTop, 1, h.VolumeID); !errors.Is(err, ErrMalformed) {
		t.Fatalf("an unknown top-level field in a v1.1 HEAD: %v; want ErrMalformed (later fields live in ext)", err)
	}
	if msg := ErrHeadNewerVersion.Error(); !strings.Contains(msg, "written by a newer version: use a newer binary") || strings.Contains(msg, "corrupt") {
		t.Fatal("the newer-version refusal does not say so")
	}
}

// A commit that knows its manifest size writes it as HEAD's CurrentBytes and
// as the size of the snapshot it names, and makes HEAD v1.1. A commit that
// does not know it writes neither and leaves a v1.0 HEAD at v1.0. A replay
// changes nothing.
func TestCommitRecordsTheManifestSize(t *testing.T) {
	root := RootName{Hash: Sum([]byte("image"))}
	open := func() Head {
		h := idleHead()
		h.State = StateLive
		h.Activity = Activity{Kind: ActSnap, Session: "s"}
		return h
	}
	me := HolderID{Holder: "srv-a", Epoch: 3, ClaimID: "k-a"}
	next, changed, err := open().Commit(me, "s", root, 9, "snap", SnapshotMeta{}, StateLive)
	if err != nil || !changed {
		t.Fatal(err)
	}
	sized := next.withManifestBytes("snap", u64(777), true)
	if sized.Version != HeadVersion1 || sized.CurrentBytes == nil || *sized.CurrentBytes != 777 {
		t.Fatalf("sized commit: %+v", sized)
	}
	if s := sized.Snapshots["snap"]; s.ManifestBytes == nil || *s.ManifestBytes != 777 {
		t.Fatalf("the named snapshot's size: %+v", s)
	}
	unsized := next.withManifestBytes("snap", nil, false)
	if unsized.Version != 0 || unsized.CurrentBytes != nil || unsized.Snapshots["snap"].ManifestBytes != nil {
		t.Fatalf("a v1.0 commit, which writes no size: %+v", unsized)
	}
	// A v1.1 commit that does not know the size (an upgraded volume's first
	// commit by change) is still version 1, with the size unknown.
	unknown := next.withManifestBytes("snap", nil, true)
	if unknown.Version != HeadVersion1 || unknown.CurrentBytes != nil || unknown.Snapshots["snap"].ManifestBytes != nil {
		t.Fatalf("a v1.1 commit without a size: %+v", unknown)
	}
	// A v1.0 HEAD never carries a v1.1 size: Encode refuses one.
	bad := unsized.clone()
	bad.CurrentBytes = u64(5)
	if _, err := bad.Encode(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a version-0 HEAD with a manifest size encoded: %v", err)
	}
	badSnap := unsized.clone()
	sn := badSnap.Snapshots["snap"]
	sn.ManifestBytes = u64(5)
	badSnap.Snapshots["snap"] = sn
	if _, err := badSnap.Encode(); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a version-0 HEAD with a snapshot size encoded: %v", err)
	}
	// Written once: a later size never rewrites a snapshot's.
	again := sized.withManifestBytes("snap", u64(999), true)
	if s := again.Snapshots["snap"]; *s.ManifestBytes != 777 {
		t.Fatalf("a snapshot's size was rewritten: %d", *s.ManifestBytes)
	}
}

// Ext is a JSON object in its canonical bytes, so it round-trips byte for
// byte: a HEAD whose ext is not an object, or not canonical (spacing, an
// unescaped character Encode would escape), is refused on decode and on
// encode, never rewritten into other bytes.
func TestHeadExtIsACanonicalObject(t *testing.T) {
	root := RootName{Hash: Sum([]byte("image"))}
	h := idleHead()
	h.Current, h.Position = &root, 9
	h.Version, h.Ext = HeadVersion1, json.RawMessage(`{"a":1}`)
	b, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	for name, ext := range map[string]string{
		"an array":    `[1]`,
		"a string":    `"x"`,
		"spaced":      `{ "a":1}`,
		"not escaped": `{"a":"<"}`,
	} {
		bad := bytes.Replace(b, []byte(`"ext":{"a":1}`), []byte(`"ext":`+ext), 1)
		if _, err := DecodeHead(bad, 1, h.VolumeID); !errors.Is(err, ErrMalformed) {
			t.Fatalf("decode, ext %s: %v; want ErrMalformed", name, err)
		}
		e := h
		e.Ext = json.RawMessage(ext)
		if _, err := e.Encode(); !errors.Is(err, ErrMalformed) {
			t.Fatalf("encode, ext %s: %v; want ErrMalformed", name, err)
		}
	}
}

// Head's own JSON (status and CLI output, not the HEAD codec) round-trips
// to a HEAD that still encodes: a v1.0 HEAD has no ext there, never the
// bytes null, and a v1.1 HEAD keeps its ext.
func TestHeadJSONRoundTripKeepsTheExt(t *testing.T) {
	root := RootName{Hash: Sum([]byte("image"))}
	v1 := idleHead()
	v1.Current, v1.Position = &root, 9
	v1.Version, v1.CurrentBytes, v1.Ext = HeadVersion1, u64(10), json.RawMessage(`{"a":1}`)
	for name, h := range map[string]Head{"v1.0": idleHead(), "v1.1": v1} {
		raw, err := json.Marshal(h)
		if err != nil {
			t.Fatal(err)
		}
		var back Head
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		want, err := h.Encode()
		if err != nil {
			t.Fatal(err)
		}
		got, err := back.Encode()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: Head JSON %s encodes to %s, %v; want %s", name, raw, got, err, want)
		}
	}
}
