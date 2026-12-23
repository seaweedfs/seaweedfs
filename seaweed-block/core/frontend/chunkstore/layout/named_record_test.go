package layout

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// Item 1 (Block 1.2): a named record lives at NamedRecordDir/<name>, its
// objects under NamedObjectsDir/<full id>; it carries its birth (the geometry
// of its create), which no later write changes. The path is the mark.

var namedGeo = Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}

// namedMemHead is memHead read as a record of NamedRecordDir.
type namedMemHead struct{ *memHead }

func (m namedMemHead) ReadHead(context.Context) (Head, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.h == nil {
		return Head{}, false, nil
	}
	b, err := m.h.Encode()
	if err != nil {
		return Head{}, false, err
	}
	h, _, err := DecodeNamedHead(b, m.h.Gen, nil)
	return h, err == nil, err
}

func namedRecord(t *testing.T, name string) Head {
	t.Helper()
	h, err := NamedBirth(idFor(name), namedGeo)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func encoded(t *testing.T, h Head) []byte {
	t.Helper()
	b, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The record is one plain entry under names/; the objects' directory is
// the full id, one path element, distinct for ids sharing their first 8 hex.
func TestNamedPaths(t *testing.T) {
	if e, err := NamedRecordEntry("vol-a"); err != nil || e != "vol-a" {
		t.Fatalf("record entry: %q %v", e, err)
	}
	for _, bad := range []string{"", ".", "..", "a/b", `a\b`} {
		if _, err := NamedRecordEntry(bad); !errors.Is(err, ErrMalformed) {
			t.Fatalf("record entry %q accepted: %v", bad, err)
		}
	}
	a, _ := ParseVolumeID("0123456789abcdef0123456789abcdef")
	b, _ := ParseVolumeID("01234567ffffffffffffffffffffffff")
	da, err := NamedObjectVolume(a)
	if err != nil {
		t.Fatal(err)
	}
	db, err := NamedObjectVolume(b)
	if err != nil {
		t.Fatal(err)
	}
	if da == db || da != a.String() || len(da) != 32 {
		t.Fatalf("object dirs %q, %q; want each id's full 32 hex, distinct", da, db)
	}
	if _, err := NewReader("/blocks/"+NamedObjectsDir, da, func(context.Context, string) ([]byte, bool, error) { return nil, false, nil }); err != nil {
		t.Fatalf("a Reader refuses the object dir %q: %v", da, err)
	}
	if _, err := NamedObjectVolume(VolumeID{}); !errors.Is(err, ErrMalformed) {
		t.Fatalf("zero id accepted: %v", err)
	}
}

// The path selects the decoder, and each refuses the other's form.
func TestNamedRecordFormBothWays(t *testing.T) {
	named := encoded(t, namedRecord(t, "v"))
	h, id, err := DecodeNamedHead(named, 3, nil)
	if err != nil || id != (NamedIdentity{ID: idFor("v"), Geometry: namedGeo}) || h.Version != HeadVersion1 {
		t.Fatalf("named record: %+v %v (version %d)", id, err, h.Version)
	}
	if g, ok := h.Birth(); !ok || g != namedGeo {
		t.Fatalf("birth %+v %t; want %+v", g, ok, namedGeo)
	}
	if _, err := DecodeHead(named, 3, idFor("v")); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a named record read at an unnamed path: %v; want malformed", err)
	}
	unnamed := Unclaimed(idFor("v"), nil)
	unnamed.Version = HeadVersion1
	if _, _, err := DecodeNamedHead(encoded(t, unnamed), 3, nil); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a record without birth read at names/: %v; want malformed", err)
	}
	v0 := namedRecord(t, "v")
	v0.Version, v0.CurrentBytes = 0, nil // a version-0 record carries no sizes
	if _, _, err := DecodeNamedHead(encoded(t, v0), 3, nil); !errors.Is(err, ErrMalformed) {
		t.Fatalf("a version-0 record read at names/: %v; want malformed", err)
	}
	for _, bad := range []string{
		`{"size_bytes":262144,"block_size":4096,"chunk_bytes":16384,"x":1}`, // unknown field
		`{"block_size":4096,"size_bytes":262144,"chunk_bytes":16384}`,       // not canonical
		`{"size_bytes":1,"block_size":4096,"chunk_bytes":16384}`,            // invalid geometry
	} {
		b := bytes.Replace(named, []byte(`{"size_bytes":262144,"block_size":4096,"chunk_bytes":16384}`), []byte(bad), 1)
		if bytes.Equal(b, named) {
			t.Fatal("fixture: birth not found in the record bytes")
		}
		if _, _, err := DecodeNamedHead(b, 3, nil); !errors.Is(err, ErrMalformed) {
			t.Fatalf("birth %s accepted: %v", bad, err)
		}
	}
	if bytes.Contains(encoded(t, unnamed), []byte("birth")) {
		t.Fatal("an unnamed record's bytes carry a birth key")
	}
}

// A cold first open (no prior identity) takes (id, birth) from the
// record; a reopen against it refuses another id, another birth, or none.
func TestNamedReopenChecksTheOpenedIdentity(t *testing.T) {
	_, opened, err := DecodeNamedHead(encoded(t, namedRecord(t, "v")), 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := DecodeNamedHead(encoded(t, namedRecord(t, "v")), 4, &opened); err != nil {
		t.Fatalf("reopen of the same identity: %v", err)
	}
	other := namedRecord(t, "w") // another id at the same name
	if _, _, err := DecodeNamedHead(encoded(t, other), 4, &opened); !errors.Is(err, ErrIdentity) {
		t.Fatalf("reopen finds another id: %v; want ErrIdentity", err)
	}
	bigger, err := NamedBirth(idFor("v"), Geometry{SizeBytes: 2 * namedGeo.SizeBytes, BlockSize: namedGeo.BlockSize, ChunkBytes: namedGeo.ChunkBytes})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := DecodeNamedHead(encoded(t, bigger), 4, &opened); !errors.Is(err, ErrIdentity) {
		t.Fatalf("reopen finds another birth: %v; want ErrIdentity", err)
	}
	none := Unclaimed(idFor("v"), nil)
	none.Version = HeadVersion1
	if _, _, err := DecodeNamedHead(encoded(t, none), 4, &opened); !errors.Is(err, ErrMalformed) {
		t.Fatalf("reopen finds no birth: %v; want malformed", err)
	}
}

// A real transition carries the birth verbatim; one whose result
// changes, drops or (on an unnamed record) adds it is refused before any send.
func TestNamedBirthSurvivesTransitionsAndCannotChange(t *testing.T) {
	me := HolderID{Epoch: 1, Holder: "s/r", ClaimID: "k"}
	claim := func(h Head) (Head, bool, error) { return h.Claim(me) }
	h := namedRecord(t, "v")
	st := namedMemHead{&memHead{h: &h}}
	got, err := runTransition(context.Background(), st, CauseClaim, claim)
	if err != nil || got.Holder != me.Holder {
		t.Fatalf("claim of a named record: %v", err)
	}
	if g, ok := got.Birth(); !ok || g != namedGeo || st.updates != 1 {
		t.Fatalf("after the claim: birth %+v %t, %d sends; want %+v, 1", g, ok, st.updates, namedGeo)
	}
	other, _ := NamedBirth(idFor("v"), Geometry{SizeBytes: 2 * namedGeo.SizeBytes, BlockSize: namedGeo.BlockSize, ChunkBytes: namedGeo.ChunkBytes})
	for name, mutate := range map[string]func(*Head){
		"changed": func(n *Head) { n.birth = other.birth },
		"dropped": func(n *Head) { n.birth = nil },
	} {
		h := namedRecord(t, "v")
		st := namedMemHead{&memHead{h: &h}}
		_, err := runTransition(context.Background(), st, CauseClaim, func(h Head) (Head, bool, error) {
			n, c, err := h.Claim(me)
			mutate(&n)
			return n, c, err
		})
		if !errors.Is(err, ErrBirthChanged) || st.updates != 0 {
			t.Fatalf("%s birth: %v, %d sends; want ErrBirthChanged, 0", name, err, st.updates)
		}
	}
	// A transition that changes the bytes in place, without a clone: the
	// birth runTransition compares against is its own copy.
	h = namedRecord(t, "v")
	st = namedMemHead{&memHead{h: &h}}
	_, err = runTransition(context.Background(), st, CauseClaim, func(h Head) (Head, bool, error) {
		h.birth[len(h.birth)-2]++ // chunk_bytes 16384 -> 16385
		return h, true, nil
	})
	if !errors.Is(err, ErrBirthChanged) || st.updates != 0 {
		t.Fatalf("birth changed in place: %v, %d sends; want ErrBirthChanged, 0", err, st.updates)
	}
	plain := Unclaimed(idFor("p"), nil)
	pst := &memHead{h: &plain}
	_, err = runTransition(context.Background(), pst, CauseClaim, func(h Head) (Head, bool, error) {
		n, c, err := h.Claim(me)
		n.birth = other.birth
		return n, c, err
	})
	if !errors.Is(err, ErrBirthChanged) || pst.updates != 0 {
		t.Fatalf("added birth: %v, %d sends; want ErrBirthChanged, 0", err, pst.updates)
	}
}
