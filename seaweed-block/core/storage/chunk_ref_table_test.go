package storage

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"testing"
)

// The ref table returns exactly the reference it was given, for canonical
// layout keys (kept as owner prefix + SHA-256, key derived) and for any other
// shape (kept whole): another remote's key, another encoding, a key whose
// suffix names another index or hash. Delete and Len follow.
func TestRefTableIsExactForEveryReferenceShape(t *testing.T) {
	tab := newRefTable(16)
	sum := func(s string) [32]byte { return sha256.Sum256([]byte(s)) }
	canon := func(owner string, i uint64, s [32]byte) chunkRef {
		return chunkRef{Key: fmt.Sprintf("layout:%s:309016fbc5b31531e1e7c44585851c7d:%d-%x", owner, i, s), SHA256: s, Encoding: "full"}
	}
	refs := map[uint64]chunkRef{
		0:  canon("v1", 0, sum("a")),
		1:  canon("v1", 1, sum("b")),
		2:  canon("src", 2, sum("c")), // a restore source: a second owner prefix
		3:  {Key: "chunks/e1/c3/opaque-1", SHA256: sum("d"), Encoding: "full"},
		4:  {Key: canon("v1", 4, sum("e")).Key, SHA256: sum("e"), Encoding: "zstd"},
		5:  canon("v1", 6, sum("f")),                                                // the key names another index
		6:  {Key: canon("v1", 6, sum("g")).Key, SHA256: sum("h"), Encoding: "full"}, // the key names another hash
		15: canon("v1", 15, sum("z")),
	}
	for i, r := range refs {
		if err := tab.Set(i, r); err != nil {
			t.Fatal(err)
		}
	}
	if tab.Len() != len(refs) {
		t.Fatalf("Len %d, want %d", tab.Len(), len(refs))
	}
	for i := uint64(0); i < 16; i++ {
		got, ok := tab.Get(i)
		want, named := refs[i]
		if ok != named || !reflect.DeepEqual(got, want) {
			t.Fatalf("chunk %d: %+v %v, want %+v %v", i, got, ok, want, named)
		}
	}
	if len(tab.prefixes) != 2 || len(tab.other) != 4 {
		t.Fatalf("%d owner prefixes, %d whole refs; want 2 and 4 (only the non-canonical kept whole)", len(tab.prefixes), len(tab.other))
	}
	// Replacing a whole ref by a canonical one, and the reverse, keeps one entry.
	_ = tab.Set(3, canon("v1", 3, sum("d2")))
	_ = tab.Set(0, chunkRef{Key: "opaque", SHA256: sum("x"), Encoding: "full"})
	if r, _ := tab.Get(3); r != canon("v1", 3, sum("d2")) {
		t.Fatalf("chunk 3 after a canonical replacement: %+v", r)
	}
	if r, _ := tab.Get(0); r.Key != "opaque" {
		t.Fatalf("chunk 0 after an opaque replacement: %+v", r)
	}
	if tab.Len() != len(refs) || len(tab.other) != 4 {
		t.Fatalf("after replacements: Len %d, %d whole refs; want %d and 4", tab.Len(), len(tab.other), len(refs))
	}
	tab.Delete(15)
	tab.Delete(3)
	tab.Delete(9) // never named
	if _, ok := tab.Get(15); ok || tab.Len() != len(refs)-2 {
		t.Fatalf("after deletes: Len %d", tab.Len())
	}
	if _, ok := tab.Get(99); ok {
		t.Fatal("an index beyond the volume is named")
	}
}

// heldAfterSourceDropped is the heap per chunk that build's result holds
// once the HEAD it was built from is gone: the source is allocated after the
// first reading and dropped before the second, so whatever the result still
// references of it (an aliased key string) is charged to the result.
func heldAfterSourceDropped(chunks uint64, build func(chunkHead) any) float64 {
	before := heapNow()
	src := fullHead(chunks, "v1")
	held := build(src)
	src = chunkHead{}
	per := float64(int64(heapNow())-int64(before)) / float64(chunks)
	runtime.KeepAlive(held)
	return per
}

// The table's held heap at the 1 TiB chunk count with canonical keys: at
// most 40 B per chunk (32 B SHA-256 + a 2 B owner index, and the slices'
// headers), against the flat map's ~287 B with its keys. The source HEAD is
// dropped before the reading, so a table that aliased its keys instead of
// holding its own bytes would be charged for them: the control, a shallow
// copy of the flat map (which shares the source's key strings), measures
// well above the bound by the same method.
func TestRefTableSpaceAt1TiBChunkCount(t *testing.T) {
	const chunks = 262144
	var tab *refTable
	per := heldAfterSourceDropped(chunks, func(h chunkHead) any {
		tab = newRefTable(chunks)
		if err := tab.FillSegment(0, chunks, h.Chunks); err != nil {
			t.Fatal(err)
		}
		return tab
	})
	t.Logf("ref table: %.1f B/chunk at %d chunks (%d owner prefix)", per, chunks, len(tab.prefixes))
	if per > 40 || tab.Len() != chunks || len(tab.other) != 0 {
		t.Fatalf("ref table %.1f B/chunk, %d named, %d whole; want <= 40, %d, 0", per, tab.Len(), len(tab.other), chunks)
	}
	aliased := heldAfterSourceDropped(chunks, func(h chunkHead) any { return copyHead(h) })
	t.Logf("control, a shallow flat-map copy aliasing the source's keys: %.1f B/chunk", aliased)
	if aliased <= 40 {
		t.Fatalf("the control measured %.1f B/chunk: the method would not see aliased keys", aliased)
	}
}

// A segment's fill makes its range exactly the refs given: a re-fill drops a
// reference the new HEAD no longer names (it reads as zeros), and leaves the
// other segments alone. A reference beyond the volume, outside the segment's
// range, or a range beyond the volume is refused and changes nothing.
func TestRefTableFillReplacesItsSegmentAndRefusesOutOfRange(t *testing.T) {
	tab := newRefTable(20)
	ref := func(i uint64, tag string) chunkRef {
		s := sha256.Sum256([]byte(tag))
		return chunkRef{Key: fmt.Sprintf("layout:v1:0011:%d-%x", i, s), SHA256: s, Encoding: "full"}
	}
	if err := tab.FillSegment(0, 10, map[uint64]chunkRef{1: ref(1, "a"), 2: ref(2, "b")}); err != nil {
		t.Fatal(err)
	}
	if err := tab.FillSegment(10, 20, map[uint64]chunkRef{15: ref(15, "c")}); err != nil {
		t.Fatal(err)
	}
	// HEAD now names chunk 1 again and no longer chunk 2.
	if err := tab.FillSegment(0, 10, map[uint64]chunkRef{1: ref(1, "a2")}); err != nil {
		t.Fatal(err)
	}
	if _, ok := tab.Get(2); ok {
		t.Fatal("a re-fill kept a reference the new HEAD dropped")
	}
	if r, _ := tab.Get(1); r != ref(1, "a2") {
		t.Fatalf("chunk 1 after the re-fill: %+v", r)
	}
	if r, ok := tab.Get(15); !ok || r != ref(15, "c") || tab.Len() != 2 {
		t.Fatalf("another segment changed: %+v %v, Len %d", r, ok, tab.Len())
	}
	before := tab.Len()
	for name, err := range map[string]error{
		"Set beyond the volume":       tab.Set(20, ref(20, "x")),
		"a ref outside its segment":   tab.FillSegment(0, 10, map[uint64]chunkRef{1: ref(1, "a3"), 12: ref(12, "y")}),
		"a segment beyond the volume": tab.FillSegment(10, 30, nil),
	} {
		if !errors.Is(err, errRefBeyondVolume) {
			t.Fatalf("%s: %v; want errRefBeyondVolume", name, err)
		}
	}
	if r, _ := tab.Get(1); r != ref(1, "a2") || tab.Len() != before {
		t.Fatal("a refused fill changed the table")
	}
}
