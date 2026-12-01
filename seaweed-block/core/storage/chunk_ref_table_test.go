package storage

import (
	"crypto/sha256"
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
		5:  canon("v1", 6, sum("f")), // the key names another index
		6:  {Key: canon("v1", 6, sum("g")).Key, SHA256: sum("h"), Encoding: "full"}, // the key names another hash
		15: canon("v1", 15, sum("z")),
	}
	for i, r := range refs {
		tab.Set(i, r)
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
	tab.Set(3, canon("v1", 3, sum("d2")))
	tab.Set(0, chunkRef{Key: "opaque", SHA256: sum("x"), Encoding: "full"})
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

// The table's held heap at the 1 TiB chunk count with canonical keys: at
// most 40 B per chunk (32 B SHA-256 + a 2 B owner index, and the slices'
// headers), against the flat map's ~287 B with its keys.
func TestRefTableSpaceAt1TiBChunkCount(t *testing.T) {
	const chunks = 262144
	head := fullHead(chunks, "v1")
	before := heapNow()
	tab := newRefTable(chunks)
	tab.FillSegment(head.Chunks)
	per := float64(int64(heapNow())-int64(before)) / chunks
	runtime.KeepAlive(tab)
	runtime.KeepAlive(head) // the source map lives across both readings
	t.Logf("ref table: %.1f B/chunk at %d chunks (%d owner prefix)", per, chunks, len(tab.prefixes))
	if per > 40 || tab.Len() != chunks || len(tab.other) != 0 {
		t.Fatalf("ref table %.1f B/chunk, %d named, %d whole; want <= 40, %d, 0", per, tab.Len(), len(tab.other), chunks)
	}
}
