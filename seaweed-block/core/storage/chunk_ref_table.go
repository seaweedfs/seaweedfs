package storage

import (
	"encoding/hex"
	"strconv"
)

// refTable is the holder's copy of the references HEAD names, one entry a
// chunk, in fixed width (r2.777): what the flat chunk map held, without a
// per-entry key string or map overhead. It sits behind a narrow interface
// (Get, Set, Delete, FillSegment, Len) so that a paged form can replace it
// without touching its readers.
//
// An entry is the chunk's identity as the layout names it: its index (the
// position), its full SHA-256, and its owner. A canonical reference's key is
// "<owner prefix><index>-<hex sha256>" (the layout remote's form: the prefix
// is "layout:<owner>:<owner id>:"), so the entry keeps only the SHA-256 and
// an index into the interned owner prefixes, and Get derives the key. A
// reference of any other shape (another remote's opaque key, an encoding
// other than "full") is kept whole in a side map, so nothing is lost: the
// table is exact for every remote, and compact for the layout's.
type refTable struct {
	sums     [][32]byte
	prefix   []uint16 // 0: absent; prefixOther: kept in other; else 1 + index into prefixes
	prefixes []string
	byPrefix map[string]uint16
	other    map[uint64]chunkRef
	n        int
}

const prefixOther = ^uint16(0)

func newRefTable(chunks uint64) *refTable {
	return &refTable{sums: make([][32]byte, chunks), prefix: make([]uint16, chunks), byPrefix: map[string]uint16{}}
}

// Len is the number of chunks the table names.
func (t *refTable) Len() int { return t.n }

// Get returns the reference HEAD names at chunk index i.
func (t *refTable) Get(i uint64) (chunkRef, bool) {
	if i >= uint64(len(t.prefix)) {
		return chunkRef{}, false
	}
	switch p := t.prefix[i]; p {
	case 0:
		return chunkRef{}, false
	case prefixOther:
		r, ok := t.other[i]
		return r, ok
	default:
		sum := t.sums[i]
		return chunkRef{Key: t.prefixes[p-1] + strconv.FormatUint(i, 10) + "-" + hex.EncodeToString(sum[:]), SHA256: sum, Encoding: "full"}, true
	}
}

// canonicalSplit returns the owner prefix of a reference at index i whose key
// is "<prefix><i>-<hex sha256>" with the "full" encoding, or false.
func canonicalSplit(i uint64, ref chunkRef) (string, bool) {
	if ref.Encoding != "full" {
		return "", false
	}
	suffix := strconv.FormatUint(i, 10) + "-" + hex.EncodeToString(ref.SHA256[:])
	if len(ref.Key) <= len(suffix) || ref.Key[len(ref.Key)-len(suffix):] != suffix {
		return "", false
	}
	return ref.Key[:len(ref.Key)-len(suffix)], true
}

// Set names ref at chunk index i.
func (t *refTable) Set(i uint64, ref chunkRef) {
	if i >= uint64(len(t.prefix)) {
		return
	}
	if t.prefix[i] == 0 {
		t.n++
	}
	if p, ok := canonicalSplit(i, ref); ok && len(t.prefixes) < int(prefixOther)-1 {
		id, seen := t.byPrefix[p]
		if !seen {
			t.prefixes = append(t.prefixes, p)
			id = uint16(len(t.prefixes))
			t.byPrefix[p] = id
		}
		if t.prefix[i] == prefixOther {
			delete(t.other, i)
		}
		t.prefix[i], t.sums[i] = id, ref.SHA256
		return
	}
	if t.other == nil {
		t.other = map[uint64]chunkRef{}
	}
	t.prefix[i], t.sums[i] = prefixOther, [32]byte{}
	t.other[i] = ref
}

// Delete makes chunk index i named by nothing (HEAD reads it as zeros).
func (t *refTable) Delete(i uint64) {
	if i >= uint64(len(t.prefix)) || t.prefix[i] == 0 {
		return
	}
	if t.prefix[i] == prefixOther {
		delete(t.other, i)
	}
	t.prefix[i], t.sums[i] = 0, [32]byte{}
	t.n--
}

// FillSegment names every reference one segment of HEAD holds (the attach's
// fill, one segment at a time).
func (t *refTable) FillSegment(refs map[uint64]chunkRef) {
	for i, r := range refs {
		t.Set(i, r)
	}
}

// each calls f for every named chunk, in index order.
func (t *refTable) each(f func(i uint64, ref chunkRef)) {
	for i := range t.prefix {
		if t.prefix[i] != 0 {
			r, _ := t.Get(uint64(i))
			f(uint64(i), r)
		}
	}
}
