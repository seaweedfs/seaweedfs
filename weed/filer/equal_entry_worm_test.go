package filer

import "testing"

// A WORM stamp alone is a change to write: UpdateEntry skips an entry that
// EqualEntry finds unchanged, so a stamp-only update would be acknowledged
// without being stored.
func TestEqualEntryComparesWormStamp(t *testing.T) {
	a := &Entry{FullPath: "/d/f"}
	b := a.ShallowClone()
	b.WORMEnforcedAtTsNs = 1
	if EqualEntry(a, b) {
		t.Fatal("entries with different WORM stamps must not be equal")
	}
}
