package storage

import (
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestNeedleMapLeavesOutWhatTheIndexFileDoesNotTake(t *testing.T) {
	indexFile, err := os.CreateTemp(t.TempDir(), "*.idx")
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewCompactNeedleMap(indexFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Put(1, types.ToOffset(1024), 100); err != nil {
		t.Fatal(err)
	}
	indexFile.Close()

	if err := m.Put(2, types.ToOffset(2048), 100); err == nil {
		t.Error("put with a closed .idx succeeded")
	}
	if _, found := m.Get(2); found {
		t.Error("the map has a needle the .idx does not")
	}
	if err := m.Delete(1, types.ToOffset(4096)); err == nil {
		t.Error("delete with a closed .idx succeeded")
	}
	if nv, found := m.Get(1); !found || nv.Size != 100 {
		t.Errorf("needle 1 after a failed delete: %v, found=%t", nv, found)
	}
	if m.FileCount() != 1 || m.DeletedCount() != 0 {
		t.Errorf("files=%d deleted=%d after failed appends, want 1 and 0", m.FileCount(), m.DeletedCount())
	}
}

// Clients repeat a failed upload with the same file id. While the disk of the
// index is full, that must fail as well: a success would be gone after a restart.
func TestRepeatedWriteNeedsTheIndexEntry(t *testing.T) {
	dir := t.TempDir()
	open := func() *Volume {
		v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	write := func(v *Volume, id uint64) error {
		n := newRandomNeedle(id)
		n.Data = []byte("some content")
		n.Checksum = needle.NewCRC(n.Data)
		n.Cookie = 0x12345678
		_, _, _, err := v.writeNeedle2(n, true, false, false)
		return err
	}
	v := open()
	if err := write(v, 1); err != nil {
		t.Fatal(err)
	}

	nm := v.nm.(*NeedleMap)
	writable := nm.indexFile
	readOnly, err := os.Open(writable.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	nm.indexFile = readOnly
	for attempt := 1; attempt <= 3; attempt++ {
		if err := write(v, 2); err == nil {
			t.Fatalf("attempt %d succeeded without an index entry", attempt)
		}
	}
	nm.indexFile = writable
	for _, id := range []uint64{2, 3} {
		if err := write(v, id); err != nil {
			t.Fatal(err)
		}
	}
	v.Close()

	v = open()
	defer v.Close()
	for _, id := range []uint64{1, 2, 3} {
		if _, found := v.nm.Get(types.Uint64ToNeedleId(id)); !found {
			t.Errorf("needle %d is gone after a restart", id)
		}
	}
}
