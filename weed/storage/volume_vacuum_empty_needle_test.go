package storage

import (
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// Empty needles before and after one with data stay readable through a vacuum,
// and a deleted one stays deleted.
func TestVacuumKeepsEmptyNeedles(t *testing.T) {
	for _, kind := range []struct {
		name string
		kind NeedleMapKind
	}{{"memory", NeedleMapInMemory}, {"leveldb", NeedleMapLevelDb}} {
		for _, method := range []struct {
			name    string
			compact func(*Volume, *CompactOptions) error
		}{{"data", (*Volume).CompactByVolumeData}, {"index", (*Volume).CompactByIndex}} {
			t.Run(kind.name+"/"+method.name, func(t *testing.T) {
				testVacuumKeepsEmptyNeedles(t, kind.kind, method.compact)
			})
		}
	}
}

func testVacuumKeepsEmptyNeedles(t *testing.T, kind NeedleMapKind, compact func(*Volume, *CompactOptions) error) {
	dir := t.TempDir()
	open := func() *Volume {
		v, err := NewVolume(dir, dir, "", 1, kind, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
		if err != nil {
			t.Fatalf("open volume: %v", err)
		}
		return v
	}
	v := open()
	defer func() { v.Close() }()
	live := func() (ids []uint64) {
		for id := uint64(1); id <= 4; id++ {
			if _, err := v.readNeedle(newEmptyNeedle(id), nil, nil); err == nil {
				ids = append(ids, id)
			}
		}
		return ids
	}
	check := func(when string) {
		t.Helper()
		if got, want := live(), []uint64{1, 3, 4}; !slices.Equal(got, want) {
			t.Errorf("%s: live needles %v, want %v", when, got, want)
		}
	}

	for id, data := range []string{1: "", 2: "", 3: "data", 4: ""} {
		if id == 0 {
			continue
		}
		n := newEmptyNeedle(uint64(id))
		n.Data = []byte(data)
		n.Checksum = needle.NewCRC(n.Data)
		if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
			t.Fatalf("write %d: %v", id, err)
		}
	}
	if _, err := v.deleteNeedle2(&needle.Needle{Id: types.Uint64ToNeedleId(2)}, false); err != nil {
		t.Fatalf("delete: %v", err)
	}
	check("after the delete")

	if err := compact(v, nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	check("after the vacuum")

	v.Close()
	v = open()
	check("after a reload")
}
