package storage

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

func TestVolumeReadStatsStartAtTheFirstLoad(t *testing.T) {
	dir := t.TempDir()
	before := time.Now().Unix()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	after := time.Now().Unix()

	last, since := v.ReadStats()
	if last != 0 {
		t.Fatalf("last read of a volume nobody read = %d, want 0", last)
	}
	if since < before || since > after {
		t.Fatalf("reads counted since %d, want the load time in [%d, %d]", since, before, after)
	}

	v.NoteClientRead()
	last, _ = v.ReadStats()
	if now := time.Now().Unix(); last < since || last > now {
		t.Fatalf("last read after a read = %d, want in [%d, %d]", last, since, now)
	}
}

func TestVolumeNoteClientReadNeverMovesBack(t *testing.T) {
	v := &Volume{}
	later := time.Now().Unix() + 3600
	v.lastReadAtSecond.Store(later)

	v.NoteClientRead()

	if last, _ := v.ReadStats(); last != later {
		t.Fatalf("last read = %d, want %d kept", last, later)
	}
}

func TestCommitCompactKeepsReadStats(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	for i := uint64(1); i <= 3; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if _, err := v.deleteNeedle2(newEmptyNeedle(2), false); err != nil {
		t.Fatalf("delete: %v", err)
	}
	// As if the volume had been open, and read, for a while.
	const openedAt, readAt = int64(1000), int64(2000)
	v.readsCountedSince.Store(openedAt)
	v.lastReadAtSecond.Store(readAt)

	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit compact: %v", err)
	}

	if last, since := v.ReadStats(); last != readAt || since != openedAt {
		t.Fatalf("after the compaction reload: last read %d, counted since %d; want %d and %d", last, since, readAt, openedAt)
	}
}

// Every client GET of a volume pays for one NoteClientRead.
func BenchmarkVolumeNoteClientRead(b *testing.B) {
	v := &Volume{}
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			v.NoteClientRead()
		}
	})
}
