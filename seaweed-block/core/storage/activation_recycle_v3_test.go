package storage

import (
	"bytes"
	"context"
	"path/filepath"
	"sync"
	"testing"
)

// Public recycle knobs retain their meaning; setup uses actual acknowledged
// writes and complete checkpoints rather than fabricating legacy fields.
func TestWALStoreV3RecycleFloorCompatibilityMatrix(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		floor                           uint64
		active, install, disable, prior bool
		want                            uint64
	}{
		{name: "nil", want: 5},
		{name: "inactive", floor: 2, install: true, want: 5},
		{name: "active", floor: 2, active: true, install: true, want: 2},
		{name: "above", floor: 9, active: true, install: true, want: 5},
		{name: "disable", floor: 2, active: true, install: true, disable: true, want: 5},
		{name: "no_regression", floor: 1, active: true, install: true, prior: true, want: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newMappedCheckpointStoreV3(t)
			for i := 1; i <= 5; i++ {
				writeSynced(t, s, uint32(i), uint32(i))
				if tc.prior && i == 3 {
					if err := s.flusher.flushOnce(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if tc.install {
				s.SetRecycleFloorSource(&fakeRecycleFloorSource{floor: tc.floor, anyActive: tc.active})
			}
			if tc.disable {
				s.SetRecycleFloorSource(nil)
			}
			if err := s.flusher.flushOnce(); err != nil {
				t.Fatal(err)
			}
			if cp := s.CheckpointLSN(); cp != tc.want {
				t.Fatalf("checkpoint=%d want %d", cp, tc.want)
			}
			for i := 1; i <= 5; i++ {
				got, err := s.Read(uint32(i))
				if err != nil || got[0] != byte(i) {
					t.Fatalf("LBA%d: %v", i, err)
				}
			}
		})
	}
}

func TestWALStoreV3RetentionCompatibilityMatrix(t *testing.T) {
	for _, tc := range []struct{ retain, tail uint64 }{{0, 20830}, {1, 16664}, {10, 0}} {
		s, _ := newMappedCheckpointStoreV3(t)
		s.SetRecoveryRetentionLSNs(tc.retain)
		for i := 1; i <= 5; i++ {
			writeSynced(t, s, uint32(i), uint32(i))
		}
		if err := s.flusher.flushOnce(); err != nil {
			t.Fatal(err)
		}
		if got := s.v3.pub.current().RetainedTail; got != tc.tail {
			t.Fatalf("retention%d: tail=%d want %d", tc.retain, got, tc.tail)
		}
	}
}

// A checkpoint hold keeps a forced flush's checkpoint below the held LSN, a
// release lets the next flush pass it, and a hold never lowers a checkpoint
// already above it.
func TestWALStoreV3CheckpointHoldBelow(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	for i := 1; i <= 5; i++ {
		writeSynced(t, s, uint32(i), uint32(i))
	}
	s.HoldCheckpointBelow(4)
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if cp := s.CheckpointLSN(); cp != 3 {
		t.Fatalf("checkpoint=%d with a hold below 4; want 3", cp)
	}
	if !s.ReleaseCheckpointHold(4) {
		t.Fatal("the release through 4 did not clear the hold")
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if cp := s.CheckpointLSN(); cp != 5 {
		t.Fatalf("checkpoint=%d after the release; want 5", cp)
	}
	s.HoldCheckpointBelow(2)
	writeSynced(t, s, 6, 6)
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if cp := s.CheckpointLSN(); cp != 5 {
		t.Fatalf("checkpoint=%d with a hold below 2 over a checkpoint of 5; want 5 (not lowered, not advanced)", cp)
	}
	// A release through an LSN clears only the holds at or below it.
	s.ReleaseCheckpointHold(2)
	s.HoldCheckpointBelow(6)
	if s.ReleaseCheckpointHold(2) {
		t.Fatal("a release through 2 cleared hold 6")
	}
	if !s.ReleaseCheckpointHold(6) {
		t.Fatal("the release through 6 did not clear it")
	}
}

// Holds are a set: an epoch's hold stays while the next epoch's is added,
// the checkpoint stays below the smallest, a late release of the older one
// leaves the newer one, and a forced flush then stops below the newer one.
func TestWALStoreV3CheckpointHoldsAcrossEpochs(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	for i := 1; i <= 8; i++ {
		writeSynced(t, s, uint32(i), uint32(i))
	}
	s.HoldCheckpointBelow(3) // epoch e's entry at 3, unacknowledged
	s.HoldCheckpointBelow(6) // epoch e+1's entry at 6
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if cp := s.CheckpointLSN(); cp != 2 {
		t.Fatalf("checkpoint=%d with holds 3 and 6; want 2", cp)
	}
	if !s.ReleaseCheckpointHold(3) { // e's late release
		t.Fatal("e's release did not clear its hold")
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if cp := s.CheckpointLSN(); cp != 5 {
		t.Fatalf("checkpoint=%d after e's late release with e+1's hold 6 left; want 5", cp)
	}
	// A provisional hold is withdrawn alone: cancelling 7 keeps 6.
	s.HoldCheckpointBelow(7)
	if !s.CancelCheckpointHold(7) || s.CancelCheckpointHold(7) {
		t.Fatal("cancelling hold 7 did not withdraw it exactly once")
	}
	if !s.ReleaseCheckpointHold(6) {
		t.Fatal("hold 6 did not survive the cancel of 7")
	}
}

// RewriteBlock is atomic against concurrent writes: every rewrite holds the
// bytes LBA 0 had right before it, and LBA 0 ends with the last write.
func TestWALStoreV3RewriteBlockIsAtomicAgainstWrites(t *testing.T) {
	s, err := CreateWALStore(filepath.Join(t.TempDir(), "rewrite.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, err := s.Write(0, bytes.Repeat([]byte{1}, 4096)); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	type write struct {
		lsn uint64
		b   byte
	}
	writes := make(chan write, 4096)
	go func() {
		defer wg.Done()
		for i := 2; i < 400; i++ {
			select {
			case <-stop:
				return
			default:
			}
			b := byte(i)
			lsn, err := s.Write(0, bytes.Repeat([]byte{b}, int(s.sb.BlockSize)))
			if err != nil {
				t.Error(err)
				return
			}
			writes <- write{lsn, b}
		}
	}()
	type rewrite struct {
		lsn uint64
		b   byte
	}
	var rewrites []rewrite
	for i := 0; i < 200; i++ {
		lsn, data, err := s.RewriteBlock(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		rewrites = append(rewrites, rewrite{lsn, data[0]})
	}
	close(stop)
	wg.Wait()
	close(writes)
	// The value at each LSN, writes and rewrites together.
	at := map[uint64]byte{1: 1}
	for w := range writes {
		at[w.lsn] = w.b
	}
	for _, r := range rewrites {
		at[r.lsn] = r.b
	}
	for _, r := range rewrites {
		var prev uint64
		for lsn := range at {
			if lsn < r.lsn && lsn > prev {
				prev = lsn
			}
		}
		if at[prev] != r.b {
			t.Fatalf("the rewrite at lsn %d holds %#x; the value right before it (lsn %d) is %#x", r.lsn, r.b, prev, at[prev])
		}
	}
}

// A hold installed after a checkpoint candidate was prepared (and before it
// publishes) is seen at the publication: the candidate is dropped, and the
// install reports the checkpoint that is published. The flusher's first
// candidate here carries checkpoint 1; the hold installed in between is
// below 1.
func TestWALStoreV3CheckpointHoldInstalledAfterThePreparedCandidate(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	for i := 1; i <= 5; i++ {
		writeSynced(t, s, uint32(i), uint32(i))
	}
	reported := uint64(99)
	s.v3.testMapPrepared = func() {
		s.v3.testMapPrepared = nil
		reported = s.HoldCheckpointBelow(1)
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if reported != 0 {
		t.Fatalf("the hold was not installed between the candidate and its publication (reported %d)", reported)
	}
	if cp := s.CheckpointLSN(); cp != 0 {
		t.Fatalf("checkpoint=%d published past a hold below 1 installed after its candidate was prepared", cp)
	}
	if !s.ReleaseCheckpointHold(1) {
		t.Fatal("the hold below 1 was not the one set")
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if cp := s.CheckpointLSN(); cp == 0 {
		t.Fatal("checkpoint still 0 after the release")
	}
}
