package storage

import "testing"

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
	s.HoldCheckpointBelow(0)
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
	// A release clears only the hold it names.
	s.HoldCheckpointBelow(6)
	if s.ReleaseCheckpointHold(2) {
		t.Fatal("a release of hold 2 cleared hold 6")
	}
	if !s.ReleaseCheckpointHold(6) {
		t.Fatal("the release of hold 6 did not clear it")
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
