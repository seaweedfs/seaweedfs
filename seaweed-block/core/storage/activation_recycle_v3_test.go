package storage

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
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

// RewriteBlock is atomic against concurrent writes: every rewrite appends
// (and returns) the bytes LBA 0 had right before it, and LBA 0 ends with the
// value at the last LSN. The run must interleave writes and rewrites.
func TestWALStoreV3RewriteBlockIsAtomicAgainstWrites(t *testing.T) {
	s, err := CreateWALStore(filepath.Join(t.TempDir(), "rewrite.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, err := s.Write(0, bytes.Repeat([]byte{1}, 4096)); err != nil {
		t.Fatal(err)
	}
	type entry struct {
		lsn uint64
		b   byte
	}
	writes := make(chan entry, 512)
	first := make(chan error, 1)        // the writer's first write, its error included
	firstRewrite := make(chan struct{}) // closed after the first rewrite
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 2; i < 300; i++ {
			lsn, err := s.Write(0, bytes.Repeat([]byte{byte(i)}, 4096))
			if i == 2 {
				first <- err
				if err != nil {
					return
				}
				// At least one write lands on each side of a rewrite: the
				// rest waits for the first rewrite, then runs concurrently.
				<-firstRewrite
			}
			if err != nil {
				t.Error(err)
				return
			}
			writes <- entry{lsn, byte(i)}
		}
	}()
	defer wg.Wait() // the writer is joined on every exit, before the store closes
	released := false
	defer func() {
		if !released {
			close(firstRewrite)
		}
	}()
	if err := <-first; err != nil {
		t.Fatalf("the writer's first write: %v", err)
	}
	var rewrites []entry
	for i := 0; i < 200; i++ {
		lsn, data, err := s.RewriteBlock(context.Background(), 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		rewrites = append(rewrites, entry{lsn, data[0]})
		if i == 0 {
			released = true
			close(firstRewrite)
		}
	}
	wg.Wait()
	close(writes)
	at := map[uint64]byte{1: 1}
	var lastWrite, firstWrite uint64
	for w := range writes {
		at[w.lsn] = w.b
		if firstWrite == 0 || w.lsn < firstWrite {
			firstWrite = w.lsn
		}
		lastWrite = max(lastWrite, w.lsn)
	}
	interleaved := false
	for _, r := range rewrites {
		at[r.lsn] = r.b
		if r.lsn > firstWrite && r.lsn < lastWrite {
			interleaved = true
		}
	}
	if !interleaved {
		t.Fatalf("no rewrite fell between the writer's first (%d) and last (%d) LSN: the run did not interleave", firstWrite, lastWrite)
	}
	// What each rewrite appended, from the WAL.
	appended := map[uint64]byte{}
	if err := s.ScanLBAs(1, func(e RecoveryEntry) error {
		if e.LBA == 0 && len(e.Data) > 0 {
			appended[e.LSN] = e.Data[0]
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, r := range rewrites {
		var prev uint64
		for lsn := range at {
			if lsn < r.lsn && lsn > prev {
				prev = lsn
			}
		}
		if at[prev] != r.b {
			t.Fatalf("the rewrite at lsn %d returned %#x; the value right before it (lsn %d) is %#x", r.lsn, r.b, prev, at[prev])
		}
		if got, ok := appended[r.lsn]; ok && got != r.b {
			t.Fatalf("the rewrite at lsn %d appended %#x but returned %#x", r.lsn, got, r.b)
		}
	}
	var last uint64
	for lsn := range at {
		last = max(last, lsn)
	}
	if got, err := s.Read(0); err != nil || got[0] != at[last] {
		t.Fatalf("LBA 0 reads %#x (err %v); want the value at the last lsn %d, %#x", got[0], err, last, at[last])
	}
}

// A rewrite expecting an LSN the next write would not take is refused with
// nothing appended.
func TestWALStoreV3RewriteBlockRefusesAnotherLSN(t *testing.T) {
	s, err := CreateWALStore(filepath.Join(t.TempDir(), "expect.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, err := s.Write(0, bytes.Repeat([]byte{1}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.RewriteBlock(context.Background(), 0, 9); !errors.Is(err, ErrRewriteLSN) {
		t.Fatalf("RewriteBlock expecting 9 with the next lsn 2: %v; want ErrRewriteLSN", err)
	}
	if n := s.NextLSN(); n != 2 {
		t.Fatalf("next lsn %d after the refusal; want 2 (nothing appended)", n)
	}
	if lsn, _, err := s.RewriteBlock(context.Background(), 0, 2); err != nil || lsn != 2 {
		t.Fatalf("RewriteBlock expecting 2 = %d, %v; want lsn 2", lsn, err)
	}
}

// A rewrite that gives up waiting for the capture lock leaves it free once
// the shared holder is gone (the abandoned wait releases what it acquires
// late), and writes proceed.
func TestWALStoreV3AnAbandonedRewriteLeavesTheLockFree(t *testing.T) {
	s, err := CreateWALStore(filepath.Join(t.TempDir(), "abandon.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.captureMu.RLock() // a write in progress
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, _, err = s.RewriteBlock(ctx, 0, 0)
	cancel()
	s.captureMu.RUnlock() // before any Fatal: the cleanup's Close needs the lock
	if err == nil {
		t.Fatal("RewriteBlock acquired the capture lock while it was held shared")
	}
	free := false
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if s.captureMu.TryLock() {
			s.captureMu.Unlock()
			free = true
			break
		}
	}
	if !free {
		t.Fatal("the capture lock was not free within 2s after the abandoned rewrite")
	}
	if _, err := s.Write(1, bytes.Repeat([]byte{7}, 4096)); err != nil {
		t.Fatalf("a write after the abandoned rewrite: %v", err)
	}
}

// A steady stream of overlapping shared holders (writes) does not starve the
// rewrite: it waits with the lock's writer preference.
func TestWALStoreV3RewriteIsNotStarvedByWrites(t *testing.T) {
	s, err := CreateWALStore(filepath.Join(t.TempDir(), "starve.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				s.captureMu.RLock()
				time.Sleep(2 * time.Millisecond)
				s.captureMu.RUnlock()
			}
		}()
	}
	defer func() { close(stop); wg.Wait() }()
	time.Sleep(20 * time.Millisecond) // the holders overlap: some share is always held
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, _, err := s.RewriteBlock(ctx, 0, 0); err != nil {
		t.Fatalf("RewriteBlock under a steady stream of shared holders: %v", err)
	}
}
