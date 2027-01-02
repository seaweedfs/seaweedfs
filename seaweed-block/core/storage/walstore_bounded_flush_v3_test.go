package storage

import (
	"bytes"
	"errors"
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

// A batch is an LSN prefix cut only at a record boundary: a native batch (one
// WAL record, consecutive LSNs) is never split, the first record is kept
// whole even over budget, and more reports what is left.
func TestBoundCycleBatchCutsOnlyAtARecordBoundary(t *testing.T) {
	es := func(lsns ...uint64) []snapshotEntry {
		out := make([]snapshotEntry, len(lsns))
		for i, l := range lsns {
			out[i] = snapshotEntry{LBA: uint64(i), LSN: l, WALOffset: 4096 * l}
		}
		return out
	}
	batch := func(es []snapshotEntry, from, to uint64) []snapshotEntry { // LSNs from..to share one record
		for i := range es {
			if es[i].LSN >= from && es[i].LSN <= to {
				es[i].WALOffset = 4096 * from
			}
		}
		return es
	}
	lsns := func(es []snapshotEntry) []uint64 {
		out := make([]uint64, len(es))
		for i, e := range es {
			out[i] = e.LSN
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		in     []snapshotEntry
		blocks uint64 // the budget in blocks
		want   []uint64
		more   bool
	}{
		{"fits", es(3, 1, 2), 3, []uint64{3, 1, 2}, false},
		{"prefix by LSN, not by order", es(9, 1, 5, 2, 7), 2, []uint64{1, 2}, true},
		{"a multi-block record stays whole", es(4, 2, 2, 2, 1), 2, []uint64{1, 2, 2, 2}, true},
		{"a native batch (consecutive LSNs, one record) stays whole", batch(es(1, 2, 3, 4, 5), 1, 3), 2, []uint64{1, 2, 3}, true},
		{"the first LSN over budget is kept whole", es(6, 6, 6, 8), 1, []uint64{6, 6, 6}, true},
		{"the tail is one record", es(1, 2, 2), 2, []uint64{1, 2, 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, more := boundCycleBatch(tc.in, tc.blocks*4096, 4096)
			if g := lsns(got); more != tc.more || len(g) != len(tc.want) {
				t.Fatalf("got %v more=%v, want %v more=%v", g, more, tc.want, tc.more)
			}
			for i, l := range lsns(got) {
				if l != tc.want[i] {
					t.Fatalf("got %v, want %v", lsns(got), tc.want)
				}
			}
		})
	}
}

// One bounded cycle checkpoints at the batch's last LSN L while a newer
// record of an LBA whose older record is at or below L is still unflushed: a
// crash then replays the newer record, and every LBA of the batch reads back
// from the extent.
func TestWALStoreV3BoundedCheckpointReplaysANewerRecordAfterACrash(t *testing.T) {
	const walSize = 256 * 1024 // a batch of 16 KiB: 4 blocks
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, walSize, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	// LSN 1: LBA 0 = A; LSNs 2..8: LBAs 1..7; LSN 9: LBA 0 = B.
	if _, err := s.Write(0, blk(0xA)); err != nil {
		t.Fatal(err)
	}
	for i := uint32(1); i <= 7; i++ {
		if _, err := s.Write(i, blk(byte(i))); err != nil {
			t.Fatal(err)
		}
	}
	newest, err := s.Write(0, blk(0xB))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	r, err := s.flusher.flushCycle(false, flushPass{limit: math.MaxUint64})
	if err != nil {
		t.Fatal(err)
	}
	cp := s.CheckpointLSN()
	if !r.more || cp == 0 || cp >= newest {
		t.Fatalf("one bounded cycle: more=%v checkpoint=%d, want entries left and a checkpoint below LBA 0's newer record %d", r.more, cp, newest)
	}
	if st := s.CheckpointPersistence(); st.BoundedCycles != 1 || st.ReclaimedBytes == 0 {
		t.Fatalf("counters after one bounded cycle: %+v", st)
	}
	crashRecoveryHardeningStore(t, s)
	re, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = re.Close() })
	re.DisableAutoFlushForRecoveryTest()
	if _, err := re.Recover(); err != nil {
		t.Fatal(err)
	}
	if got := re.CheckpointLSN(); got != cp {
		t.Fatalf("recovered checkpoint %d, want %d", got, cp)
	}
	if got, err := re.Read(0); err != nil || !bytes.Equal(got, blk(0xB)) {
		t.Fatalf("LBA 0 after the crash: err=%v, want the newer record's data (B)", err)
	}
	for i := uint32(1); i <= 7; i++ {
		if got, err := re.Read(i); err != nil || !bytes.Equal(got, blk(byte(i))) {
			t.Fatalf("LBA %d after the crash: err=%v", i, err)
		}
	}
}

// A full drain (flushOnce) still drains every synced entry, in bounded
// cycles, however many batches they span.
func TestWALStoreV3FullDrainRunsBoundedCyclesToTheEnd(t *testing.T) {
	const walSize = 256 * 1024
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, walSize, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	var last uint64
	for i := uint32(0); i < 40; i++ {
		if last, err = s.Write(i, blk(byte(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	st := s.CheckpointPersistence()
	if st.CheckpointLSN != last || st.BoundedCycles < 9 || s.dm.len() != 0 || st.FlusherPhase != "idle" {
		t.Fatalf("after a full drain of 40 blocks in 4-block batches: %+v dirty=%d, want checkpoint %d, at least 9 bounded cycles, none dirty, idle", st, s.dm.len(), last)
	}
}

// A chunk-opened store drains nothing before its chunk layer attaches, and
// the flusher's phase says so (not idle, not a stall in a cycle).
func TestWALStoreV3DrainHeldIsTheFlusherPhase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, 256*1024, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Write(3, blk(3)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if st := s.CheckpointPersistence(); st.FlusherPhase != "drain_held" || st.CheckpointLSN != 0 || st.ReclaimedBytes != 0 {
		t.Fatalf("a held drain: %+v, want phase drain_held and nothing reclaimed", st)
	}
}

// A dense image written as single 4 KiB writes in random order, two
// WALs' worth, on a slow disk (every extent write takes 15 ms), with an
// admission budget of half a whole-map cycle. A whole-map cycle (about 480
// entries) frees nothing until it ends, so a write times out waiting for
// space; bounded cycles free space every sixteenth of the WAL, and no write
// times out while reclaim moves. The guest sees a slow disk, not errors.
func TestWALStoreV3SlowExtentKeepsReclaimMoving(t *testing.T) {
	const walSize = 2 << 20
	const count = 2 * walSize / 4096
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, count, 4096, walSize, WModeLagged, 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	// The slow disk is a 15 ms sleep per extent write. The admission budget is
	// half a whole-map cycle (about 480 records), from the sleep as measured
	// on this host: a whole-map cycle still outlasts it (the red), while a
	// bounded cycle (a sixteenth of this WAL, about 32 records) leaves room
	// for a slow fsync on a busy host (the budget is about 3.6 s, the bounded
	// cycle's writes about 0.5 s; a busy disk has held one fsync for 1 s).
	const delay = 15 * time.Millisecond
	sleep := measuredSleep(delay)
	s.admissionTimeout = 240 * sleep
	t.Logf("measured sleep %v: admission budget %v", sleep, s.admissionTimeout)
	s.flusher.beforeExtentWriteForTest = func() { time.Sleep(delay) }
	lbas := rand.New(rand.NewSource(1)).Perm(count)
	start := time.Now()
	busy := 0
	var maxAttempt time.Duration
	for n, lba := range lbas {
		for {
			a := time.Now()
			_, err := s.Write(uint32(lba), blk(byte(lba+1)))
			maxAttempt = max(maxAttempt, time.Since(a))
			if err == nil {
				break
			}
			if !errors.Is(err, ErrWALPressureTimeout) || time.Since(start) > 2*time.Minute {
				t.Fatalf("write %d lba=%d: %v", n, lba, err)
			}
			busy++
			t.Logf("busy write=%d lba=%d at %v: %+v", n, lba, time.Since(start), s.CheckpointPersistence())
		}
	}
	st := s.CheckpointPersistence()
	t.Logf("writes=%d busy=%d maxAttempt=%v total=%v %+v", count, busy, maxAttempt, time.Since(start), st)
	if busy != 0 {
		t.Fatalf("%d writes timed out waiting for WAL space while reclaim moved (max attempt %v)", busy, maxAttempt)
	}
	if st.BoundedCycles == 0 || st.ReclaimedBytes < walSize {
		t.Fatalf("reclaim counters: %+v", st)
	}
	for _, lba := range lbas {
		if got, err := s.Read(uint32(lba)); err != nil || !bytes.Equal(got, blk(byte(lba+1))) {
			t.Fatalf("readback %d: %v", lba, err)
		}
	}
}

// ReclaimProgress answers while the store lock is held (a write's hold path
// reads it without waiting behind a cycle or a publication), and moves with
// a drain.
func TestWALStoreV3ReclaimProgressReadsNoStoreLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, 256*1024, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	for i := uint32(0); i < 8; i++ {
		if _, err := s.Write(i, blk(byte(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	before := s.ReclaimProgress()
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	got := make(chan ReclaimProgress, 1)
	go func() { got <- s.ReclaimProgress() }()
	var after ReclaimProgress
	select {
	case after = <-got:
	case <-time.After(2 * time.Second):
		s.mu.Unlock()
		t.Fatal("ReclaimProgress waited for the store lock")
	}
	s.mu.Unlock()
	if after.ReclaimedBytes <= before.ReclaimedBytes || after.ExtentBytes < before.ExtentBytes+8*4096 || after.Advances < 2 || after.Phase != "idle" {
		t.Fatalf("progress across a drain of 8 blocks in 4-block batches: before %+v after %+v", before, after)
	}
}

// A checkpoint held below the batch (here by an active recycle floor) does
// not make a drain repeat the same batch: the pass moves past it, writes
// every entry to the extent once (as a whole-map cycle did) and ends, with
// the checkpoint at the floor. A Recover starts the pass over.
func TestWALStoreV3HeldCheckpointEndsTheDrain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, 256*1024, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	for i := uint32(0); i < 12; i++ {
		if _, err := s.Write(i, blk(byte(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	s.SetRecycleFloorSource(&fakeRecycleFloorSource{floor: 6, anyActive: true})
	// The drain's own loop (flushOnceInternal's), bounded on this goroutine: a
	// pass that repeats its batch fails here instead of hanging the package.
	p := flushPass{limit: math.MaxUint64}
	ended := false
	for i := 0; i < 64 && !ended; i++ {
		r, err := s.flusher.flushCycle(false, p)
		if err != nil {
			t.Fatal(err)
		}
		ended = !r.more
		p = r.next(r.frontier)
	}
	if !ended {
		t.Fatal("a drain held by the recycle floor did not end within 64 cycles")
	}
	if cp := s.CheckpointLSN(); cp != 6 {
		t.Fatalf("checkpoint=%d, want the floor 6", cp)
	}
	for i := uint32(0); i < 12; i++ {
		if got, err := s.readFromExtent(i); err != nil || !bytes.Equal(got, blk(byte(i+1))) {
			t.Fatalf("LBA %d not in the extent after a held drain: %v", i, err)
		}
		if got, err := s.Read(i); err != nil || !bytes.Equal(got, blk(byte(i+1))) {
			t.Fatalf("LBA %d: %v", i, err)
		}
	}
	// A pass position from another recovery lifetime is not trusted.
	r, err := s.flusher.flushCycle(false, flushPass{after: 11, gen: s.v3.recoverGen.Load() + 1, limit: math.MaxUint64})
	if err != nil || r.last == 0 || r.last > 11 { // a trusted stale position would take only LSN 12
		t.Fatalf("a stale pass position: last=%d err=%v, want the pass to restart at the oldest dirty entry", r.last, err)
	}
}

// A checkpoint held below a pass and then released jumps past entries the
// pass wrote in earlier cycles: every dirty entry at or below the new
// checkpoint retires with it (not only the jumping cycle's batch), and the
// held blocks read back right after the writer reuses their WAL slots.
func TestWALStoreV3HeldThenJumpRetiresEveryEntryBelowTheCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, 256*1024, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	for i := uint32(0); i < 12; i++ { // LSNs 1..12
		if _, err := s.Write(i, blk(byte(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	// Held at 6: a pass writes every entry to the extent, 7..12 stay dirty.
	s.SetRecycleFloorSource(&fakeRecycleFloorSource{floor: 6, anyActive: true})
	p := flushPass{limit: math.MaxUint64}
	ended := false
	for i := 0; i < 64 && !ended; i++ { // bounded: a pass that repeats its batch fails below
		r, err := s.flusher.flushCycle(false, p)
		if err != nil {
			t.Fatal(err)
		}
		ended = !r.more
		p = r.next(math.MaxUint64) // after the last cycle: the run loop's position after the held pass
	}
	if !ended {
		t.Fatal("the held pass did not end within 64 cycles")
	}
	if cp := s.CheckpointLSN(); cp != 6 || s.dm.len() != 6 {
		t.Fatalf("held pass: checkpoint=%d dirty=%d, want 6 and 6", cp, s.dm.len())
	}
	// The hold ends; new writes 13..16 and a cycle after the held pass's
	// position: its batch is 13..16 alone, and the checkpoint jumps to 16.
	s.SetRecycleFloorSource(nil)
	for i := uint32(20); i < 24; i++ {
		if _, err := s.Write(i, blk(byte(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.flusher.flushCycle(false, p); err != nil {
		t.Fatal(err)
	}
	cp := s.CheckpointLSN()
	for _, e := range s.dm.snapshot() {
		if e.LSN <= cp {
			t.Fatalf("checkpoint %d jumped past a dirty entry left below it: LBA %d LSN %d", cp, e.LBA, e.LSN)
		}
	}
	if cp != 16 {
		t.Fatalf("checkpoint after the hold: %d, want 16", cp)
	}
	// Reuse every WAL slot several times over, then read the held blocks.
	for n := 0; n < 400; n++ {
		lba := uint32(30 + n%30)
		if _, err := s.Write(lba, blk(byte(n))); err != nil {
			t.Fatalf("write %d: %v", n, err)
		}
		if n%20 == 19 {
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := s.flusher.flushOnce(); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i := uint32(0); i < 12; i++ {
		if got, err := s.Read(i); err != nil || !bytes.Equal(got, blk(byte(i+1))) {
			t.Fatalf("held LBA %d after its WAL slot was reused: err=%v", i, err)
		}
	}
}

// The checkpoint's steps are timed where they happen: a drain on an owned
// map store records each one (with the bytes the writing steps wrote), and
// a checkpoint waiting for the leader role shows that step in progress.
func TestWALStoreV3CheckpointStepsAreTimed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, 256*1024, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	for i := uint32(0); i < 8; i++ {
		if _, err := s.Write(i, blk(byte(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	st := s.CheckpointPersistence().CheckpointSteps
	for _, step := range []string{"hooks", "map_write", "map_fsync", "leader_wait", "store_lock_wait", "slot_write", "slot_fsync", "retire"} {
		if st.Count[step] == 0 {
			t.Fatalf("step %s not recorded: %+v", step, st)
		}
	}
	if st.Bytes["map_write"] == 0 || st.Bytes["slot_write"] == 0 || st.Step != "" {
		t.Fatalf("bytes or a step left in progress: %+v", st)
	}
	if _, err := s.Write(20, blk(20)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
}

// A checkpoint waiting for the leader role shows that step in progress. It
// runs in a bounded child process: the drain worker is always received
// (joined) before the store's cleanup, and a worker that never ends is
// killed with the child at the bound instead of racing that cleanup.
func TestWALStoreV3CheckpointLeaderWaitIsVisible(t *testing.T) {
	if !inBoundedChild(t) {
		if err := runBoundedChild(t.Name(), 20*time.Second); err != nil {
			t.Fatal(err)
		}
		return
	}
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, 256*1024, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	if _, err := s.Write(20, blk(20)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	s.v3.syncMu.Lock() // the leader role, held elsewhere
	done := make(chan error, 1)
	go func() { done <- s.flusher.flushOnce() }()
	var seen CheckpointStepStatus
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if seen = s.CheckpointPersistence().CheckpointSteps; seen.Step == "leader_wait" && !seen.Since.IsZero() {
			break
		}
	}
	s.v3.syncMu.Unlock()
	drainErr := <-done // joined on every path; the parent bounds the child
	if seen.Step != "leader_wait" || seen.Since.IsZero() {
		t.Fatalf("a checkpoint waiting for the leader role: %+v", seen)
	}
	if drainErr != nil {
		t.Fatal(drainErr)
	}
}

// The production drain (flushOnce) under a held checkpoint ends, with the
// checkpoint at the floor and every entry in the extent. It runs in a
// bounded child process: a drain that repeats its batch is killed at the
// bound and reported, not left to hang the package.
func TestWALStoreV3HeldDrainEndsInTheProductionDrain(t *testing.T) {
	if !inBoundedChild(t) {
		if err := runBoundedChild(t.Name(), 20*time.Second); err != nil {
			t.Fatal(err)
		}
		return
	}
	path := filepath.Join(t.TempDir(), "volume")
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, 256*1024, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	for i := uint32(0); i < 12; i++ {
		if _, err := s.Write(i, blk(byte(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	s.SetRecycleFloorSource(&fakeRecycleFloorSource{floor: 6, anyActive: true})
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if cp := s.CheckpointLSN(); cp != 6 {
		t.Fatalf("checkpoint=%d, want the floor 6", cp)
	}
	for i := uint32(0); i < 12; i++ {
		if got, err := s.readFromExtent(i); err != nil || !bytes.Equal(got, blk(byte(i+1))) {
			t.Fatalf("LBA %d not in the extent after a held drain: %v", i, err)
		}
	}
}

// measuredSleep is the median time a sleep of d actually takes on this host.
func measuredSleep(d time.Duration) time.Duration {
	var got [9]time.Duration
	for i := range got {
		start := time.Now()
		time.Sleep(d)
		got[i] = time.Since(start)
	}
	sort.Slice(got[:], func(i, j int) bool { return got[i] < got[j] })
	return got[len(got)/2]
}
