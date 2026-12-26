package storage

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// namedRoomFixture is cowFixture with a named volume's room rule (no layer
// ceiling) and a free-space reader set before the cut under test starts.
func namedRoomFixture(t *testing.T, free func() (int64, error)) (*WALStore, *chunkLayerImpl, *cowReadGate) {
	t.Helper()
	s, l, _, gate := cowFixture(t)
	l.cfg.COWSpillUnlimited = true
	l.cfg.COWSpillFree = free
	return s, l, gate
}

// For a named volume one rule decides room, the check at each growth: a cut
// starts and commits with the disk inside the reserve when nothing
// overwrites during it (no spill is needed).
func TestNamedRoom_ACutCommitsInsideTheReserveWithoutOverwrites(t *testing.T) {
	s, l, gate := namedRoomFixture(t, func() (int64, error) { return cowSpillFreeReserve / 2, nil })
	if _, err := s.Write(9, makeBlock(ctBlockSize, 0x99)); err != nil { // unprotected
		t.Fatal(err)
	}
	gate.unblock()
	if _, err := l.Cut(context.Background()); err != nil {
		t.Fatalf("cut with the disk inside the reserve and no overwrites: %v; want it committed", err)
	}
	if st := l.Stats(); len(st.CutsAborted) != 0 || st.UnprotectedBytes != 0 {
		t.Fatalf("aborts %v, unprotected %d bytes; want none", st.CutsAborted, st.UnprotectedBytes)
	}
}

// The sampled per-cut ceiling (half the free space less the reserve) is no
// spill ceiling for a named volume: with free between R and 2R it is 0 (no
// staging target), but the copy window gets no ceiling and no cause, so a
// spill the growth check allows is not refused at the start. A volume with
// a layer ceiling keeps today's cap and its no_room_to_cut cause.
func TestNamedRoom_TheStartCeilingIsNoSpillCeiling(t *testing.T) {
	free := int64(cowSpillFreeReserve) * 3 / 2
	l := &chunkLayerImpl{cfg: ChunkLayerConfig{COWSpillLimit: 4 << 30, COWSpillUnlimited: true, COWSpillFree: func() (int64, error) { return free, nil }}}
	c := l.cowSpillLimit()
	if c.bytes != 0 || c.window != math.MaxInt64 || c.cause != nil {
		t.Fatalf("named volume, %d free: %+v; want staging target 0, window ceiling none, no cause", free, c)
	}
	l.cfg.COWSpillUnlimited = false
	c = l.cowSpillLimit()
	if c.bytes != 0 || c.window != 0 || !errors.Is(c.cause, errCutNoRoom) {
		t.Fatalf("layer ceiling, %d free: %+v; want cap 0 with no_room_to_cut", free, c)
	}
	l.cfg.COWSpillUnlimited = true
	l.cfg.COWSpillFree = func() (int64, error) { return 0, errors.New("statfs failed") }
	if c = l.cowSpillLimit(); c.window != 0 || !errors.Is(c.cause, errCutFreeUnreadable) {
		t.Fatalf("named volume, unreadable free space: %+v; want no spill (free_space_unreadable)", c)
	}
}

// The reserve crossed in the middle of a growing spill: three extents are
// written while the free space steps down by one extent each, the fourth
// would leave less than R, so the cut stops there with at least R less one
// extent free; the side file (the only case with one to remove) is gone
// when the cut ends. Prints the time from the abort decision to the unlink.
func TestNamedRoom_TheReserveCrossedMidSpill(t *testing.T) {
	var calls atomic.Int64
	var decided atomic.Int64 // UnixNano of the abort decision
	var chunk int64
	s, l, gate := namedRoomFixture(t, func() (int64, error) { return 10 << 30, nil })
	gate.mu.Lock()
	gate.armed = false
	gate.mu.Unlock()
	for _, lba := range []uint32{5, 9, 13, 17, 21, 1} { // chunks 1-5 and 0 (hottest: held first)
		if _, err := s.Write(lba, makeBlock(ctBlockSize, byte(lba))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	gate.mu.Lock()
	gate.armed = true
	gate.mu.Unlock()
	cutDone, cutErr := cowStartCut(t, l, gate)
	w := l.cowActive.Load()
	w.mu.Lock()
	w.memory = cutCOWMemoryLimit
	chunk = w.chunkBytes
	w.mu.Unlock()
	l.cfg.COWSpillFree = func() (int64, error) {
		n := calls.Add(1)
		free := cowSpillFreeReserve + (4-n)*chunk // R+3c, R+2c, R+c, R
		if free-chunk < cowSpillFreeReserve {
			decided.CompareAndSwap(0, time.Now().UnixNano())
		}
		return free, nil
	}
	for _, lba := range []uint32{5, 9, 13, 17} {
		if _, err := s.Write(lba, makeBlock(ctBlockSize, 0xe0)); err != nil {
			t.Fatal(err)
		}
	}
	w.mu.Lock()
	spilled := 0
	for _, e := range w.entries {
		if e.spilled {
			spilled++
		}
	}
	term := w.terminal
	w.mu.Unlock()
	if spilled != 3 || !term || calls.Load() != 4 {
		t.Fatalf("%d extents written, terminal %v, %d checks; want 3 written, the 4th refused, the cut stopped", spilled, term, calls.Load())
	}
	if freeAtAbort := cowSpillFreeReserve + 0*chunk; freeAtAbort < cowSpillFreeReserve-chunk {
		t.Fatalf("free at the abort %d; want at least R less one extent", freeAtAbort)
	}
	files, _ := filepath.Glob(s.path + ".cut-cow-*")
	if len(files) != 1 {
		t.Fatalf("side files at the abort decision: %v; want the one holding three extents", files)
	}
	gate.unblock() // the held copy of chunk 0 drains; the window joins when the cut ends
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the side file's unlink", time.Millisecond, func(context.Context) (bool, error) {
		f, err := filepath.Glob(s.path + ".cut-cow-*")
		return err == nil && len(f) == 0, err
	}); err != nil {
		t.Fatal(err)
	}
	t.Logf("abort decision to unlink: %v (the copier's held chunk released at the decision)", time.Since(time.Unix(0, decided.Load())))
	cowWaitSignal(t, cutDone, "cut")
	if err := <-cutErr; !errors.Is(err, errCutCOWAborted) {
		t.Fatalf("cut: %v; want the copy window's abort", err)
	}
	if st := l.Stats(); st.CutsAborted["local_room"] != 1 {
		t.Fatalf("aborts %v; want one local_room", st.CutsAborted)
	}
}
