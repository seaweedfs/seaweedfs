package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"
)

// heldLogTest is a store and the entries it was given since its last BASE.
type heldLogTest struct {
	*WALStore
	t    *testing.T
	path string
	log  map[uint64]RecoveryEntry
}

// served is what the store's log says it holds, checked against what it was
// given: a scan delivers all of it from S and from any later LSN, and nothing
// from an earlier one.
func (h *heldLogTest) served(from ...uint64) (first, last uint64) {
	h.t.Helper()
	_, first, last = h.Boundaries()
	for _, lsn := range append(from, first) {
		lsn = max(lsn, first, 1)
		err := h.ScanLBAs(lsn, func(e RecoveryEntry) error {
			if want := h.log[e.LSN]; e.LSN != lsn || e.LBA != want.LBA || !bytes.Equal(e.Data, want.Data) {
				return fmt.Errorf("LSN %d for block %d (%x), want LSN %d for block %d (%x)", e.LSN, e.LBA, e.Data[0], lsn, h.log[lsn].LBA, h.log[lsn].Data[:1])
			}
			lsn++
			return nil
		})
		if err != nil || lsn <= last {
			h.t.Fatalf("a scan of a log that holds %d to %d ended before %d: %v", first, last, lsn, err)
		}
	}
	if first > 0 {
		h.recycled(first - 1)
	}
	return first, last
}

func (h *heldLogTest) recycled(from uint64) {
	h.t.Helper()
	n := 0
	if err := h.ScanLBAs(from, func(RecoveryEntry) error { n++; return nil }); !errors.Is(err, ErrWALRecycled) || n != 0 {
		h.t.Fatalf("a scan from %d delivered %d entries and ended with %v; want none, and a recycled log", from, n, err)
	}
}

func (h *heldLogTest) write(lba uint32, fill ...byte) {
	h.t.Helper()
	var blocks [][]byte
	for _, b := range fill {
		blocks = append(blocks, blk(b))
	}
	lsns, err := h.WriteBatch(lba, blocks)
	if err != nil {
		h.t.Fatal(err)
	}
	for i, lsn := range lsns {
		h.log[lsn] = RecoveryEntry{LSN: lsn, LBA: lba + uint32(i), Data: blocks[i]}
	}
}

func (h *heldLogTest) checkpoint() {
	h.t.Helper()
	if _, err := h.Sync(); err != nil {
		h.t.Fatal(err)
	}
	if err := h.flusher.flushOnce(); err != nil {
		h.t.Fatal(err)
	}
	if cp, end := h.CheckpointLSN(), h.NextLSN()-1; cp != end && len(h.log) > 0 { // a BASE alone waits for a write
		h.t.Fatalf("setup: checkpoint %d, want %d", cp, end)
	}
}

// rebuild installs a BASE at baseLSN, with entries behind it.
func (h *heldLogTest) rebuild(baseLSN uint64, id byte, entries int) {
	h.t.Helper()
	i := beginV3(h.t, h.WALStore, baseLSN, [16]byte{id})
	clear(h.log)
	errs := []error{i.WriteBase(1, blk(id))}
	for n := range uint64(entries) {
		lsn := baseLSN + 1 + n
		errs = append(errs, i.ApplyInstallEntry(2, blk(id), lsn))
		h.log[lsn] = RecoveryEntry{LSN: lsn, LBA: 2, Data: blk(id)}
	}
	if err := errors.Join(append(errs, i.MarkBaseComplete())...); err != nil {
		h.t.Fatal(err)
	}
}

func newHeldLogTest(t *testing.T, ring uint64) *heldLogTest {
	t.Helper()
	h := &heldLogTest{t: t, path: filepath.Join(t.TempDir(), "mapped.v3"), log: map[uint64]RecoveryEntry{}}
	s, err := createMappedWALStoreV3ForTest(h.path, 4096, v3TestBlock, ring, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	h.WALStore = s
	t.Cleanup(func() { crashRecoveryHardeningStore(t, h.WALStore) })
	return h
}

// Whatever a store has gone through, its log serves each entry that it says it
// holds, as it was written, and that is nearly a ring full once it has written
// one. Mutants: marks that outlive their bytes, an earlier run or a BASE.
func TestTheLogServesWhatItsRingStillHolds(t *testing.T) {
	const ring, held = v3TestWAL, 8 // it has room for 15 blocks; a lap ends with a gap, and a record goes as a whole
	for seed := int64(1); seed <= 6; seed++ {
		rnd, h := rand.New(rand.NewSource(seed)), newHeldLogTest(t, ring)
		since := uint64(1) // the first LSN after the last restart or BASE
		for step := 0; step < 300; step++ {
			switch k := rnd.Intn(100); {
			case k < 70:
				fill := make([]byte, 1+rnd.Intn(3))
				rnd.Read(fill)
				if h.walUsedFraction() > 0.6 {
					h.checkpoint()
				}
				h.write(uint32(rnd.Intn(4000)), fill...)
			case k < 96:
				h.checkpoint()
			case k < 98:
				h.WALStore = reopenMappedV3(t, h.WALStore, h.path)
				since = h.NextLSN()
			default:
				base := h.NextLSN() - 1 + uint64(rnd.Intn(2))*7
				h.rebuild(base, byte(1+rnd.Intn(255)), rnd.Intn(2))
				since = base + 1
			}
			first, last := h.served(uint64(rnd.Intn(int(h.NextLSN()) + 1)))
			if want := max(last-min(last, held), since); first > want {
				t.Fatalf("seed %d step %d: the log holds %d to %d, want it to hold %d", seed, step, first, last, want)
			}
		}
	}
}

// The checkpoint releases an entry, and the log still serves it; so it does
// after a restart if the checkpoint keeps it (a retention window).
func TestTheLogServesWhatTheCheckpointReleased(t *testing.T) {
	for keep, afterRestart := range map[uint64]uint64{0: 6, 2: 4} {
		h := newHeldLogTest(t, v3TestWAL)
		h.recycled(0) // no entry has it, not even in an empty log
		h.SetRecoveryRetentionLSNs(keep)
		for lba := range byte(5) {
			h.write(uint32(lba), lba+1)
		}
		h.checkpoint()
		if first, last := h.served(3); first != 1 || last != 5 {
			t.Fatalf("keep %d: the log holds %d to %d, want 1 to 5", keep, first, last)
		}
		restarted := func(how string) {
			t.Helper()
			if first, last := h.served(); first != afterRestart || last != 5 {
				t.Fatalf("keep %d, %s: the log holds %d to %d, want %d to 5", keep, how, first, last, afterRestart)
			}
		}
		if _, err := h.Recover(); err != nil {
			t.Fatal(err)
		}
		restarted("recovered in place")
		h.WALStore = reopenMappedV3(t, h.WALStore, h.path)
		restarted("after a restart")
		h.write(5, 6)
		h.AdvanceWALTail(6)
		if first, last := h.served(); first != 6 || last != 6 {
			t.Fatalf("keep %d, tail at 6: the log holds %d to %d, want only 6", keep, first, last)
		}
		h.recycled(5)
	}
}

// What a BASE replaced is not served again: not when it ends where the log
// does, not when a checkpoint has retired it, and not after a restart.
func TestTheLogServesNothingThatABaseReplaced(t *testing.T) {
	h := newHeldLogTest(t, v3TestWAL)
	h.rebuild(4, 9, 0)
	if first, last := h.served(); first != 5 || last != 4 {
		t.Fatalf("an empty store that took a BASE: the log holds %d to %d, want none, from 5", first, last)
	}
	h = newHeldLogTest(t, v3TestWAL)
	h.write(1, 1, 2, 3, 4)
	h.rebuild(4, 9, 1)
	want := func(when string) {
		t.Helper()
		if first, last := h.served(); first != 5 || last != h.NextLSN()-1 {
			t.Fatalf("%s: the log holds %d to %d, want it from 5", when, first, last)
		}
	}
	want("installed")
	h.write(3, 6)
	h.checkpoint()
	h.write(3, 7)
	h.checkpoint()
	if d := h.v3.pub.current(); d.BaseState != BaseNone {
		t.Fatalf("setup: BASE state %d, want it retired", d.BaseState)
	}
	want("retired")
}

// The frontier of a store can be set further on (a copy that starts from the
// remote one). The log then serves nothing from before that gap.
func TestTheLogServesNothingFromBeforeAGap(t *testing.T) {
	h := newHeldLogTest(t, v3TestWAL)
	h.write(1, 1, 2, 3)
	h.checkpoint()
	if err := h.SeedChunkFrontier(9); err != nil {
		t.Fatal(err)
	}
	if first, last := h.served(); first != 10 || last != 9 {
		t.Fatalf("after the gap: the log holds %d to %d, want none, from 10", first, last)
	}
	h.write(1, 4)
	if first, last := h.served(); first != 10 || last != 10 {
		t.Fatalf("one entry later: the log holds %d to %d, want 10 to 10", first, last)
	}
	at, _ := h.v3.w.heldAtV3(10)
	if got, _, err := readCatchUpV3(h.fd, h.v3.pub.current(), at, 9, 11); !isWALCorrupt(err) || len(got) != 0 {
		t.Fatalf("a read for LSN 9 that finds 10: %d entries, %v; want none, and an integrity failure", len(got), err)
	}
}

// The writer comes round to the entries that a scan reads: the scan delivers
// no byte of what it read, whether the read or its check came after.
func TestAScanThatTheWriterOvertakesFindsTheLogRecycled(t *testing.T) {
	for _, afterRead := range []bool{false, true} {
		h := newHeldLogTest(t, v3TestWAL)
		h.write(1, 1, 2, 3)
		h.checkpoint()
		lap := func() {
			h.v3.testScanBeforeRead, h.v3.testScanRead = nil, nil
			for i := range byte(16) {
				h.write(8, i)
				h.checkpoint()
			}
		}
		if afterRead {
			h.v3.testScanRead = lap
		} else {
			h.v3.testScanBeforeRead = lap
		}
		h.recycled(2)
		if first, _ := h.served(); first <= 4 {
			t.Fatalf("setup: the log still holds %d", first)
		}
	}
}

// A long scan reads the log in parts, and keeps one of them in memory. Damage,
// a writer that comes round, or a BASE that replaces the log ends it at a part.
func TestAScanReadsALongLogInParts(t *testing.T) {
	const blocks = 64 // a record of 256 KiB
	perPart := uint64((catchUpReadV3 + blocks*v3TestBlock) / v3TestBlock)
	var h *heldLogTest
	fill := func() {
		h = newHeldLogTest(t, 3*catchUpReadV3)
		for i := range 40 {
			h.write(uint32(i*blocks), bytes.Repeat([]byte{byte(i + 1)}, blocks)...)
			if i%8 == 7 {
				h.checkpoint()
			}
		}
	}
	fill()
	var last, parts uint64
	scan := func(second func()) error {
		last, parts = 0, 0
		seen := uint64(0)
		h.v3.testScanRead = func() {
			if last-seen > perPart {
				t.Errorf("a part of %d entries, want at most %d", last-seen, perPart)
			}
			if seen, parts = last, parts+1; parts == 2 && second != nil {
				second()
			}
		}
		defer func() { h.v3.testScanRead = nil }()
		return h.ScanLBAs(1, func(e RecoveryEntry) error {
			if e.LSN != last+1 || !bytes.Equal(e.Data, h.log[e.LSN].Data) {
				return fmt.Errorf("LSN %d after %d", e.LSN, last)
			}
			last = e.LSN
			return nil
		})
	}
	if err := scan(nil); err != nil || last != 40*blocks || parts < 3 {
		t.Fatalf("the scan ended at %d of %d in %d parts: %v", last, 40*blocks, parts, err)
	}
	overtake := func() {
		h.v3.w.mu.Lock()
		defer h.v3.w.mu.Unlock()
		h.v3.w.held.overwrite(h.v3.w.held.written + 3*catchUpReadV3)
	}
	if _, err := h.fd.WriteAt([]byte{0xff, 0xff}, recordOffsetHeld(t, h, 20*blocks+1)+200); err != nil {
		t.Fatal(err)
	}
	if err := scan(nil); !isWALCorrupt(err) || last == 0 || last > 20*blocks || parts != 2 {
		t.Fatalf("a scan over a damaged LSN %d ended at %d in part %d: %v; want an integrity failure after the first part", 20*blocks+1, last, parts, err)
	}
	replace := func() { h.rebuild(h.NextLSN()-1, 1, 1) }
	for how, second := range []func(){overtake, replace} {
		fill()
		if err := scan(second); !errors.Is(err, ErrWALRecycled) || last == 0 || parts != 2 {
			t.Fatalf("a scan whose log is overtaken (0) or replaced (1) in its second part, %d, ended at %d in part %d: %v; want a recycled log after the first part", how, last, parts, err)
		}
	}
}

// A recovery in place can drop entries that a scan has delivered. The scan does
// not end as complete then, whether the recovered log ends below them or above.
func TestAScanWhoseDeliveredEntriesARecoveryDropsFails(t *testing.T) {
	const blocks, kept = 64, 3 * 64
	for _, rewritten := range []int{0, 30} {
		h := newHeldLogTest(t, 3*catchUpReadV3)
		for i := range 40 {
			h.write(uint32(i*blocks), bytes.Repeat([]byte{byte(i + 1)}, blocks)...)
		}
		last, parts := uint64(0), 0
		h.v3.testScanRead = func() {
			if parts++; parts != 2 {
				return
			}
			if _, err := h.fd.WriteAt([]byte{0xff, 0xff}, recordOffsetHeld(t, h, kept+1)+200); err != nil {
				t.Fatal(err)
			}
			if r, err := h.Recover(); err != nil || r != kept || last <= kept {
				t.Fatalf("setup: recovered up to %d, want %d, with %d delivered: %v", r, kept, last, err)
			}
			for i := range rewritten {
				h.write(uint32(i*blocks), bytes.Repeat([]byte{0xee}, blocks)...)
			}
		}
		err := h.ScanLBAs(1, func(e RecoveryEntry) error { last = e.LSN; return nil })
		if err == nil || parts != 2 {
			t.Fatalf("%d records rewritten: the scan ended after LSN %d in part %d with %v; want it to fail", rewritten, last, parts, err)
		}
	}
}

// A record near the end of the cursor range is whole until the ring is written over.
func TestTheLogHoldsARecordNearTheLastCursor(t *testing.T) {
	const at = uint64(counterMaxV3) - 10000
	h := heldLogV3{size: v3TestWAL, written: at + 4166}
	if !h.whole(at) {
		t.Fatal("an intact record near the last cursor counts as written over")
	}
	h.written = 2 * v3TestWAL
	if h.whole(v3TestWAL - 1) {
		t.Fatal("a record that lost a byte counts as whole")
	}
}

// recordOffsetHeld is where in the file the record that starts with lsn is.
func recordOffsetHeld(t *testing.T, h *heldLogTest, lsn uint64) int64 {
	t.Helper()
	d := h.v3.pub.current()
	at, ok := h.v3.w.heldAtV3(lsn)
	if !ok {
		t.Fatalf("the log does not hold %d", lsn)
	}
	var off int64
	if _, _, err := walkWALV3(t.Context(), h.fd, d, at, at+d.WALSize, func(e walEntryV3, _ uint64) bool {
		off = int64(d.WALOffset + e.LogicalStart%d.WALSize)
		return e.LSN < lsn
	}); err != nil {
		t.Fatal(err)
	}
	return off
}
