package storage

// The flusher lands neighbouring zero
// blocks as one hole. A block with a newer write, or one that is not part of
// the pass, keeps its bytes; a hole that fails is written as zeros. Where the
// system has no holes, every hole fails.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const (
	sbLongestRun = 64 // blocks, as many as there are extent locks
	sbRunFirst   = 16 // the tests trim these blocks: more than one run
	sbRunBlocks  = 96
)

// sbRunVolume is a volume of 256 blocks, all with content: local, or only in
// the store. want is what each block must hold.
type sbRunVolume struct {
	t     *testing.T
	s     *WALStore
	f     *fakeChunkRemote // nil: local
	path  string
	crash func()
	epoch uint64
	want  [256]byte
}

func sbRunOpen(t *testing.T, inStore bool) *sbRunVolume {
	t.Helper()
	v := &sbRunVolume{t: t, path: filepath.Join(t.TempDir(), "vol.bin"), epoch: 2}
	v.s, v.crash = sbStore(t, v.path, uint32(len(v.want)))
	if inStore {
		v.f = sbSeeded(t, uint32(len(v.want)))
		sbStartFromImage(t, v.s, v.f)
	} else {
		sbFill(t, v.s, 0, uint32(len(v.want)/ctChunkBlocks))
		mustSyncFlush(t, v.s)
	}
	for b := range v.want {
		v.want[b] = sbByte(uint32(b))
	}
	return v
}

func (v *sbRunVolume) write(lba uint32, fill byte) {
	v.t.Helper()
	if _, err := v.s.Write(lba, makeBlock(ctBlockSize, fill)); err != nil {
		v.t.Fatal(err)
	}
	if _, err := v.s.Sync(); err != nil {
		v.t.Fatal(err)
	}
	v.want[lba] = fill
}

// zero writes zeros to n blocks as one record, as a trim does.
func (v *sbRunVolume) zero(first, n uint32) {
	v.t.Helper()
	blocks := make([][]byte, n)
	for i := range blocks {
		blocks[i] = make([]byte, ctBlockSize)
		v.want[first+uint32(i)] = 0
	}
	if _, err := v.s.WriteBatch(first, blocks); err != nil {
		v.t.Fatal(err)
	}
	if _, err := v.s.Sync(); err != nil {
		v.t.Fatal(err)
	}
}

func (v *sbRunVolume) flush() {
	v.t.Helper()
	if err := v.s.flusher.flushOnce(); err != nil {
		v.t.Fatal(err)
	}
}

func (v *sbRunVolume) check(when string) {
	v.t.Helper()
	for b, fill := range v.want {
		got, err := v.s.Read(uint32(b))
		if err != nil {
			v.t.Fatalf("%s: read of block %d: %v", when, b, err)
		}
		if !bytes.Equal(got, makeBlock(ctBlockSize, fill)) {
			v.t.Fatalf("%s: block %d reads %#x, want %#x", when, b, got[0], fill)
		}
	}
}

// all checks now, after a kill and the replay, and after what the replay left
// has landed.
func (v *sbRunVolume) all() {
	v.t.Helper()
	v.check("after the pass")
	v.crash()
	if v.f == nil {
		v.s, v.crash = reopen(v.t, v.path, sbOn)
	} else {
		v.epoch++
		v.s, _, v.crash = sbAttachAgain(v.t, v.path, v.f, ctConfig(v.epoch))
	}
	v.check("after a kill and the replay")
	v.flush()
	v.check("after the next pass")
}

// spans checks every hole of the pass: at most sbLongestRun blocks, and only
// blocks that are zero in the newest version. then runs inside each hole's
// step.
func (v *sbRunVolume) spans(then func(n int) error) *int {
	holes := new(int)
	v.s.testBeforeHole = func(first, blocks uint64) error {
		if blocks == 0 || blocks > sbLongestRun {
			v.t.Errorf("a hole of %d blocks at %d, want 1 to %d", blocks, first, sbLongestRun)
		}
		for b := first; b < first+blocks; b++ {
			if v.want[b] != 0 {
				v.t.Errorf("a hole of %d blocks at %d goes over block %d, which holds %#x", blocks, first, b, v.want[b])
			}
		}
		*holes++
		if then == nil {
			return nil
		}
		return then(*holes)
	}
	return holes
}

// A newer write arrives after the pass has chosen its blocks and before it
// looks whether each is still the newest.
func TestSpaceBack_ARunKeepsANewerWriteBeforeTheCheck(t *testing.T) {
	for _, at := range []uint32{sbRunFirst, sbRunFirst + 31, sbRunFirst + sbLongestRun - 1, sbRunFirst + sbRunBlocks - 1} {
		t.Run(fmt.Sprintf("block %d", at), func(t *testing.T) {
			v := sbRunOpen(t, false)
			v.spans(nil)
			v.zero(sbRunFirst, sbRunBlocks)
			v.s.flusher.afterSnapshotForTest = sync.OnceFunc(func() { v.write(at, 0xAB) })
			v.flush()
			v.all()
		})
	}
}

// A newer write arrives after that look and before the hole: the hole lies
// under it, and the record is still in the log.
func TestSpaceBack_ARunKeepsANewerWriteBeforeTheHole(t *testing.T) {
	for _, at := range []uint32{sbRunFirst, sbRunFirst + 31, sbRunFirst + sbLongestRun - 1} {
		t.Run(fmt.Sprintf("block %d", at), func(t *testing.T) {
			v := sbRunOpen(t, false)
			newer := func(n int) error {
				if n == 1 {
					v.write(at, 0xAC)
				}
				return nil
			}
			holes := v.spans(newer)
			v.zero(sbRunFirst, sbRunBlocks)
			v.flush()
			if *holes == 0 {
				t.Fatal("setup: the pass made no hole")
			}
			v.all()
		})
	}
}

// Blocks between the zeros that are not zero: one landed long ago, one written
// before the zeros in the same pass, one after them in the same pass, and one
// inside the record of the zeros. No hole goes over any of them.
func TestSpaceBack_ARunStopsAtAGap(t *testing.T) {
	v := sbRunOpen(t, false)
	v.spans(nil)
	v.write(60, 0xB1)
	v.zero(sbRunFirst, 24) // 16 to 39; 40 stays as it was
	v.zero(41, 19)         // 41 to 59; 60 is in the log already
	v.zero(61, 19)         // 61 to 79
	v.write(70, 0xB2)
	mixed := make([][]byte, 32) // 80 to 111, one record, 90 is not zero
	for i := range mixed {
		mixed[i] = make([]byte, ctBlockSize)
		v.want[80+i] = 0
	}
	mixed[10] = makeBlock(ctBlockSize, 0xB3)
	v.want[90] = 0xB3
	if _, err := v.s.WriteBatch(80, mixed); err != nil {
		t.Fatal(err)
	}
	if _, err := v.s.Sync(); err != nil {
		t.Fatal(err)
	}
	v.flush()
	v.all()
}

// Reads of the trimmed blocks and a fetch of their neighbours run beside the
// pass, on a volume whose chunks are only in the store.
func TestSpaceBack_ReadsAndAFetchBesideARun(t *testing.T) {
	v := sbRunOpen(t, true)
	v.spans(nil)
	v.zero(sbRunFirst, sbRunBlocks+2) // the last chunk only in part
	stop, errs := make(chan struct{}), make(chan error, 5)
	var wg sync.WaitGroup
	for r := uint32(0); r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := r; ; i += 7 {
				select {
				case <-stop:
					return
				default:
				}
				b := sbRunFirst + i%(sbRunBlocks+2)
				if got, err := v.s.Read(b); err != nil || !bytes.Equal(got, make([]byte, ctBlockSize)) {
					errs <- fmt.Errorf("block %d beside the pass: %v, %#x", b, err, got[:min(1, len(got))])
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		b := uint32(sbRunFirst + sbRunBlocks + 2) // its chunk is fetched for it
		if got, err := v.s.Read(b); err != nil || !bytes.Equal(got, makeBlock(ctBlockSize, v.want[b])) {
			errs <- fmt.Errorf("the fetched neighbour, block %d: %v", b, err)
		}
	}()
	v.flush()
	close(stop)
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	v.all()
}

// sbFillMeets lets a fetched block meet a landing: after the zeros of the block, before
// the mark that says it is local.
type sbFillMeets struct {
	sbSeen
	meets func(lba uint32)
}

func (m *sbFillMeets) OnExtentWrite(lba uint32, data []byte) error {
	m.meets(lba)
	return m.sbSeen.OnExtentWrite(lba, data)
}

// sbInstallWaits: a goroutine is inside installFetchedBlock and waits there for the
// block's extent lock.
func sbInstallWaits() bool {
	buf := make([]byte, 4<<20)
	for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(g, ".installFetchedBlock(") && strings.Contains(g, "sync.(*RWMutex).Lock(") {
			return true
		}
	}
	return false
}

// A block that was fetched from the store arrives when the hole is made and its
// block is not yet marked as local. It waits for the landing to end and is then
// left out: the older content does not come back under the zeros.
func TestSpaceBack_AFetchedBlockWaitsForTheHoleAndItsMark(t *testing.T) {
	v := sbRunOpen(t, true)
	l := v.s.chunk.Load().sink.(*chunkLayerImpl)
	const at = sbRunFirst + 5
	old, zero := makeBlock(ctBlockSize, sbByte(at)), make([]byte, ctBlockSize)
	place := int64(v.s.extentBase + at*uint64(v.s.sb.BlockSize))
	var met, written atomic.Bool // written: before the two met, so by the pass and in place of a hole
	v.s.testExtentWrite = func(data []byte, off int64) (int, error) {
		if off == place && !met.Load() {
			written.Store(true)
		}
		return v.s.fd.WriteAt(data, off)
	}
	type meeting struct {
		zeros, waits, returned bool
		err                    error
	}
	type fill struct {
		absent bool // what it was told under the lock: the block is only in the store
		err    error
	}
	meetings, fills, returned := make(chan meeting, 1), make(chan fill, 1), make(chan struct{})
	v.s.metadata = &sbFillMeets{sbSeen{v.s.metadata, map[uint32]int{}}, func(lba uint32) {
		if lba != at || !met.CompareAndSwap(false, true) {
			return
		}
		var m meeting
		there := make([]byte, ctBlockSize)
		_, m.err = v.s.fd.ReadAt(there, place)
		m.zeros = bytes.Equal(there, zero)
		go func() {
			defer close(returned)
			var f fill
			f.err = v.s.installFetchedBlock(at, old, func() bool {
				l.stMu.Lock()
				defer l.stMu.Unlock()
				f.absent = l.absent[l.chunkOf(at)] && !l.localBlocks[at]
				return f.absent
			})
			fills <- f
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		m.err = errors.Join(m.err, waits.Poll(ctx, "the fetched block at the lock, or put in", time.Millisecond, func(context.Context) (bool, error) {
			select {
			case <-returned:
				m.returned = true
			default:
				m.waits = sbInstallWaits()
			}
			return m.waits || m.returned, nil
		}))
		meetings <- m
	}}
	v.zero(sbRunFirst, sbRunBlocks)
	v.flush()
	if !met.Load() {
		t.Fatal("NOT VALID: the pass did not land the block")
	}
	m, hole := <-meetings, !written.Load()
	if m.err != nil || !m.zeros || !m.waits && !m.returned || !hole && runtime.GOOS == "linux" {
		t.Fatalf("NOT VALID: the fetched block did not meet a landed hole before its mark: %+v, a hole: %t", m, hole)
	}
	var f fill
	select {
	case f = <-fills:
	case <-time.After(30 * time.Second):
		t.Fatal("the fetched block still waits after the pass")
	}
	if f.err != nil {
		t.Fatal(f.err)
	}
	t.Logf("formed: a hole %t, block %d arrives before its mark and waits for the lock %t", hole, at, m.waits)
	got, err := v.s.Read(at)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(got, old) {
		t.Fatalf("block %d reads %#x, its older content in the store, want 0x0", at, got[0])
	}
	if !m.waits || f.absent {
		t.Fatalf("the fetched block waited: %t, and was told that only the store has the block: %t; want true, false", m.waits, f.absent)
	}
	v.all()
}

// The hole fails, each time or in the middle of the pass:
// zeros are written in its place. The pass ends, the content is zero, nothing
// is fetched for it, also after a kill.
func TestSpaceBack_AFailedHoleIsWrittenAsZeros(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fails func(n int) bool
	}{{"each", func(int) bool { return true }}, {"the second", func(n int) bool { return n == 2 }}} {
		for _, inStore := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, in the store %v", tc.name, inStore), func(t *testing.T) {
				v := sbRunOpen(t, inStore)
				failed := 0
				v.spans(func(n int) error {
					if tc.fails(n) {
						failed++
						return errors.New("injected: no hole")
					}
					return nil
				})
				v.zero(sbRunFirst, sbRunBlocks)
				last := v.s.CheckpointLSN()
				v.flush()
				if failed == 0 {
					t.Fatal("setup: no hole failed")
				}
				if cp := v.s.CheckpointLSN(); cp <= last {
					t.Fatalf("the pass ended without an error and left the checkpoint at %d", cp)
				}
				if v.f != nil {
					gets := v.f.stats().gets
					for b := uint32(sbRunFirst); b < sbRunFirst+sbRunBlocks; b++ {
						if _, err := v.s.Read(b); err != nil {
							t.Fatal(err)
						}
					}
					if n := v.f.stats().gets; n != gets {
						t.Fatalf("%d chunks were fetched to read trimmed blocks", n-gets)
					}
				}
				v.all()
			})
		}
	}
}

// sbSeen counts what a landing tells the volume's side file.
type sbSeen struct {
	next BlockMetadata // nil: the volume has none
	zero map[uint32]int
}

func (m *sbSeen) VerifyExtent(lba uint32, data []byte) error {
	if m.next == nil {
		return nil
	}
	return m.next.VerifyExtent(lba, data)
}

func (m *sbSeen) BeforeCheckpointAdvance(lsn uint64) error {
	if m.next == nil {
		return nil
	}
	return m.next.BeforeCheckpointAdvance(lsn)
}

func (m *sbSeen) OnExtentWrite(lba uint32, data []byte) error {
	if isAllZero(data) {
		m.zero[lba]++
	}
	if m.next == nil {
		return nil
	}
	return m.next.OnExtentWrite(lba, data)
}

// A hole does for each of its blocks what a landing does for one: the side file
// hears of it, and the block is marked as local. Once each, with a hole and
// with zeros in its place.
func TestSpaceBack_AHoleTellsOfEachBlock(t *testing.T) {
	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("the hole fails %v", fails), func(t *testing.T) {
			v := sbRunOpen(t, true)
			v.spans(func(int) error {
				if fails {
					return errors.New("injected: no hole")
				}
				return nil
			})
			seen := &sbSeen{next: v.s.metadata, zero: map[uint32]int{}}
			v.s.metadata = seen
			v.zero(sbRunFirst, sbRunBlocks+2) // the last chunk only in part
			v.flush()
			l := v.s.chunk.Load().sink.(*chunkLayerImpl)
			l.stMu.Lock()
			defer l.stMu.Unlock()
			for b := uint32(0); b < uint32(len(v.want)); b++ {
				in := b >= sbRunFirst && b < sbRunFirst+sbRunBlocks+2
				want := map[bool]int{true: 1}[in]
				if seen.zero[b] != want {
					t.Errorf("the side file heard %d times of zeros in block %d, want %d", seen.zero[b], b, want)
				}
				c := l.chunkOf(uint64(b))
				if local := !l.absent[c] || l.localBlocks[uint64(b)]; local != in {
					t.Errorf("block %d is marked local: %v, want %v", b, local, in)
				}
			}
		})
	}
}

// Without the switch the flusher lands zeros as it always did.
func TestSpaceBack_OffMakesNoHole(t *testing.T) {
	v := sbRunOpen(t, false)
	v.crash()
	v.s, v.crash = reopen(t, v.path)
	holes := v.spans(nil)
	v.zero(sbRunFirst, sbRunBlocks)
	v.flush()
	if *holes != 0 {
		t.Fatalf("%d holes with the switch off", *holes)
	}
	v.check("after the pass")
}

// A hole that fails for a fault of the disk is a failed write of the open
// store, although the zeros written in its place succeed: what the refused
// hole left is not known. That is so for want of room too: the call does not
// tell how much of the hole was made. Only a system without holes has changed
// nothing.
func TestSpaceBack_AHoleThatFailsIsAFailedWrite(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		{"a fault of the disk", syscall.EIO, true},
		{"no room", syscall.ENOSPC, true},
		{"no room in the quota", syscall.EDQUOT, true},
		{"the system has no holes", errors.ErrUnsupported, false},
		{"the file system has no holes", syscall.EOPNOTSUPP, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			v := sbRunOpen(t, false)
			holes := v.spans(func(int) error { return c.err })
			v.zero(sbRunFirst, sbRunBlocks)
			if v.s.WriteFailed() {
				t.Fatal("setup: a write failed before the pass")
			}
			v.flush()
			if *holes == 0 {
				t.Fatal("setup: the pass tried no hole")
			}
			if got := v.s.WriteFailed(); got != c.want {
				t.Errorf("a write failed: %t; want %t", got, c.want)
			}
			v.all() // the zeros are there all the same
		})
	}
}
