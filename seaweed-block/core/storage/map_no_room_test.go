package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"syscall"
	"testing"
)

// The disk is full, the guest writes over blocks that have their place, and the
// checkpoint needs new room in the map's file. That a write there gets none is no
// fault: nothing names the new pages yet. The checkpoint is given up and tried
// again, the store goes on, and the log keeps every write until then. Any other
// error of such a write stops the store, and so does every error of a sync.
func TestAMapWriteWithoutRoomIsTriedAgain(t *testing.T) {
	broken := errors.New("input/output error")
	for _, c := range []struct {
		name  string
		write int // the write of the checkpoint that fails: the page, then the root
		took  int // bytes of it
		err   error
		sync  error
		stops bool
	}{
		{"no room for a page", 1, 0, syscall.ENOSPC, nil, false},
		{"no room for the end of a page", 1, 512, syscall.ENOSPC, nil, false},
		{"no room for the root", 2, 0, syscall.ENOSPC, nil, false},
		{"the quota is used up", 1, 0, syscall.EDQUOT, nil, false},
		{"another error of the write", 1, 0, broken, nil, true},
		{"the sync gets no room", 0, 0, nil, syscall.ENOSPC, true},
	} {
		for i := range 4 {
			crash, coverage := i&1 != 0, i&2 != 0
			t.Run(fmt.Sprintf("%s, a crash before there is room %t, the map has coverage %t", c.name, crash, coverage), func(t *testing.T) {
				s, path := newMappedCheckpointStoreV3(t)
				if coverage {
					s.HoldExtentDrainUntilChunkLayer()
					if _, err := s.Recover(); err != nil {
						t.Fatal(err)
					}
					if err := s.InitializeChunkCoverage(t.Context(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
						t.Fatal(err)
					}
					s.drainHeld.Store(false) // only the hold of this test
				}
				if f := s.v3.pub.current().MapFormatID; (f == mapFormatIDCoverage) != coverage {
					t.Fatalf("the map has format %d", f)
				}
				writeSynced(t, s, 1, 3)
				if err := s.flusher.flushOnce(); err != nil {
					t.Fatal(err)
				}
				before, root := s.CheckpointLSN(), s.v3.pub.current()
				put := func(lba uint32, b byte) {
					t.Helper()
					if _, err := s.Write(lba, blk(b)); err != nil {
						t.Fatalf("a write over a block that has its place: %v", err)
					}
					if _, err := s.Sync(); err != nil {
						t.Fatalf("its flush: %v", err)
					}
				}
				put(1, 0x11)

				m := s.v3.ownedMap
				realWrite, realSync := m.writeAt, m.syncFile
				writes, failed := 0, 0
				m.writeAt = func(b []byte, at int64) (int, error) {
					if writes++; writes < c.write || c.write == 0 {
						return realWrite(b, at)
					}
					failed++
					n := 0
					if c.took > 0 {
						n, _ = realWrite(b[:c.took], at)
					}
					return n, c.err
				}
				m.syncFile = func() error {
					if c.sync != nil {
						failed++
						return c.sync
					}
					return realSync()
				}
				cause := c.err
				if c.sync != nil {
					cause = c.sync
				}
				for range 3 {
					writes = 0
					if err := s.flusher.flushOnce(); !errors.Is(err, cause) || s.CheckpointLSN() != before {
						t.Fatalf("the checkpoint: %v, at %d; want %v, and still %d", err, s.CheckpointLSN(), cause, before)
					}
					if stopped := s.Stopped(); (stopped != nil) != c.stops || s.WriteFailed() != c.stops {
						t.Fatalf("the store has stopped: %v, a write has failed: %t; want both: %t", stopped, s.WriteFailed(), c.stops)
					}
					if c.stops {
						return
					}
					put(2, byte(0x20+failed)) // the store goes on
				}
				if d := s.v3.pub.current(); d.MapRootLocator != root.MapRootLocator || d.MapGeneration != root.MapGeneration || d.RetainedTail != root.RetainedTail {
					t.Fatalf("the store names the root at %d of generation %d and keeps the log from %d; want %d, %d, %d", d.MapRootLocator, d.MapGeneration, d.RetainedTail, root.MapRootLocator, root.MapGeneration, root.RetainedTail)
				}
				if _, _, err := readChunkLSNMapV3(m.fd, root, m.chunkBlocks); err != nil {
					t.Fatalf("the root that is named is no longer whole: %v", err)
				}
				if failed != 3 {
					t.Fatalf("%d writes got no room; want one for each checkpoint", failed)
				}
				m.writeAt = realWrite
				if crash {
					crashStore(t, s)
					s = reopenRecovered(t, path)
				} else if err := s.flusher.flushOnce(); err != nil || s.CheckpointLSN() <= before {
					t.Fatalf("with room the checkpoint: %v, at %d; want it after %d", err, s.CheckpointLSN(), before)
				}
				for lba, b := range map[uint32]byte{1: 0x11, 2: 0x23, 3: 3} {
					if got := readV3(t, s, lba); !bytes.Equal(got, blk(b)) {
						t.Errorf("block %d reads as %x; want %x", lba, got[0], b)
					}
				}
			})
		}
	}
}

func TestOnlyNoSpace(t *testing.T) {
	full := &os.PathError{Op: "write", Path: "x", Err: syscall.ENOSPC}
	for _, c := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{full, true},
		{fmt.Errorf("a: %w", errors.Join(fmt.Errorf("b: %w", full), syscall.EDQUOT)), true},
		{errors.Join(full, syscall.EIO), false},
		{fmt.Errorf("%w: %w", errLocalSync, full), false},
	} {
		if got := OnlyNoSpace(c.err); got != c.want {
			t.Errorf("%v: %t, want %t", c.err, got, c.want)
		}
	}
}
