//go:build linux

package storage

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// seedDisk is what a seed may change on the disk: the two header slots and
// the map's file.
type seedDisk struct{ slots, chunkMap []byte }

func seedDiskOf(t *testing.T, s *WALStore) seedDisk {
	t.Helper()
	d := seedDisk{slots: make([]byte, 2*slotSizeV3)}
	if _, err := s.fd.ReadAt(d.slots, slotAOffsetV3); err != nil {
		t.Fatal(err)
	}
	var err error
	if d.chunkMap, err = os.ReadFile(s.path + ".chunkmap"); err != nil {
		t.Fatal(err)
	}
	return d
}

func (d seedDisk) put(t *testing.T, path string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(d.slots, slotAOffsetV3); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".chunkmap", d.chunkMap, 0o600); err != nil {
		t.Fatal(err)
	}
}

func openSeedStore(t *testing.T, path string) *WALStore {
	t.Helper()
	s, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	return s
}

// seededAt: the store is at position, in the first map format, not marked,
// and says of no chunk that it is known.
func seededAt(t *testing.T, s *WALStore, position uint64) {
	t.Helper()
	d := s.v3.pub.current()
	if d.CheckpointLSN != position || d.W != position || d.MapCoveredCheckpoint != position || s.NextLSN() != position+1 {
		t.Fatalf("checkpoint %d, synced %d, map %d, next %d; want position %d", d.CheckpointLSN, d.W, d.MapCoveredCheckpoint, s.NextLSN(), position)
	}
	if d.MapFormatID != mapFormatIDV1 || d.ChunkStateFormat != 0 {
		t.Fatalf("map format %d, chunk state %d; want the first format, not marked", d.MapFormatID, d.ChunkStateFormat)
	}
	for i, e := range s.v3.mapEntries.all() {
		if !e.Unknown || e.LSN != 0 || e.Local != nil {
			t.Fatalf("chunk %d is known after a seed: %+v", i, e)
		}
	}
}

// seedStates runs seed on s and returns the disk as a stop at each of its
// writes leaves it: some pages of the map written and the next one torn, then
// each header slot torn and whole. The last one is the finished seed.
func seedStates(t *testing.T, s *WALStore, seed func() error) []seedDisk {
	t.Helper()
	before := seedDiskOf(t, s)
	var atSlot []seedDisk
	s.v3.testBeforeSlotWrite = func() error { atSlot = append(atSlot, seedDiskOf(t, s)); return nil }
	err := seed()
	s.v3.testBeforeSlotWrite = nil
	if err != nil {
		t.Fatal(err)
	}
	after := seedDiskOf(t, s)
	if len(atSlot) == 0 || !bytes.Equal(atSlot[0].slots, before.slots) || !bytes.Equal(atSlot[0].chunkMap, after.chunkMap) {
		t.Fatal("a header was written before the map was whole")
	}
	page := func(b []byte, i int) []byte {
		out := make([]byte, 4096)
		if i*4096 < len(b) {
			copy(out, b[i*4096:])
		}
		return out
	}
	var pages []int
	for i := 0; i*4096 < len(after.chunkMap); i++ {
		if !bytes.Equal(page(before.chunkMap, i), page(after.chunkMap, i)) {
			pages = append(pages, i)
		}
	}
	if len(pages) == 0 {
		t.Fatal("a seed wrote no page of the map")
	}
	t.Logf("a seed wrote %d pages of the map and %d headers", len(pages), len(atSlot))
	var states []seedDisk
	for _, k := range []int{0, len(pages) / 2, max(len(pages)-2, 0), len(pages) - 1} {
		m := make([]byte, max(len(before.chunkMap), (pages[k]+1)*4096))
		copy(m, before.chunkMap)
		for _, i := range pages[:k] {
			copy(m[i*4096:], page(after.chunkMap, i))
		}
		copy(m[pages[k]*4096:], page(after.chunkMap, pages[k])[:2048])
		states = append(states, seedDisk{slots: before.slots, chunkMap: m})
	}
	for i, from := range atSlot {
		to := after
		if i+1 < len(atSlot) {
			to = atSlot[i+1]
		}
		torn := bytes.Clone(from.slots)
		for _, off := range []int{slotAOffsetV3, slotBOffsetV3} {
			if !bytes.Equal(from.slots[off:off+slotSizeV3], to.slots[off:off+slotSizeV3]) {
				copy(torn[off:off+slotSizeV3/2], to.slots[off:])
			}
		}
		states = append(states, seedDisk{slots: torn, chunkMap: after.chunkMap}, seedDisk{slots: to.slots, chunkMap: after.chunkMap})
	}
	return states
}

// An empty store of every size that can be created is brought to a position,
// also a second time to a later one. A second seed at the same position writes
// nothing. After a stop at any write of a seed the store opens at the position
// before it or at the new one, and the same seed then succeeds. The change of
// the map's format gives the same state at every size, in both headers.
func TestAnEmptyStoreOfEverySizeIsSeeded(t *testing.T) {
	for _, gib := range []uint32{256, 257, 1024} {
		t.Run(fmt.Sprintf("%d GiB", gib), func(t *testing.T) {
			t.Setenv("SWBLOCK_ALLOCATION", "sparse")
			path := filepath.Join(t.TempDir(), "store")
			s, err := createMappedWALStoreV3ForTest(path, gib<<18, 4096, v3TestWAL, WModeStrict, 1024)
			if err != nil {
				t.Fatal(err)
			}
			s.DisableAutoFlushForRecoveryTest()
			if err := s.SetLayoutIdentity("copy-1", true); err != nil {
				t.Fatal(err)
			}
			from := uint64(0)
			for _, to := range []uint64{7, 12} {
				states := seedStates(t, s, func() error { return s.SeedChunkFrontier(to) })
				seededAt(t, s, to)
				crashRecoveryHardeningStore(t, s)
				old, reached := 0, 0
				for i, state := range states {
					state.put(t, path)
					r := openSeedStore(t, path)
					at := r.v3.pub.current().CheckpointLSN
					switch at {
					case from:
						old++
					case to:
						reached++
					default:
						t.Fatalf("a stop at write %d of the seed to %d: the store is at %d; want %d or %d", i, to, at, from, to)
					}
					seededAt(t, r, at)
					if err := r.SeedChunkFrontier(to); err != nil {
						t.Fatalf("a stop at write %d of the seed to %d, then the seed again: %v", i, to, err)
					}
					seededAt(t, r, to)
					crashRecoveryHardeningStore(t, r)
				}
				if old == 0 || reached == 0 {
					t.Fatalf("%d stops left the old position and %d the new one; want both", old, reached)
				}
				states[len(states)-1].put(t, path)
				s = openSeedStore(t, path)
				seededAt(t, s, to)
				before := seedDiskOf(t, s)
				writes := countSlotWritesV3(s)
				if err := s.SeedChunkFrontier(to); err != nil {
					t.Fatal(err)
				}
				s.v3.testBeforeSlotWrite = nil
				if after := seedDiskOf(t, s); writes.Load() != 0 || !bytes.Equal(before.slots, after.slots) || !bytes.Equal(before.chunkMap, after.chunkMap) {
					t.Fatal("a second seed at the same position wrote")
				}
				from = to
			}
			if err := s.InitializeChunkCoverage(context.Background(), 1, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
				t.Fatal(err)
			}
			if !s.v3.pub.otherValid {
				t.Fatal("one header is not valid after the change of the format")
			}
			for _, d := range []descriptorV3{s.v3.pub.cur, s.v3.pub.other} {
				if d.MapFormatID != mapFormatIDCoverage || d.ChunkStateFormat != 1 || d.LocalWorkEpoch != 1 || d.CheckpointLSN != 12 || d.W != 12 {
					t.Fatalf("a header after the change of the format: %+v", d)
				}
			}
			chunks := uint64(gib) << 8
			for _, chunk := range []uint64{0, chunks / 2, chunks - 1} {
				if c, lsn, err := s.Coverage(chunk); c != CoverageNone || lsn > 12 || err != nil {
					t.Fatalf("chunk %d after the change of the format: %v at %d, %v; want nothing local", chunk, c, lsn, err)
				}
			}
			// Attached, the store makes its ordinary checkpoints in the second format.
			if _, err := s.publishCheckpointV3(12, false, s.v3.recoverGen.Load()); err != nil {
				t.Fatalf("an ordinary checkpoint after the change of the format: %v", err)
			}
			if d := s.v3.pub.current(); d.MapFormatID != mapFormatIDCoverage {
				t.Fatalf("an ordinary checkpoint is in map format %d", d.MapFormatID)
			}
			crashRecoveryHardeningStore(t, s)
		})
	}
}
