package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"testing"
)

// The upgrade's one store-owned completion boundary. The page writer may
// publish its complete header only after this method succeeds.
type chunkStateUpgradeFencer interface {
	FenceChunkStateUpgrade(epoch uint64) error
}

func TestChunkStateUpgradeFencesBothSlotsBeforeCompletion(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	fencer, ok := any(s).(chunkStateUpgradeFencer)
	if !ok {
		t.Fatal("store has no two-slot chunk-state upgrade fence")
	}
	if err := fencer.FenceChunkStateUpgrade(7); err != nil {
		t.Fatal(err)
	}
	// These bytes are reserved in the frozen v1.0 decoder. Both slots must
	// carry the marker: that reader otherwise opens the unmarked fallback.
	for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		raw := make([]byte, slotSizeV3)
		if _, err := s.fd.ReadAt(raw, off); err != nil {
			t.Fatal(err)
		}
		// The chunk marker is bit0 of the field (bit1 is the intent cell).
		if binary.LittleEndian.Uint16(raw[306:308])&chunkStateChunkBit == 0 || binary.LittleEndian.Uint64(raw[312:320]) != 7 {
			t.Fatalf("slot at %d does not fence the old reader at local-work epoch 7", off)
		}
		if got, want := binary.LittleEndian.Uint32(raw[slotCRCOffsetV3:]), crc32.Checksum(raw[:slotCRCOffsetV3], crc32cTable); got != want {
			t.Fatalf("slot at %d checksum %x, want %x", off, got, want)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	retry, ok := any(reopened).(chunkStateUpgradeFencer)
	if !ok {
		t.Fatal("reopened store lost the fence API")
	}
	before := reopened.v3.pub.current().SlotGen
	if err := retry.FenceChunkStateUpgrade(7); err != nil {
		t.Fatal(err)
	}
	if got := reopened.v3.pub.current().SlotGen; got != before {
		t.Fatalf("identical fence retry republished slots: generation %d -> %d", before, got)
	}
}

func TestChunkStateUpgradeUncertainSecondSlotRequiresReopen(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writes := 0
	injected := errors.New("second slot unavailable")
	s.v3.testBeforeSlotWrite = func() error {
		writes++
		if writes == 2 {
			return injected
		}
		return nil
	}
	tail := s.v3.pub.current().RetainedTail
	if err := s.FenceChunkStateUpgrade(7); !errors.Is(err, ErrDescriptorPublishUncertain) {
		t.Fatalf("uncertain second slot answered %v", err)
	}
	if writes != 2 {
		t.Fatalf("slot writes=%d, want 2", writes)
	}
	if s.v3.pub.current().RetainedTail != tail {
		t.Fatal("upgrade trimmed legacy WAL dependencies")
	}
	s.v3.testBeforeSlotWrite = nil
	if err := s.FenceChunkStateUpgrade(7); !errors.Is(err, ErrDescriptorPublishUncertain) {
		t.Fatalf("retry on latched store answered %v", err)
	}
	// Close is allowed to report the latched fault. Only reopen resolves it.
	_ = s.Close()
	reopened, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.FenceChunkStateUpgrade(7); err != nil {
		t.Fatal(err)
	}
	for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		raw := make([]byte, slotSizeV3)
		if _, err := reopened.fd.ReadAt(raw, off); err != nil {
			t.Fatal(err)
		}
		if binary.LittleEndian.Uint64(raw[312:320]) != 7 {
			t.Fatalf("reopen left slot %d unfenced", off)
		}
	}
}

func TestChunkStateUpgradeFailureNeverCompletesUntilReopen(t *testing.T) {
	for _, point := range []string{"write1", "write2", "sync1", "sync2", "read1", "read2"} {
		t.Run(point, func(t *testing.T) {
			s, path := newMappedCheckpointStoreV3(t)
			injected := errors.New("injected " + point)
			write, sync, read := 0, 0, 0
			originalSync, originalRead := s.v3.pub.io.fsync, s.v3.pub.io.readSlot
			s.v3.testBeforeSlotWrite = func() error {
				write++
				if (point == "write1" && write == 1) || (point == "write2" && write == 2) {
					return injected
				}
				return nil
			}
			s.v3.pub.io.fsync = func() error {
				sync++
				if (point == "sync1" && sync == 1) || (point == "sync2" && sync == 2) {
					return injected
				}
				return originalSync()
			}
			s.v3.pub.io.readSlot = func(off int64, raw []byte) error {
				read++
				if (point == "read1" && read == 1) || (point == "read2" && read == 2) {
					return injected
				}
				return originalRead(off, raw)
			}
			if err := s.FenceChunkStateUpgrade(7); !errors.Is(err, ErrDescriptorPublishUncertain) {
				t.Fatalf("fault was counted as completion or not latched: %v", err)
			}
			s.v3.testBeforeSlotWrite = nil
			s.v3.pub.io.fsync, s.v3.pub.io.readSlot = originalSync, originalRead
			if err := s.FenceChunkStateUpgrade(7); !errors.Is(err, ErrDescriptorPublishUncertain) {
				t.Fatalf("latched fence answered %v", err)
			}
			_ = s.Close()
			next, err := openWALStoreV3MapInternalForTest(path, true)
			if err != nil {
				t.Fatal(err)
			}
			defer next.Close()
			if err := next.FenceChunkStateUpgrade(7); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestChunkStateUpgradeOldReaderPublicationRestartsTheFence(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	oldPair := make([]byte, 2*slotSizeV3)
	if _, err := s.fd.ReadAt(oldPair, 0); err != nil {
		t.Fatal(err)
	}
	// A crash after the first new slot leaves the old fallback readable.
	writes := 0
	s.v3.testBeforeSlotWrite = func() error {
		writes++
		if writes == 2 {
			return errors.New("crash before second slot")
		}
		return nil
	}
	if err := s.FenceChunkStateUpgrade(7); err == nil {
		t.Fatal("half fence succeeded")
	}
	_ = s.Close()
	// Model the old reader's metadata publication: it copies its old selected
	// descriptor (which has no marker) to both slots. It leaves map/WAL bytes
	// untouched. The actual legacy slot bytes were captured before the attempt.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt(oldPair, 0); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		t.Fatal(err)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	next, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if d := next.v3.pub.current(); chunkStateChunk(d.ChunkStateFormat) || d.LocalWorkEpoch != 0 {
		t.Fatal("new reader trusted the marker erased by an old publication")
	}
	// The page owner must rebuild from legacy presence before calling the
	// boundary again; the store must not remember completion in process memory.
	writes = 0
	next.v3.testBeforeSlotWrite = func() error { writes++; return nil }
	if err := next.FenceChunkStateUpgrade(7); err != nil {
		t.Fatal(err)
	}
	if writes != 2 {
		t.Fatalf("erased marker did not restart both-slot fence: %d writes", writes)
	}
}

func TestChunkStateUpgradeReopenedCachedPairNeedsFreshSync(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	// io.fsync is the SLOT sync only: the (D) intent and retirement syncs go
	// through io.fsyncCell. So syncs == 2 is the destination-slot sync of the
	// upgrade's second publication, not a raw fsync ordinal.
	originalSync := s.v3.pub.io.fsync
	syncs := 0
	cellSyncs := 0
	originalCellSync := s.v3.pub.io.fsyncCell
	s.v3.pub.io.fsyncCell = func() error { cellSyncs++; return originalCellSync() }
	s.v3.pub.io.fsync = func() error {
		syncs++
		if syncs == 2 {
			return errors.New("second sync did not confirm persistence")
		}
		return originalSync()
	}
	if err := s.FenceChunkStateUpgrade(7); !errors.Is(err, ErrDescriptorPublishUncertain) {
		t.Fatalf("second-sync failure completed: %v", err)
	}
	if syncs != 2 || cellSyncs == 0 {
		t.Fatalf("the failure did not hit the second publication's slot sync under a bracket: slot syncs %d, cell syncs %d", syncs, cellSyncs)
	}
	// Before the reopen: the pending current-boot intent names the
	// destination, and that destination's cached image is readable (fenced).
	d0 := s.v3.pub.current()
	cellOff, err := cellOffsetFor(d0)
	if err != nil {
		t.Fatal(err)
	}
	page, err := readIntentCellPage(s.fd, cellOff)
	if err != nil {
		t.Fatal(err)
	}
	intent, st, err := decodeIntentCell(page, d0.UUID)
	if err != nil || st != cellValid || intent.Kind != "intent" {
		t.Fatalf("no pending intent after the failed slot sync: %+v state %v (%v)", intent, st, err)
	}
	dstOff := int64(slotAOffsetV3)
	if slotIDV3(intent.Dst) == slotB {
		dstOff = slotBOffsetV3
	}
	cached := make([]byte, slotSizeV3)
	if _, err := s.fd.ReadAt(cached, dstOff); err != nil {
		t.Fatal(err)
	}
	if cd, err := decodeSlotV3(cached, ossSlotImplAcceptor); err != nil || !chunkStateSlotMatches(cd, 7) {
		t.Fatalf("the cached destination candidate is not readable as the fenced image: %v", err)
	}
	crashStore(t, s) // process-only close; deliberately retain the OS cache
	next, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	next.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { next.Close() })
	p := next.v3.pub
	// (D) the failed second publication left a CURRENT-BOOT intent naming
	// its slot, so the same-boot reopen excludes that cached, never-synced
	// image (Untrusted) instead of retaining it: a stronger form of "a cached
	// pair is not trusted without a fresh sync".
	if p.otherValid || !chunkStateSlotMatches(p.cur, 7) {
		t.Fatalf("the reopen kept the pending intent's slot (otherValid %v) or lost the durable fenced slot", p.otherValid)
	}
	if p.curSlot == slotIDV3(intent.Dst) {
		t.Fatalf("the reopen selected the intent's destination slot %d instead of excluding it", intent.Dst)
	}
	calls := 0
	realSync := p.io.fsync
	p.io.fsync = func() error { calls++; return errors.New("fresh confirmation failed") }
	if err := next.FenceChunkStateUpgrade(7); !errors.Is(err, ErrDescriptorPublishUncertain) || calls != 1 {
		t.Fatalf("cached reopened pair completed without a fresh sync: calls=%d err=%v", calls, err)
	}
	p.io.fsync = realSync
	if err := next.FenceChunkStateUpgrade(7); !errors.Is(err, ErrDescriptorPublishUncertain) {
		t.Fatalf("failed fresh confirmation was not latched: %v", err)
	}
	crashStore(t, next)
	final, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	final.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { final.Close() })
	calls = 0
	original := final.v3.pub.io.fsync
	final.v3.pub.io.fsync = func() error { calls++; return original() }
	// The excluded slot is republished through a fresh, synced publication
	// (one slot fsync), so the pair completes at a new generation.
	if err := final.FenceChunkStateUpgrade(7); err != nil || calls != 1 {
		t.Fatalf("fresh confirmation did not complete: calls=%d err=%v", calls, err)
	}
	if p := final.v3.pub; !p.otherValid || !chunkStateSlotMatches(p.cur, 7) || !chunkStateSlotMatches(p.other, 7) {
		t.Fatal("the completed upgrade does not hold both fenced slots")
	}
	// The format-1 paired confirmation survives the exclusion: bit0 is
	// durable in BOTH slots on disk, each slot decoding valid.
	// Close first: Windows refuses a read of a file the store holds locked.
	if err := final.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, off := range []int{slotAOffsetV3, slotBOffsetV3} {
		d, err := decodeSlotV3(raw[off:off+slotSizeV3], ossSlotImplAcceptor)
		if err != nil || d.ChunkStateFormat&chunkStateChunkBit == 0 {
			t.Fatalf("the slot at %d is not a durable format-1 image after completion: format %d err %v", off, d.ChunkStateFormat, err)
		}
	}
}

func TestChunkStateUpgradeRejectsSuccessfulWrongReadback(t *testing.T) {
	for _, point := range []string{"corrupt-checksum", "wrong-marker", "wrong-epoch", "unequal-valid-descriptor"} {
		for _, slot := range []int64{slotAOffsetV3, slotBOffsetV3} {
			t.Run(fmt.Sprintf("%s/slot-%d", point, slot), func(t *testing.T) {
				s, _ := newMappedCheckpointStoreV3(t)
				read := s.v3.pub.io.readSlot
				s.v3.pub.io.readSlot = func(off int64, b []byte) error {
					if err := read(off, b); err != nil {
						return err
					}
					if off != slot {
						return nil
					}
					if point == "corrupt-checksum" {
						b[slotCRCOffsetV3] ^= 1
						return nil
					}
					d, err := decodeSlotV3(b, s.v3.pub.accept)
					if err != nil {
						t.Fatal(err)
					}
					switch point {
					case "wrong-marker":
						d.ChunkStateFormat, d.LocalWorkEpoch = 0, 0
					case "wrong-epoch":
						d.LocalWorkEpoch++
					case "unequal-valid-descriptor":
						d.SlotGen++
					}
					raw := d.encode()
					if _, err := decodeSlotV3(raw, s.v3.pub.accept); err != nil {
						t.Fatalf("wrong-content control must be valid: %v", err)
					}
					copy(b, raw)
					return nil
				}
				if err := s.FenceChunkStateUpgrade(7); !errors.Is(err, ErrDescriptorPublishUncertain) {
					t.Fatalf("successful wrong readback completed: %v", err)
				}
				s.v3.pub.io.readSlot = read
				if err := s.FenceChunkStateUpgrade(7); !errors.Is(err, ErrDescriptorPublishUncertain) {
					t.Fatalf("wrong readback did not latch: %v", err)
				}
			})
		}
	}
}
