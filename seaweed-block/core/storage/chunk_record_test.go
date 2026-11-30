package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// recordPagesAt writes a full set of pages for s, valid through pos, as the
// upgrade writes them before the store's fence.
func recordPagesAt(t *testing.T, s *WALStore, dir string, pos uint64) uint64 {
	t.Helper()
	chunks := uint64(s.NumBlocks()) / s.ChunkBlocks()
	for seg := uint64(0); seg < chunkRecordSegments(chunks); seg++ {
		p := &chunkRecordPage{Segment: seg, ValidThrough: pos, Entries: make([]chunkRecordEntry, chunkRecordSegmentLen(chunks, seg))}
		for i := range p.Entries {
			p.Entries[i] = chunkRecordEntry{State: 2, Hash: [32]byte{byte(i)}}
		}
		p.Candidates, p.PublishedSegment = 3, "seg/v1-0001"
		if err := writeChunkRecordPage(dir, p); err != nil {
			t.Fatal(err)
		}
	}
	return chunks
}

// halfFence leaves s with one descriptor slot marked: the second slot's
// write fails, as a crash between the two would leave it.
func halfFence(t *testing.T, s *WALStore, epoch uint64) {
	t.Helper()
	writes := 0
	s.v3.testBeforeSlotWrite = func() error {
		writes++
		if writes == 2 {
			return errors.New("crash before the second slot")
		}
		return nil
	}
	if err := s.FenceChunkStateUpgrade(epoch); err == nil {
		t.Fatal("half fence succeeded")
	}
}

// syncedPos is the store's synced position, the one the loader compares.
func syncedPos(s *WALStore) uint64 {
	r, _, _ := s.Boundaries()
	return r
}

func crashStore(t *testing.T, s *WALStore) {
	t.Helper()
	crashRecoveryHardeningStore(t, s)
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

func reopenRecovered(t *testing.T, path string) *WALStore {
	t.Helper()
	r, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { r.Close() })
	if _, err := r.Recover(); err != nil {
		t.Fatal(err)
	}
	return r
}

// The pages are written, the fence is half done, and then a writer that does
// not keep the pages (the old version, opening from its unmarked slot)
// acknowledges a write before the new version opens again. The store is still
// marked, so only the position check can tell that the pages miss the write.
func TestUnfinishedRecordPagesBehindTheStoreAreNotTrusted(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 2)
	dir := chunkRecordDir(path)
	chunks := recordPagesAt(t, s, dir, s.NextLSN()-1)
	halfFence(t, s, 7)
	_ = s.Close()

	old := reopenRecovered(t, path)
	writeSynced(t, old, 3, 3) // acknowledged; the pages do not know it
	crashStore(t, old)

	next := reopenRecovered(t, path)
	marked, epoch := next.ChunkStateMarker()
	if !marked || epoch != 7 {
		t.Fatalf("store marker %v/%d; the control needs the half-fenced marked slot", marked, epoch)
	}
	got, err := loadChunkRecord(dir, chunks, marked, epoch, syncedPos(next))
	if err != nil {
		t.Fatal(err)
	}
	if got.Pages != nil || got.Complete || !strings.Contains(got.Discarded, "valid through") {
		t.Fatalf("pages that miss an acknowledged write were trusted: %+v", got)
	}
}

// The same window, with the old version's checkpoint: its publication drops
// the marker, so the whole record is discarded.
func TestUnfinishedRecordAfterAnOldCheckpointIsDiscarded(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 2)
	oldPair := make([]byte, 2*slotSizeV3)
	if _, err := s.fd.ReadAt(oldPair, 0); err != nil {
		t.Fatal(err)
	}
	dir := chunkRecordDir(path)
	chunks := recordPagesAt(t, s, dir, s.NextLSN()-1)
	halfFence(t, s, 7)
	_ = s.Close()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt(oldPair, 0); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	old := reopenRecovered(t, path)
	writeSynced(t, old, 3, 3)
	if err := old.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}

	next := reopenRecovered(t, path)
	marked, epoch := next.ChunkStateMarker()
	got, err := loadChunkRecord(dir, chunks, marked, epoch, syncedPos(next))
	if err != nil {
		t.Fatal(err)
	}
	if got.Pages != nil || got.Complete {
		t.Fatalf("record trusted after the old version's checkpoint: %+v", got)
	}
}

// Pages current with the store, and the fence done: the header completes the
// record and a restart takes every page.
func TestCurrentPagesCompleteAfterTheFence(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 2)
	dir := chunkRecordDir(path)
	pos := s.NextLSN() - 1
	chunks := recordPagesAt(t, s, dir, pos)
	if err := completeChunkRecord(s, dir, 7, chunks); err != nil {
		t.Fatal(err)
	}
	marked, epoch := s.ChunkStateMarker()
	got, err := loadChunkRecord(dir, chunks, marked, epoch, syncedPos(s))
	if err != nil {
		t.Fatal(err)
	}
	if !got.Complete || got.Header.G != pos || len(got.Pages) != int(chunkRecordSegments(chunks)) || len(got.Damaged) != 0 {
		t.Fatalf("complete record not loaded: %+v", got)
	}
}

// The header is never written before both slots are fenced.
func TestRecordHeaderWaitsForTheFence(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	dir := chunkRecordDir(path)
	chunks := recordPagesAt(t, s, dir, s.NextLSN()-1)
	writes := 0
	s.v3.testBeforeSlotWrite = func() error {
		writes++
		if writes == 2 {
			return errors.New("second slot fails")
		}
		return nil
	}
	if err := completeChunkRecord(s, dir, 7, chunks); err == nil {
		t.Fatal("header written with one slot fenced")
	}
	if _, err := os.Stat(filepath.Join(dir, chunkRecordHeaderName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("header exists before the fence: %v", err)
	}
}

// In a complete record a damaged page is named for rebuild; in an unfinished
// one any damaged page discards the record.
func TestDamagedPage(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	dir := chunkRecordDir(path)
	pos := s.NextLSN() - 1
	chunks := recordPagesAt(t, s, dir, pos)
	page := filepath.Join(dir, chunkRecordPageName(0))
	damage := func() {
		t.Helper()
		b, err := os.ReadFile(page)
		if err != nil {
			t.Fatal(err)
		}
		b[40] ^= 1
		if err := os.WriteFile(page, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	damage()
	got, err := loadChunkRecord(dir, chunks, true, 7, pos)
	if err != nil || got.Pages != nil || got.Discarded == "" {
		t.Fatalf("unfinished record with a damaged page: %+v %v", got, err)
	}
	if err := completeChunkRecord(s, dir, 7, chunks); !errors.Is(err, errChunkRecordNotCurrent) {
		t.Fatalf("a record with a damaged page was completed: %v", err)
	}
	recordPagesAt(t, s, dir, pos)
	if err := completeChunkRecord(s, dir, 7, chunks); err != nil {
		t.Fatal(err)
	}
	damage()
	got, err = loadChunkRecord(dir, chunks, true, 7, pos)
	if err != nil || !got.Complete || len(got.Damaged) != 1 || got.Damaged[0] != 0 {
		t.Fatalf("complete record with a damaged page: %+v %v", got, err)
	}
}

// Stale pages cannot be completed: the fence keeps the old version out from
// then on, but the pages already miss its write; the header is refused.
func TestStalePagesAreNeverCompleted(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 2)
	dir := chunkRecordDir(path)
	chunks := recordPagesAt(t, s, dir, s.NextLSN()-1)
	halfFence(t, s, 7)
	_ = s.Close()
	old := reopenRecovered(t, path)
	writeSynced(t, old, 3, 3)
	crashStore(t, old)

	next := reopenRecovered(t, path)
	if err := completeChunkRecord(next, dir, 7, chunks); err == nil {
		t.Fatal("a header was written over pages that miss an acknowledged write")
	}
	if _, err := os.Stat(filepath.Join(dir, chunkRecordHeaderName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("header exists over stale pages: %v", err)
	}
}

// A position ahead of the recovered store is not durable evidence: an
// unfinished record with a page ahead is not used.
func TestUnfinishedPagesAheadOfTheStoreAreNotTrusted(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 2)
	dir := chunkRecordDir(path)
	pos := s.NextLSN() - 1
	chunks := recordPagesAt(t, s, dir, pos+5)
	got, err := loadChunkRecord(dir, chunks, true, 7, pos)
	if err != nil {
		t.Fatal(err)
	}
	if got.Pages != nil || got.Discarded == "" {
		t.Fatalf("pages ahead of the store were trusted: %+v", got)
	}
}

// A complete record whose header position is ahead of the store is not used.
func TestCompleteRecordAheadOfTheStoreIsNotTrusted(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 2)
	dir := chunkRecordDir(path)
	pos := s.NextLSN() - 1
	chunks := recordPagesAt(t, s, dir, pos)
	if err := completeChunkRecord(s, dir, 7, chunks); err != nil {
		t.Fatal(err)
	}
	if err := writeChunkRecordFile(dir, chunkRecordHeaderName, encodeChunkRecordHeader(chunkRecordHeader{Epoch: 7, Chunks: chunks, G: pos + 5})); err != nil {
		t.Fatal(err)
	}
	got, err := loadChunkRecord(dir, chunks, true, 7, pos)
	if err != nil {
		t.Fatal(err)
	}
	if got.Complete || got.Pages != nil {
		t.Fatalf("a header ahead of the store was trusted: %+v", got)
	}
}

// In a complete record a page ahead of the store is damaged; a page behind G
// is taken (valid through G); the V4 fields round-trip.
func TestCompleteRecordPagePositions(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 2)
	dir := chunkRecordDir(path)
	pos := s.NextLSN() - 1
	chunks := recordPagesAt(t, s, dir, pos)
	if err := completeChunkRecord(s, dir, 7, chunks); err != nil {
		t.Fatal(err)
	}
	ahead := &chunkRecordPage{Segment: 0, ValidThrough: pos + 1, Entries: make([]chunkRecordEntry, chunkRecordSegmentLen(chunks, 0))}
	if err := writeChunkRecordPage(dir, ahead); err != nil {
		t.Fatal(err)
	}
	got, err := loadChunkRecord(dir, chunks, true, 7, pos)
	if err != nil || !got.Complete || len(got.Damaged) != 1 || got.Damaged[0] != 0 {
		t.Fatalf("page ahead of the store in a complete record: %+v %v", got, err)
	}
	behind := &chunkRecordPage{Segment: 0, ValidThrough: pos - 1, Candidates: 9, PublishedSegment: "seg/x", Entries: make([]chunkRecordEntry, chunkRecordSegmentLen(chunks, 0))}
	if err := writeChunkRecordPage(dir, behind); err != nil {
		t.Fatal(err)
	}
	writeSynced(t, s, 3, 3)
	got, err = loadChunkRecord(dir, chunks, true, 7, syncedPos(s))
	if err != nil || !got.Complete || len(got.Damaged) != 0 {
		t.Fatalf("cold page behind G not taken: %+v %v", got, err)
	}
	if p := got.Pages[0]; p.Candidates != 9 || p.PublishedSegment != "seg/x" || p.ValidThrough != pos-1 {
		t.Fatalf("page fields: %+v", p)
	}
}

// A write assigned but not synced is not durable: pages written through it
// are ahead of the synced store, and the header is refused.
func TestRecordHeaderIsNotWrittenAheadOfTheSyncedStore(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 2)
	if _, err := s.Write(3, blk(3)); err != nil { // assigned, not synced
		t.Fatal(err)
	}
	dir := chunkRecordDir(path)
	chunks := recordPagesAt(t, s, dir, s.NextLSN()-1)
	if err := completeChunkRecord(s, dir, 7, chunks); err == nil {
		t.Fatal("a header was written through a write that is not durable")
	}
	if _, err := os.Stat(filepath.Join(dir, chunkRecordHeaderName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("header exists ahead of the synced store: %v", err)
	}
}

func TestRecordEntryPayloadRoundTripsAcrossSegments(t *testing.T) {
	const chunks = uint64(chunkRecordSegment + 2)
	dir := filepath.Join(t.TempDir(), "record")
	expected := map[uint64]*chunkRecordPage{}
	for seg := uint64(0); seg < chunkRecordSegments(chunks); seg++ {
		p := &chunkRecordPage{Segment: seg, ValidThrough: 17, PublishedSegment: fmt.Sprintf("segment-%d", seg), Entries: make([]chunkRecordEntry, chunkRecordSegmentLen(chunks, seg))}
		for i := range p.Entries {
			index := seg*chunkRecordSegment + uint64(i)
			p.Entries[i].State = uint8(index % 5)
			for j := range p.Entries[i].Hash {
				p.Entries[i].Hash[j] = byte(index*37 + uint64(j)*13 + index/251)
			}
		}
		p.Candidates = uint32(len(p.Entries))
		expected[seg] = p
		if err := writeChunkRecordPage(dir, p); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeChunkRecordFile(dir, chunkRecordHeaderName, encodeChunkRecordHeader(chunkRecordHeader{Epoch: 7, Chunks: chunks, G: 17})); err != nil {
		t.Fatal(err)
	}
	got, err := loadChunkRecord(dir, chunks, true, 7, 17)
	if err != nil || !got.Complete || len(got.Damaged) != 0 {
		t.Fatalf("load: %+v %v", got, err)
	}
	if !reflect.DeepEqual(got.Pages, expected) {
		t.Fatal("entry state/hash or segment payload changed during persisted round trip")
	}
	// Explicitly keep the two neighboring entries at the segment boundary distinct.
	left, right := got.Pages[0].Entries[chunkRecordSegment-1], got.Pages[1].Entries[0]
	if left == right {
		t.Fatal("boundary fixture did not distinguish adjacent entries")
	}
}
