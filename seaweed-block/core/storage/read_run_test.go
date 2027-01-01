package storage

// A read of several blocks takes the blocks that lie in the extent with one
// read of the file, and leaves a block whose newest write is in the log only
// to Read.

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const rrBlocks = 200

func rrByte(lba uint32) byte { return byte(1 + lba%250) }

// rrStore has every block in the extent and none in the log.
func rrStore(t *testing.T) *WALStore {
	t.Helper()
	s, err := CreateWALStore(filepath.Join(t.TempDir(), "s"), rrBlocks, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBounded(t, s) })
	s.DisableAutoFlushForRecoveryTest()
	for lba := uint32(0); lba < rrBlocks; lba++ {
		if _, err := s.Write(lba, makeBlock(4096, rrByte(lba))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil { // the flusher takes no block before its record is durable
		t.Fatal(err)
	}
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	return s
}

// rrRead wants a run of n blocks from lba, with the bytes that rrStore wrote.
func rrRead(t *testing.T, s *WALStore, lba uint32, blocks, n int) {
	t.Helper()
	p := bytes.Repeat([]byte{0xff}, blocks*4096)
	got, err := s.ReadRun(context.Background(), lba, p)
	if err != nil || got != n {
		t.Fatalf("a run of %d blocks from LBA %d filled %d (%v), want %d", blocks, lba, got, err, n)
	}
	for i := 0; i < blocks; i++ {
		want := byte(0xff) // not filled, not touched
		if i < n {
			want = rrByte(lba + uint32(i))
		}
		if !bytes.Equal(p[i*4096:(i+1)*4096], makeBlock(4096, want)) {
			t.Fatalf("a run of %d blocks from LBA %d: block %d starts with %#x, want %#x", blocks, lba, i, p[i*4096], want)
		}
	}
}

func TestReadRunTakesNeighbouringBlocksOfTheExtent(t *testing.T) {
	s := rrStore(t)
	rrRead(t, s, 0, 4, 4)
	rrRead(t, s, 61, 10, 10)     // over the end of the lock stripes
	rrRead(t, s, 5, 100, 64)     // no more than there are stripes
	rrRead(t, s, 198, 4, 2)      // to the end of the volume
	rrRead(t, s, 199, 4, 0)      // the last block alone
	rrRead(t, s, rrBlocks, 4, 0) // Read says that it is out of range
	rrRead(t, s, 7, 1, 0)        // one block
}

func TestReadRunStopsWhereTheNewestWriteIsInTheLog(t *testing.T) {
	s := rrStore(t)
	if _, err := s.Write(5, makeBlock(4096, 0xee)); err != nil {
		t.Fatal(err)
	}
	rrRead(t, s, 0, 8, 5)
	rrRead(t, s, 5, 3, 0)
	rrRead(t, s, 4, 4, 0) // one block before it: not worth a run
	rrRead(t, s, 6, 2, 2)
	if got, err := s.Read(5); err != nil || got[0] != 0xee {
		t.Fatalf("LBA 5: %#x, %v", got[0], err)
	}
}

func TestReadRunLeavesTheAnswerToRead(t *testing.T) {
	s := rrStore(t)
	s.chunk.Store(&chunkHooks{closer: func() error { return nil }})
	rrRead(t, s, 0, 4, 0) // blocks may be absent from the extent
	s.chunk.Store(nil)
	closeBounded(t, s)
	rrRead(t, s, 0, 4, 0)
	if _, err := s.Read(0); err == nil {
		t.Fatal("a closed store was read")
	}
}

func TestReadRunEndsWithItsContext(t *testing.T) {
	s := rrStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if n, err := s.ReadRun(ctx, 0, make([]byte, 4*4096)); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("%d blocks, %v", n, err)
	}

	// It ends while the run reads: the run is late, but damage is still damage.
	real := s.metadata
	t.Cleanup(func() { s.metadata = real })
	for _, damaged := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		s.metadata = endsContext{cancel: cancel, damaged: damaged}
		n, err := s.ReadRun(ctx, 0, make([]byte, 4*4096))
		if n != 0 || err == nil || errors.Is(err, context.Canceled) == damaged {
			t.Fatalf("damaged %v: %d blocks, %v", damaged, n, err)
		}
		if !damaged && !errors.Is(err, ErrChunkHydrationPending) {
			t.Fatalf("%v, want %v, which the frontend retries", err, ErrChunkHydrationPending)
		}
	}
}

// endsContext ends the context of a run while its blocks are verified.
type endsContext struct {
	BlockMetadata
	cancel  context.CancelFunc
	damaged bool
}

func (m endsContext) VerifyExtent(uint32, []byte) error {
	m.cancel()
	if m.damaged {
		return errors.New("damaged")
	}
	return nil
}

// A landing holds the lock of its block: a run that read past it could return
// half of the old bytes and half of the new.
func TestReadRunWaitsForTheLandingOfEachBlock(t *testing.T) {
	s := rrStore(t)
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	run := func() <-chan int {
		done := make(chan int, 1)
		go func() {
			n, err := s.ReadRun(ctx, 62, make([]byte, 4*4096))
			if err != nil {
				t.Error(err)
			}
			done <- n
		}()
		return done
	}
	for lba := uint64(62); lba < 66; lba++ {
		lock := &s.extentMu[lba%uint64(len(s.extentMu))]
		lock.Lock()
		done := run()
		err := waits.Absent(ctx, "the run", 20*time.Millisecond, func() bool { return len(done) > 0 })
		lock.Unlock()
		if err != nil {
			t.Errorf("a landing of LBA %d did not hold the run: %v", lba, err)
		}
		if n, err := waits.Recv(ctx, "the run after the landing", done); err != nil || n != 4 {
			t.Fatalf("%d blocks, %v", n, err)
		}
	}
	for _, i := range []int{2, 61} { // the locks next to the run's
		s.extentMu[i].Lock()
		n, err := waits.Recv(ctx, "a run beside a landing", run())
		s.extentMu[i].Unlock()
		if err != nil || n != 4 {
			t.Fatalf("%d blocks, %v", n, err)
		}
	}
}

// badExtent reports the bytes of one block as damaged.
type badExtent struct {
	BlockMetadata
	lba uint32
}

func (m badExtent) VerifyExtent(lba uint32, data []byte) error {
	if data[0] != rrByte(lba) || len(data) != 4096 {
		return errors.New("the bytes of another block")
	}
	if lba == m.lba {
		return errors.New("damaged")
	}
	return nil
}

func TestReadRunVerifiesEachBlock(t *testing.T) {
	s := rrStore(t)
	real := s.metadata
	t.Cleanup(func() { s.metadata = real })
	s.metadata = badExtent{lba: rrBlocks}
	rrRead(t, s, 10, 4, 4)
	for lba := uint32(10); lba < 14; lba++ {
		s.metadata = badExtent{lba: lba}
		if n, err := s.ReadRun(context.Background(), 10, make([]byte, 4*4096)); n != 0 || err == nil {
			t.Fatalf("damage at LBA %d: %d blocks, %v", lba, n, err)
		}
	}
}
