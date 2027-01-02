package transport

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// pacedBase is a primary whose base lane reads one block for each turn, so a
// rebuild lasts as long as the guest gives turns.
type pacedBase struct {
	*storage.WALStore
	turns chan struct{}
}

func (p pacedBase) Read(lba uint32) ([]byte, error) { <-p.turns; return p.WALStore.Read(lba) }

// A rebuild of a large volume takes minutes, and the guest writes on: more
// than the log of the replica holds. The rebuild ends all the same, and the
// replica has every block.
func TestARebuildTakesMoreWritesThanTheLogHolds(t *testing.T) {
	const blocks, writes = 2048, 24000 // 94 MiB of writes; a log is 64 MiB
	open := func(name string) *storage.WALStore {
		s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), name), blocks, 4096)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	primary, replica := open("p"), open("r")
	addr, stop := runDualLaneListener(t, replica)
	defer stop()
	coord := recovery.NewPeerShipCoordinator()
	primary.SetRecycleFloorSource(coord)
	base := pacedBase{primary, make(chan struct{}, blocks)}
	exec := NewBlockExecutorWithDualLane(base, "", addr, coord, "r1")
	defer exec.Stop()
	end := sync.OnceFunc(func() { close(base.turns) })
	defer end() // before Stop, which waits for a base lane that waits for a turn
	closed := make(chan adapter.SessionCloseResult, 1)
	exec.SetOnSessionClose(func(r adapter.SessionCloseResult) { closed <- r })
	if err := exec.StartRebuild("r1", 7, 1, 1, 0); err != nil {
		t.Fatal(err)
	}

	// The guest: each block of the base goes when its share of the writes did,
	// the last one after all of them.
	rnd := rand.New(rand.NewSource(1))
	want := make([][]byte, blocks)
	var failed error
	for i := range writes {
		lba, data := uint32(rnd.Intn(blocks)), bytes.Repeat(binary.BigEndian.AppendUint64(nil, uint64(i+1)), 4096/8)
		lsn, err := primary.Write(lba, data)
		if err != nil {
			t.Fatal(err)
		}
		want[lba] = data
		if _, err := exec.FeedLiveWrite("r1", RecoveryLineage{SessionID: 7, Epoch: 1, EndpointVersion: 1}, false, lba, lsn, data); err != nil {
			failed = err
			break
		}
		if i%(writes/blocks) == 0 && i/(writes/blocks) < blocks-1 {
			base.turns <- struct{}{}
		}
	}
	end()
	ctx, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
	defer cancel()
	r, err := waits.Recv(ctx, "the end of the rebuild", closed)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Success {
		t.Fatalf("the rebuild failed after %d writes: %s (the write: %v)", primary.NextLSN()-1, r.FailReason, failed)
	}
	for lba, data := range want {
		if data == nil {
			data = make([]byte, 4096)
		}
		if got, err := replica.Read(uint32(lba)); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("block %d: %x, %v; want %x", lba, got[:8], err, data[:8])
		}
	}
}
