package transport

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// The primary's store makes a write readable before the shipper is told of
// it (OnLocalWrite runs after the store's Write returns). The dual-lane base
// lane reads the live store, so a write readable at the seal can be in the
// base; the seal must wait until the log lane has sent it, or the replica
// answers the barrier below bytes it holds. Here the write is in the store
// and its NotifyAppend never ran: the seal ships it before sealing.
func TestWalShipperSealDrainsToTheStoresHead(t *testing.T) {
	primary := memorywal.NewStore(8, 64)
	for lba := uint32(0); lba < 3; lba++ {
		if _, err := primary.Write(lba, bytes.Repeat([]byte{byte(lba + 1)}, 64)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	emit := newRecordingEmit()
	cfg := DefaultWalShipperConfig()
	cfg.IdleSleep = time.Hour // no timer drain: only the seal may ship the write
	s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit.Func(), cfg)
	defer s.Stop()
	if err := s.StartSession(0); err != nil {
		t.Fatal(err)
	}
	if err := s.DrainBacklog(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Readable in the store; the shipper has not been told.
	data := bytes.Repeat([]byte{0xEE}, 64)
	lsn, err := primary.Write(4, data)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SealSession(); err != nil {
		t.Fatalf("SealSession: %v", err)
	}
	if got := s.Cursor(); got < lsn {
		t.Fatalf("sealed with cursor %d below the store's write %d", got, lsn)
	}
	sent := emit.Snapshot()
	if len(sent) == 0 || sent[len(sent)-1].LSN != lsn || !bytes.Equal(sent[len(sent)-1].Data, data) {
		t.Fatalf("the seal did not ship the store's write %d before sealing; sent %d records", lsn, len(sent))
	}
}
