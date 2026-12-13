package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// Every emit outcome that writes nothing leaves the cursor below the entry,
// on the timer's scan and on the live path: a drop for want of a connection
// (no error), and a failed, short or cancelled write (an error). Once the
// emit succeeds, the same entry is sent.
func TestWalShipper_EmitOutcomesThatWriteNothingHoldTheCursor(t *testing.T) {
	outcomes := []struct {
		name    string
		err     error
		wantErr bool
	}{
		{"no connection", errEmitNoContext, false},
		{"write error", io.ErrClosedPipe, true},
		{"short write", fmt.Errorf("transport: ship: %w", io.ErrShortWrite), true},
		{"cancelled", context.Canceled, true},
	}
	for _, o := range outcomes {
		t.Run(o.name, func(t *testing.T) {
			primary := memorywal.NewStore(8, 64)
			data := make([]byte, 64)
			lsn, err := primary.Write(1, data)
			if err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			fail := true
			var sent []uint64
			emit := func(_ EmitKind, _ uint32, l uint64, _ []byte) error {
				mu.Lock()
				defer mu.Unlock()
				if fail {
					return o.err
				}
				sent = append(sent, l)
				return nil
			}
			// No timer interference: the test drives every opportunity.
			s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit,
				WalShipperConfig{IdleSleep: time.Hour})
			defer s.Stop()
			if err := s.Activate(0); err != nil {
				t.Fatal(err)
			}

			s.drainOpportunity()
			if c := s.Cursor(); c != 0 {
				t.Fatalf("scan: cursor=%d after an emit that wrote nothing, want 0", c)
			}
			wrote, err := s.NotifyAppendWrote(1, lsn, data)
			if wrote || (err != nil) != o.wantErr {
				t.Fatalf("live: wrote=%v err=%v, want wrote=false and error=%v", wrote, err, o.wantErr)
			}
			if o.wantErr && !errors.Is(err, o.err) {
				t.Fatalf("live: err=%v does not carry %v", err, o.err)
			}
			if c := s.Cursor(); c != 0 {
				t.Fatalf("live: cursor=%d after an emit that wrote nothing, want 0", c)
			}

			mu.Lock()
			fail = false
			mu.Unlock()
			wrote, err = s.NotifyAppendWrote(1, lsn, data)
			if err != nil || !wrote || s.Cursor() != lsn {
				t.Fatalf("after recovery: wrote=%v err=%v cursor=%d, want lsn %d sent", wrote, err, s.Cursor(), lsn)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(sent) != 1 || sent[0] != lsn {
				t.Fatalf("sent=%v, want [%d] once", sent, lsn)
			}
		})
	}
}

// With no connection, a live write above an unsent entry holds: the debt
// scan stops at the first unsent entry and the drive ends there, rather
// than reading the live write as a tail gap past the cursor.
func TestWalShipper_NoConnectionLiveWriteAboveUnsentEntryHolds(t *testing.T) {
	primary := memorywal.NewStore(8, 64)
	data := make([]byte, 64)
	var lsn uint64
	for lba := uint32(0); lba < 2; lba++ {
		l, err := primary.Write(lba, data)
		if err != nil {
			t.Fatal(err)
		}
		lsn = l
	}
	emit := func(EmitKind, uint32, uint64, []byte) error { return errEmitNoContext }
	s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit,
		WalShipperConfig{IdleSleep: time.Hour})
	defer s.Stop()
	if err := s.Activate(0); err != nil {
		t.Fatal(err)
	}
	wrote, err := s.NotifyAppendWrote(1, lsn, data)
	if err != nil || wrote || s.Cursor() != 0 {
		t.Fatalf("lsn %d above unsent lsn 1, no connection: wrote=%v err=%v cursor=%d, want held (false, nil, 0)", lsn, wrote, err, s.Cursor())
	}
}
