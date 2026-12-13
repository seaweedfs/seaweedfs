//go:build swblock_format_v3_test

package transport

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// On the v3 store a scan is inclusive and refuses to start at an installed
// BASE. A seal whose cursor is that BASE still reaches the store's head when
// the next LSN is retained: it asks for the first unsent LSN.
func TestWalShipperSealResumesAfterAnInstalledBase(t *testing.T) {
	primary := v3Rep(t)
	const baseLSN = 5
	install, err := primary.BeginBaseInstall(baseLSN, [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	if err := install.WriteBase(0, v3RepBlk(1)); err != nil {
		t.Fatal(err)
	}
	if err := install.MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
	emit := newRecordingEmit()
	cfg := DefaultWalShipperConfig()
	cfg.IdleSleep = time.Hour
	s := NewWalShipperWithOptions("r1", HeadSourceFromStorage(primary), primary, emit.Func(), cfg)
	defer s.Stop()
	if err := s.StartSession(baseLSN); err != nil {
		t.Fatal(err)
	}
	if err := s.DrainBacklog(context.Background()); err != nil {
		t.Fatal(err)
	}
	wanted, err := primary.Write(1, v3RepBlk(2))
	if err != nil || wanted != baseLSN+1 {
		t.Fatalf("write (%d, %v), want %d", wanted, err, baseLSN+1)
	}
	seen := uint64(0)
	if err := primary.ScanLBAs(wanted, func(e storage.RecoveryEntry) error { seen = e.LSN; return nil }); err != nil || seen != wanted {
		t.Fatalf("precondition: LSN %d is not readable from the store (saw %d, %v)", wanted, seen, err)
	}
	if err := s.SealSession(); err != nil {
		t.Fatalf("seal refused a retained suffix starting at LSN %d: %v", wanted, err)
	}
	if got := s.Cursor(); got != wanted {
		t.Fatalf("seal cursor=%d, want %d", got, wanted)
	}
}
