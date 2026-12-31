package storage

import (
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
)

// A sync of the copy's record that fails is a fault of the disk. Under the
// manager it stops the store, and its owner is told, as after any other failed
// sync. Without it the page is written again on its next turn, as in 1.2. A page
// that cannot be written, for want of room say, is no fault in either.
func TestAFailedSyncOfTheRecordStopsAManagedStore(t *testing.T) {
	injected := errors.New("injected fault of the disk")
	file := func(t *testing.T) {
		real := syncSmallFile
		syncSmallFile = func(*os.File) error { return injected }
		t.Cleanup(func() { syncSmallFile = real })
	}
	dir := func(t *testing.T) {
		real := syncRecordDir
		syncRecordDir = func(string) error { return injected }
		t.Cleanup(func() { syncRecordDir = real })
	}
	for _, c := range []struct {
		name    string
		managed bool
		stops   bool
		spoil   func(*testing.T)
		page    error
	}{
		{"a page, managed", true, true, file, nil},
		{"its directory, managed", true, true, dir, nil},
		{"a page, no manager", false, false, file, nil},
		{"its directory, no manager", false, false, dir, nil},
		{"no room for a page, managed", true, false, nil, syscall.ENOSPC},
	} {
		t.Run(c.name, func(t *testing.T) {
			withV11Format(t)
			s, _ := v11Store(t)
			l := v11Attach(t, s, newFakeChunkRemote())
			s.recordSyncStops = c.managed
			var told atomic.Int64
			s.onFault = func(error) { told.Add(1) }
			writeSynced(t, s, 5, 5) // its page is due
			t.Run("the fault", func(t *testing.T) {
				if c.spoil != nil {
					c.spoil(t)
				}
				if c.page != nil {
					l.shadow.rec.testPageWriteErr = func(uint64) error { return c.page }
					defer func() { l.shadow.rec.testPageWriteErr = nil }()
				}
				if l.shadow.rec.Flush() == nil {
					t.Fatal("setup: the page was written")
				}
			})
			want := int64(0)
			if c.stops {
				want = 1
			}
			if stopped := s.Stopped() != nil; stopped != c.stops || told.Load() != want {
				t.Fatalf("the store stopped: %v, its owner was told %d times; want %v and %d", stopped, told.Load(), c.stops, want)
			}
			if !c.stops {
				if err := l.shadow.rec.Flush(); err != nil {
					t.Fatalf("the page on its next turn: %v", err)
				}
			}
		})
	}
}

// The upgrade's cursor is a file of the record too.
func TestAFailedSyncOfTheCursorStopsAManagedStore(t *testing.T) {
	withV11Format(t)
	s, _ := v11Store(t)
	l := v11Attach(t, s, newFakeChunkRemote())
	s.recordSyncStops = true
	p, err := newUpgradePass(chunkRecordDir(s.path), l.cfg.Epoch, l.numChunks, l.shadow.rec, l.upgradeCompare)
	if err != nil {
		t.Fatal(err)
	}
	p.wrote = s.noteLocalSync
	real := syncSmallFile
	syncSmallFile = func(*os.File) error { return errors.New("injected fault of the disk") }
	err = p.Rewind(0)
	syncSmallFile = real
	if err == nil || s.Stopped() == nil {
		t.Fatalf("the cursor: %v, the store stopped: %v; want an error and a stop", err, s.Stopped())
	}
}

// What the options say is there from the first call on.
func TestTheStoreHasItsOwnerFromTheOpening(t *testing.T) {
	path := t.TempDir() + "/v"
	told := 0
	opts := WALStoreOptions{OnFault: func(error) { told++ }, RecordSyncStops: true}
	s, err := CreateWALStoreWithOptions(path, 64, 4096, opts)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if s.onFault == nil || !s.recordSyncStops {
			t.Error("the store does not have what its options say")
		}
		_ = s.noteLocalSync(errLocalSync)
		if err := s.Close(); err != nil {
			t.Logf("the close after a fault: %v", err)
		}
		if s, err = OpenWALStoreWithOptions(path, opts); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.Close()
	if told != 2 {
		t.Errorf("the owner was told %d times; want once for each opening", told)
	}
}

// The attach that makes the record ends with a sync of the volume's directory.
func TestAFailedSyncAtTheEndOfTheUpgradeStopsAManagedStore(t *testing.T) {
	withV11Format(t)
	s, path := v11Store(t)
	s.recordSyncStops = true
	real := syncRecordDir
	t.Cleanup(func() { syncRecordDir = real })
	syncRecordDir = func(dir string) error {
		if dir == filepath.Dir(path) {
			return errors.New("injected fault of the disk")
		}
		return real(dir)
	}
	cfg := ctConfig(1)
	cfg.Bitmap = nil
	if _, err := attachChunkLayer(s, newFakeChunkRemote(), cfg); err == nil || s.Stopped() == nil {
		t.Fatalf("the attach: %v, the store stopped: %v; want an error and a stop", err, s.Stopped())
	}
}
