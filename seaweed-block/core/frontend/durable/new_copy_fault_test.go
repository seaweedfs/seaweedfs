package durable

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A new copy whose making fails has no hold: no guest had data in it and the
// record does not name it. No opening is sent for it, and the guard stays, so no
// start of this boot takes what the failed sync left for good. From the moment
// the opening may be sent on, a fault is one like any other.
func TestANewCopyWhoseMakingFails(t *testing.T) {
	failed := errors.New("the sync failed")
	fail := func(ws *storage.WALStore) { ws.WrapSyncForTest(func(func() error) error { return failed }) }
	for _, c := range []struct {
		name  string
		seed  func(good func(*storage.WALStore, uint64) error) func(*storage.WALStore, uint64) error
		after bool // the sync fails after the opening
		at    bool // the sync fails while the opening is at the store
		lost  bool // and the store does not take the opening, and does not answer
	}{
		{"in its seed", func(good func(*storage.WALStore, uint64) error) func(*storage.WALStore, uint64) error {
			return func(ws *storage.WALStore, p uint64) error { fail(ws); return good(ws, p) }
		}, false, false, false},
		{"after its seed", func(good func(*storage.WALStore, uint64) error) func(*storage.WALStore, uint64) error {
			return func(ws *storage.WALStore, p uint64) error {
				if err := good(ws, p); err != nil {
					return err
				}
				fail(ws)
				if err := good(ws, p+1); !errors.Is(err, failed) {
					t.Errorf("the control: the sync ended with %v", err)
				}
				return nil // a sync beside the making: nobody who makes the copy has noticed
			}
		}, false, false, false},
		{"while its opening is at the store", nil, false, true, false},
		{"while its opening is at the store, which does not take it", nil, false, true, true},
		{"the control: after its opening", func(good func(*storage.WALStore, uint64) error) func(*storage.WALStore, uint64) error {
			return good
		}, true, false, false},
	} {
		for _, restore := range []bool{false, true} {
			t.Run(map[bool]string{false: "first start, ", true: "restore, "}[restore]+c.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				defer cancel()
				f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
				cat, ref, blobs, at, data := movedNamed(t, f)
				var r layout.Restore
				if restore {
					old := openAtProvider(t, t.TempDir(), cat, ref, "srv-a", noMaster)
					if _, err := old.EnsureStorage("v1"); err != nil {
						t.Fatal(err)
					}
					if err := old.OpenAt(ctx, "v1", at); err != nil {
						t.Fatal(err)
					}
					h, _, err := cat.ReadHead(ctx, ref)
					if err != nil {
						t.Fatal(err)
					}
					r = layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, History: h.History(), OldHolder: h.Holder, Fenced: layout.FencedOff}
				}
				was, _, err := cat.ReadHead(ctx, ref)
				if err != nil {
					t.Fatal(err)
				}

				p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
				told := make(chan error, 8)
				hold, guard := new(HostHold), filepath.Join(t.TempDir(), "guard")
				if err := errors.Join(hold.Take(t.TempDir(), "v1"), hold.Guard(guard, true)); err != nil {
					t.Fatal(err)
				}
				// As in the program: no record write is sent after a fault, so what
				// was lost is not sent again beside the rest of this test.
				var faulted atomic.Bool
				cat.AskBeforeRecordWrite(func() bool { return !faulted.Load() })
				p.cfg.OnDiskFault = func(err error) { faulted.Store(true); told <- err }
				p.cfg.HostVolumeLock, p.cfg.HostHold = true, hold
				ws, err := p.EnsureStorage("v1")
				if err != nil {
					t.Fatal(err)
				}
				good := seedTargetCopy
				if c.seed != nil {
					seedTargetCopy = c.seed(good)
				}
				t.Cleanup(func() { seedTargetCopy = good })
				sent := f.heads.Load()
				if c.at {
					f.unapplied.Store(c.lost)
					var met atomic.Bool
					atHead := func() {
						f.armed.Store(c.lost)
						if !met.CompareAndSwap(false, true) {
							return
						}
						if len(told) != 0 {
							t.Error("a fault was told before the opening was at the store")
						}
						fail(ws.(*storage.WALStore))
						if err := good(ws.(*storage.WALStore), was.Position+1); !errors.Is(err, failed) {
							t.Errorf("the control: the sync ended with %v", err)
						}
					}
					f.atHead.Store(&atHead)
				}
				if restore {
					err = p.RecoverAt(ctx, "v1", r)
				} else {
					err = p.OpenAt(ctx, "v1", at)
				}
				if c.lost { // its settlement runs beside this
					if err := waits.Absent(ctx, "a second opening after the fault", 300*time.Millisecond, func() bool { return f.heads.Load()-sent > 1 }); err != nil {
						t.Error(err)
					}
				}
				f.atHead.Store(nil) // the store takes writes again
				f.unapplied.Store(false)
				f.armed.Store(false)
				sent = f.heads.Load() - sent
				reader, readErr := chunkstore.NewBCatalog(f, blobs, "/open-at") // cat would send a lost opening again
				if readErr != nil {
					t.Fatal(readErr)
				}
				now, _, readErr := reader.ReadHead(ctx, ref)
				if readErr != nil {
					t.Fatal(readErr)
				}
				if c.at {
					if sent != 1 || (now.Gen == was.Gen) != c.lost {
						t.Errorf("%d openings came to the store, want the one that met the fault; the record is at %d, was at %d", sent, now.Gen, was.Gen)
					}
				} else if c.after {
					if err != nil || now.Gen == was.Gen {
						t.Fatalf("the control: the opening ended with %v; the record is at %d, was at %d", err, now.Gen, was.Gen)
					}
					fail(ws.(*storage.WALStore))
					_, _ = p.Backend("v1").Write(ctx, 0, data)
					_ = p.Backend("v1").Sync(ctx)
				} else if err == nil || now.Gen != was.Gen || sent != 0 {
					t.Errorf("the opening of a copy whose making failed ended with %v; %d came to the store; the record is at %d, was at %d", err, sent, now.Gen, was.Gen)
				}
				if got := len(told); got != map[bool]int{false: 0, true: 1}[c.after || c.at] {
					t.Errorf("the owner was told of %d faults", got)
				}
				_ = p.Close()
				hold.End()
				if _, err := os.Lstat(guard); err != nil {
					t.Errorf("the guard of the failed copy: %v; want it there", err)
				}
			})
		}
	}
}
