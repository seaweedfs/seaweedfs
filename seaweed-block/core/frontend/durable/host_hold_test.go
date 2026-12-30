package durable_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// makeStore leaves a good store of v1 in root.
func makeStore(t *testing.T, root string) {
	t.Helper()
	p := lockedProvider(t, root, t.TempDir(), testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks))
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

// The guard of a volume goes only when this process closed the local store
// clean, or did no more than read it. The lock is held from Take to the end and
// is not taken a second time by the provider.
func TestHostHoldTheGuardStaysUnlessTheStoreWasClosedClean(t *testing.T) {
	refused := errors.New("not this disk")
	for _, c := range []struct {
		name string
		work func(t *testing.T, root string, cfg *durable.ProviderConfig, open func() *durable.DurableProvider)
		stay bool
	}{
		{"a clean close", func(t *testing.T, _ string, _ *durable.ProviderConfig, open func() *durable.DurableProvider) {
			p := open()
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"a write had failed", func(t *testing.T, _ string, _ *durable.ProviderConfig, open func() *durable.DurableProvider) {
			p := open()
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			durable.SetTestWriteFailed(p, "v1")
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"an error where the store is made", func(t *testing.T, _ string, _ *durable.ProviderConfig, open func() *durable.DurableProvider) {
			p := open()
			durable.SetTestWALStoreFactory(p, func(string, bool) (*storage.WALStore, error) { return nil, refused })
			if _, err := p.EnsureStorage("v1"); !errors.Is(err, refused) {
				t.Fatalf("the making of the store: %v", err)
			}
			_ = p.Close()
		}, true},
		{"an error where the store is opened", func(t *testing.T, root string, _ *durable.ProviderConfig, open func() *durable.DurableProvider) {
			makeStore(t, root)
			p := open()
			durable.SetTestWALStoreFactory(p, func(string, bool) (*storage.WALStore, error) { return nil, refused })
			if _, err := p.EnsureStorage("v1"); !errors.Is(err, refused) {
				t.Fatalf("the opening of the store: %v", err)
			}
			_ = p.Close()
		}, true},
		{"a format check that fails once", func(t *testing.T, root string, _ *durable.ProviderConfig, open func() *durable.DurableProvider) {
			makeStore(t, root)
			good, err := os.ReadFile(filepath.Join(root, "v1.bin"))
			if err == nil {
				err = os.WriteFile(filepath.Join(root, "v1.bin"), []byte("no store"), 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
			p := open()
			if _, err := p.EnsureStorage("v1"); err == nil {
				t.Fatal("the control: a file that is no store opened")
			}
			_ = p.Close()
			if err := os.WriteFile(filepath.Join(root, "v1.bin"), good, 0o600); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"the copy of a stored volume, opened as walstore", func(t *testing.T, root string, cfg *durable.ProviderConfig, open func() *durable.DurableProvider) {
			makeStore(t, root)
			right := *cfg
			cfg.Impl, cfg.ChunkLayoutHeadFor, cfg.ChunkLayoutRemoteFor = durable.ImplWALStore, nil, nil
			p := open()
			if _, err := p.EnsureStorage("v1"); !errors.Is(err, durable.ErrImplKindMismatch) {
				t.Errorf("%v; want %v", err, durable.ErrImplKindMismatch)
			}
			_ = p.Close()
			*cfg = right
		}, false},
		{"refused before the store", func(t *testing.T, _ string, cfg *durable.ProviderConfig, open func() *durable.DurableProvider) {
			cfg.CheckRoot = func() error { return refused }
			p := open()
			if _, err := p.EnsureStorage("v1"); !errors.Is(err, refused) {
				t.Fatalf("the check of the root: %v", err)
			}
			_ = p.Close()
		}, false},
		{"ended before the provider", func(*testing.T, string, *durable.ProviderConfig, func() *durable.DurableProvider) {}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
			locks, root, guard := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "guard")
			hold := new(durable.HostHold)
			if err := hold.Take(locks, "v1"); err != nil {
				t.Fatal(err)
			}
			if err := new(durable.HostHold).Take(locks, "v1"); !errors.Is(err, storage.ErrWALStoreLocked) {
				t.Fatalf("a second hold: %v; want %v", err, storage.ErrWALStoreLocked)
			}
			if err := hold.Guard(guard, true); err != nil {
				t.Fatal(err)
			}
			cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: root,
				HostVolumeLock: true, VolumeLockDirTestOnly: locks, HostHold: hold,
				BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks}
			fixture.Configure(&cfg)
			c.work(t, root, &cfg, func() *durable.DurableProvider {
				p, err := durable.NewDurableProvider(cfg, v1View())
				if err != nil {
					t.Fatal(err)
				}
				return p
			})
			hold.End()

			next := new(durable.HostHold)
			if err := next.Take(locks, "v1"); err != nil {
				t.Fatalf("the lock was not let go: %v", err)
			}
			defer next.End()
			err := next.Guard(guard, false)
			if c.stay {
				if !errors.Is(err, durable.ErrUncleanEnd) {
					t.Errorf("the next start: %v; want %v", err, durable.ErrUncleanEnd)
				}
				return
			}
			if err != nil {
				t.Fatalf("the next start: %v", err)
			}
			cfg.HostHold, cfg.CheckRoot = next, nil
			p, err := durable.NewDurableProvider(cfg, v1View())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Errorf("the next start does not open the store: %v", err)
			}
			if err := p.Close(); err != nil {
				t.Error(err)
			}
		})
	}
}

// holesWork fails the test if the file system of dir makes no holes. nil: a
// system that has none.
var holesWork func(t *testing.T, dir string)

// A served volume with discard on: the guest gives chunks back, the hole fails,
// and the zeros in its place succeed. The volume reads right and closes without
// an error, and its guard stays all the same. The controls are a hole that is
// made and a system without holes: there the guard goes. A hole that fails for
// any other reason leaves the guard, so where holesWork the first control is a
// hole that was made.
func TestHostHoldTheGuardStaysAfterAHoleThatFailed(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		stay bool
	}{
		{"a fault of the disk", syscall.EIO, true},
		{"no room", syscall.ENOSPC, true},
		{"the hole is made", nil, false},
		{"no holes here", errors.ErrUnsupported, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			locks, root, guard, hold := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "guard"), new(durable.HostHold)
			if c.err == nil && holesWork != nil {
				holesWork(t, root)
			}
			if err := hold.Take(locks, "v1"); err != nil {
				t.Fatal(err)
			}
			defer hold.End()
			if err := hold.Guard(guard, true); err != nil {
				t.Fatal(err)
			}
			v := sbOpenWith(t, testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks), root, v1View(), pcBlocks, pcChunkBlocks, func(cfg *durable.ProviderConfig) {
				spaceBackOn(cfg)
				cfg.HostVolumeLock, cfg.VolumeLockDirTestOnly, cfg.HostHold = true, locks, hold
			})
			var holes atomic.Int64
			durable.StoreForTest(v.p, "v1").HolesForTest(func() error { holes.Add(1); return c.err })
			v.mustWrite(0, bytes.Repeat([]byte{0x5A}, 3*pcChunkBlocks*4096))
			v.mustFlush()
			v.checkpoint()
			if err := v.discard(sbRange{pcChunkBlocks, pcChunkBlocks}); err != nil {
				t.Fatal(err)
			}
			v.mustFlush()
			v.checkpoint()
			ctx, cancel := waits.Deadline(t, t.Context(), sbWait)
			defer cancel()
			if err := waits.Poll(ctx, "the flusher tries a hole", time.Millisecond, func(context.Context) (bool, error) { return holes.Load() > 0, nil }); err != nil {
				t.Fatal(err)
			}
			v.mustBe("before the chunk given back", 0, pcChunkBlocks, 0x5A)
			v.mustBe("the chunk given back", pcChunkBlocks, pcChunkBlocks, 0)
			v.mustBe("behind it", 2*pcChunkBlocks, pcChunkBlocks, 0x5A)
			if err := v.p.Close(); err != nil {
				t.Fatalf("the close: %v", err)
			}
			_, err := os.Lstat(guard)
			if gone := errors.Is(err, os.ErrNotExist); err != nil && !gone || gone == c.stay {
				t.Errorf("the guard after a close without an error: %v; want it there: %t", err, c.stay)
			}
		})
	}
}

// The clean close and the end of its time exclude each other: one of them is
// first, and the guard and the lock say which. After the limit both stay until
// the process is gone. A guard that stays after a close makes it no worse.
func TestHostHoldTheCloseOrItsLimit(t *testing.T) {
	for _, c := range []struct {
		name                string
		limitFirst, remains bool
	}{{"the close is first", false, false}, {"the limit is first", true, false}, {"the close is first and the guard cannot be removed", false, true}} {
		t.Run(c.name, func(t *testing.T) {
			locks, root, guard, hold := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "guard"), new(durable.HostHold)
			if err := hold.Take(locks, "v1"); err != nil {
				t.Fatal(err)
			}
			defer durable.LetGoForTest(hold)
			if err := hold.Guard(guard, true); err != nil {
				t.Fatal(err)
			}
			cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: root, BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks,
				HostVolumeLock: true, VolumeLockDirTestOnly: locks, HostHold: hold}
			testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks).Configure(&cfg)
			p, err := durable.NewDurableProvider(cfg, v1View())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			if c.remains { // a directory with something in it is not removed
				if err := errors.Join(os.Remove(guard), os.MkdirAll(filepath.Join(guard, "x"), 0o700)); err != nil {
					t.Fatal(err)
				}
			}
			if c.limitFirst {
				if clean, _ := hold.Limit(); clean {
					t.Error("the limit before the close: clean")
				}
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			if clean, remains := hold.Limit(); clean == c.limitFirst || remains != c.remains {
				t.Errorf("after the close: clean %t, the guard remains %t; want %t, %t", clean, remains, !c.limitFirst, c.remains)
			}
			var gone, locked error // the only errors that are right
			if c.limitFirst {
				locked = storage.ErrWALStoreLocked
			} else if !c.remains {
				gone = os.ErrNotExist
			}
			if _, err := os.Lstat(guard); !errors.Is(err, gone) {
				t.Errorf("the guard: %v; want %v", err, gone)
			}
			next := new(durable.HostHold) // a second start, while this process is still there
			err = next.Take(locks, "v1")
			if c.remains {
				if err := next.Guard(guard, true); !errors.Is(err, durable.ErrUncleanEnd) {
					t.Errorf("a second start with the guard still there: %v; want %v", err, durable.ErrUncleanEnd)
				}
			}
			next.End()
			if !errors.Is(err, locked) {
				t.Errorf("a second start takes the lock: %v; want %v", err, locked)
			}
		})
	}
}

// The guard is taken away after the decision. While that call hangs in the kernel,
// the end of the time waits for nothing: the close was clean, and nobody knows yet
// that the guard is gone.
func TestHostHoldTheLimitWaitsForNoDisk(t *testing.T) {
	locks, guard, hold := t.TempDir(), filepath.Join(t.TempDir(), "guard"), new(durable.HostHold)
	if err := errors.Join(hold.Take(locks, "v1"), hold.Guard(guard, true)); err != nil {
		t.Fatal(err)
	}
	hangs, goOn := make(chan struct{}), make(chan struct{})
	durable.SlowGuardForTest(t, func() { close(hangs); <-goOn })
	closed := make(chan struct{})
	go func() { hold.End(); close(closed) }()
	<-hangs
	limit := make(chan [2]bool, 1)
	go func() { clean, remains := hold.Limit(); limit <- [2]bool{clean, remains} }()
	ctx, cancel := waits.Deadline(t, t.Context(), sbWait)
	defer cancel()
	select {
	case got := <-limit:
		if got != [2]bool{true, true} {
			t.Errorf("clean %t, the guard remains %t; want both", got[0], got[1])
		}
	case <-ctx.Done():
		t.Error("the end of the time waits for the call that takes the guard away")
	}
	next := new(durable.HostHold)
	if err := next.Take(locks, "v1"); !errors.Is(err, storage.ErrWALStoreLocked) {
		t.Errorf("a second start takes the lock while the guard is being taken away: %v", err)
	}
	next.End()
	close(goOn)
	<-closed
	if clean, remains := hold.Limit(); !clean || remains {
		t.Errorf("after the call: clean %t, the guard remains %t; want clean, and gone", clean, remains)
	}
}

// The disk is full, so the checkpoint of the close gets no room in the map's
// file. No write was lost and no sync failed: the next start is let in and has
// what the guest wrote. After any other error, and after a sync that failed too,
// the guard stays.
func TestHostHoldTheGuardGoesAfterACloseWithoutRoom(t *testing.T) {
	for _, c := range []struct {
		name     string
		err      error
		sync     error
		stay, ok bool
	}{
		{"there is room", nil, nil, false, true},
		{"no room", syscall.ENOSPC, nil, false, false},
		{"the quota is used up", syscall.EDQUOT, nil, false, false},
		{"another error", syscall.EIO, nil, true, false},
		{"no room, and a sync fails", syscall.ENOSPC, syscall.EIO, true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			locks, root, guard := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "guard")
			f := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
			start := func(first bool) (*durable.HostHold, *sbVolume, error) {
				hold := new(durable.HostHold)
				if err := hold.Take(locks, "v1"); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(hold.End)
				if err := hold.Guard(guard, first); err != nil {
					return hold, nil, err
				}
				return hold, sbOpenWith(t, f, root, v1View(), pcBlocks, pcChunkBlocks, func(cfg *durable.ProviderConfig) {
					cfg.HostVolumeLock, cfg.VolumeLockDirTestOnly, cfg.HostHold = true, locks, hold
				}), nil
			}
			hold, v, err := start(true)
			if err != nil {
				t.Fatal(err)
			}
			v.mustWrite(0, bytes.Repeat([]byte{0x5A}, pcChunkBlocks*4096))
			v.mustFlush()
			v.checkpoint()
			s := durable.StoreForTest(v.p, "v1")
			if c.err != nil {
				s.FailMapWritesForTest(c.err)
			}
			v.mustWrite(0, bytes.Repeat([]byte{0x5B}, 4096))
			v.mustFlush()
			if c.sync != nil {
				s.WrapSyncForTest(func(func() error) error { return c.sync })
				v.mustWrite(1, bytes.Repeat([]byte{0x5C}, 4096))
				if _, err := s.Sync(); err == nil {
					t.Fatal("setup: the sync did not fail")
				}
			}
			if err := v.p.Close(); (err == nil) != c.ok {
				t.Fatalf("the close: %v; want an error: %t", err, !c.ok)
			}
			hold.End()
			_, v, err = start(false)
			if c.stay {
				if !errors.Is(err, durable.ErrUncleanEnd) {
					t.Errorf("the next start: %v; want %v", err, durable.ErrUncleanEnd)
				}
				return
			}
			if err != nil {
				t.Fatalf("the next start: %v", err)
			}
			v.mustBe("the last write", 0, 1, 0x5B)
			v.mustBe("behind it", 1, pcChunkBlocks-1, 0x5A)
			if err := v.p.Close(); err != nil {
				t.Error(err)
			}
		})
	}
}
