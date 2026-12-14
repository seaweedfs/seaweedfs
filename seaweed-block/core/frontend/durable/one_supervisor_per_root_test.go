package durable_test

import (
	"errors"
	"runtime"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// One supervisor per durable root (sw-block mini and the
// sw-blockvolume@ unit): a second process opening a volume on a root a
// live process serves is refused, by the host volume lock and, with that
// lock off, by the store's own lock on its root. Neither can serve beside
// the other.
func TestASecondSupervisorOnOneDurableRootIsRefused(t *testing.T) {
	for _, hostLock := range []bool{true, false} {
		fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
		root, lockDir := t.TempDir(), t.TempDir()
		open := func() (*durable.DurableProvider, error) {
			cfg := durable.ProviderConfig{
				Impl: durable.ImplWALStoreChunk, StorageRoot: root,
				HostVolumeLock: hostLock, VolumeLockDirTestOnly: lockDir,
				BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks,
			}
			fixture.Configure(&cfg)
			p, err := durable.NewDurableProvider(cfg, v1View())
			if err != nil {
				return nil, err
			}
			t.Cleanup(func() { _ = p.Close() })
			_, err = p.EnsureStorage("v1")
			return p, err
		}
		first, err := open() // mini's blockvolume, say
		if err != nil {
			t.Fatalf("host lock %v: first: %v", hostLock, err)
		}
		_, err = open() // the unit on the same root
		// Windows' byte-range lock fails the store's first read instead
		// (still a refusal); elsewhere the store's lock answers.
		if err == nil || (runtime.GOOS != "windows" && !errors.Is(err, storage.ErrWALStoreLocked)) {
			t.Fatalf("host lock %v: a second supervisor on the root: %v; want a refusal (%v)", hostLock, err, storage.ErrWALStoreLocked)
		}
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := open(); err != nil {
			t.Fatalf("host lock %v: after the first stopped, the root could not be opened: %v", hostLock, err)
		}
	}
}
