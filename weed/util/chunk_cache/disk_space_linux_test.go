//go:build linux

package chunk_cache

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// allocatedBytes is how much of the disk the file at name holds.
func allocatedBytes(t *testing.T, name string) int64 {
	t.Helper()
	var st syscall.Stat_t
	if err := syscall.Stat(name, &st); err != nil {
		t.Fatal(err)
	}
	return st.Blocks * 512
}

func TestNewCacheFilesReserveNoDiskSpace(t *testing.T) {
	// Plenty of room above the floor, and none kept at all: either way a
	// new file takes disk space only as chunks are written into it, so the
	// size a cache may grow to is not taken from the disk up front.
	useFakeDisk(t, 100<<20, 90<<20)
	dir := t.TempDir()
	for name, layer := range map[string]*OnDiskCacheLayer{
		"with a floor":    NewOnDiskCacheLayer(dir, "c2_2", 8<<20, 2, newDiskSpaceGuard(dir, minFreeSpace(t, "10MiB"))),
		"without a floor": NewOnDiskCacheLayer(t.TempDir(), "c2_2", 8<<20, 2, nil),
	} {
		defer layer.shutdown()
		if len(layer.diskCaches) != 2 {
			t.Fatalf("%s: layer has %d files, want 2", name, len(layer.diskCaches))
		}
		for _, v := range layer.diskCaches {
			if v.sizeLimit != 4<<20 {
				t.Errorf("%s: %s holds up to %d bytes, want 4 MiB", name, v.fileName, v.sizeLimit)
			}
			if got := allocatedBytes(t, v.fileName+".dat"); got != 0 || v.reserved != 0 {
				t.Errorf("%s: new %s holds %d bytes of the disk and counts %d as held, want none", name, v.fileName, got, v.reserved)
			}
		}
	}
}

func TestGivingBackEmptiesTheFileOnDisk(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()

	fid, data := testChunk(1)
	cache.SetChunk(fid, data)
	v := cache.diskCaches[1].diskCaches[0]
	name := v.fileName + ".dat"
	if got := allocatedBytes(t, name); got < int64(len(data)) {
		t.Fatalf("%s holds %d bytes of the disk after a %d byte chunk", name, got, len(data))
	}

	disk.setFree(10<<20 - 1)
	cache.giveBackSpace()
	if cachedChunk(cache, fid, data) {
		t.Fatalf("chunk still cached after the disk went under its floor")
	}
	if got := allocatedBytes(t, name); got != 0 {
		t.Errorf("%s still holds %d bytes of the disk after giving back", name, got)
	}
}

func TestOwnFilesCountTheBlocksTheyHold(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "c2_2_0.dat"))
	if err != nil {
		t.Fatal(err)
	}
	err = unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, 1<<20)
	f.Close()
	if err != nil {
		t.Skipf("fallocate not supported in %s: %v", dir, err)
	}

	// An empty cache file that preallocated 1 MiB, as one left behind by an
	// unclean exit soon after it opened, holds that 1 MiB of the disk.
	if got := cacheFilesSize(dir); got < 1<<20 {
		t.Errorf("cache files hold %d bytes, want the 1 MiB preallocated", got)
	}
}

func TestGivingBackFreesAnEarlierVersionsPreallocation(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	dir := t.TempDir()

	// An earlier version preallocated a cache file and exited before
	// writing a chunk into it: the file is empty and holds 1 MiB.
	name := filepath.Join(dir, "c1_3_0.dat")
	f, err := os.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	err = unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, 1<<20)
	f.Close()
	if err != nil {
		t.Skipf("fallocate not supported in %s: %v", dir, err)
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(name, old, old); err != nil {
		t.Fatal(err)
	}
	noteBoot(dir, currentBootId())

	cache := NewTieredChunkCache(2*1024, dir, 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()
	fid, data := testChunk(1)
	cache.SetChunk(fid, data)

	// The empty preallocated file goes first: it holds space and no chunk
	// newer than the one just written.
	disk.setFree(10<<20 - 1)
	cache.giveBackSpace()
	if got := allocatedBytes(t, name); got != 0 {
		t.Errorf("%s still holds %d bytes of the disk after giving back", name, got)
	}
	if !cachedChunk(cache, fid, data) {
		t.Errorf("the chunk just written went before the empty preallocated file")
	}
}
