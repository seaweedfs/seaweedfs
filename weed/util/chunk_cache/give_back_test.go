package chunk_cache

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

// TestMain keeps the give-back loop of the caches the tests create out of
// their way; a test that wants it running says so with giveBackEvery.
func TestMain(m *testing.M) {
	giveBackInterval = time.Hour
	os.Exit(m.Run())
}

// giveBackEvery makes the caches a test creates from now on look at their
// disk every d.
func giveBackEvery(t *testing.T, d time.Duration) {
	t.Helper()
	saved := giveBackInterval
	giveBackInterval = d
	t.Cleanup(func() { giveBackInterval = saved })
}

// fillFiles writes 4 KiB chunks, numbered from first, into the 4 KiB layer of
// a cache with 1 KiB units until the layer has started files more files after
// its first; the files fill in turn, each later one with newer chunks. It
// returns the number after the last chunk written.
func fillFiles(t *testing.T, c *TieredChunkCache, first, files int) (next int) {
	t.Helper()
	layer := c.diskCaches[1]
	fits := int(layer.diskCaches[0].sizeLimit / int64(cacheHeaderSize+4096))
	next = first
	for f := 0; f < files; f++ {
		for i := 0; i < fits; i++ {
			fid, data := testChunk(next)
			c.SetChunk(fid, data)
			next++
		}
		// The next file's chunks are newer, by the clock too.
		time.Sleep(2 * time.Millisecond)
	}
	return next
}

// oldestHeld is how much disk space the file holding the oldest chunks holds.
func oldestHeld(c *TieredChunkCache) uint64 {
	layer, i := c.oldestHeldFile()
	if layer == nil {
		return 0
	}
	return uint64(layer.diskCaches[i].reserved)
}

func cachedChunks(c *TieredChunkCache, from, to int) (n int) {
	for i := from; i < to; i++ {
		if fid, data := testChunk(i); cachedChunk(c, fid, data) {
			n++
		}
	}
	return n
}

func TestDiskCacheGivesBackItsOldestFileUnderMinFreeSpace(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()

	// A full file of older chunks, then a file with one newer chunk.
	newest := fillFiles(t, cache, 1, 1)
	fid, data := testChunk(newest)
	cache.SetChunk(fid, data)
	if got := cachedChunks(cache, 1, newest+1); got != newest {
		t.Fatalf("%d of %d chunks cached", got, newest)
	}

	// At the floor nothing is given back.
	disk.setFree(10 << 20)
	cache.giveBackSpace()
	if got := cachedChunks(cache, 1, newest+1); got != newest {
		t.Fatalf("%d of %d chunks left with the disk at its floor", got, newest)
	}

	// A byte under it: the file of older chunks goes, the newest stays.
	disk.setFree(10<<20 - 1)
	cache.giveBackSpace()
	if got := cachedChunks(cache, 1, newest); got != 0 {
		t.Errorf("%d of the older chunks left after giving back", got)
	}
	if !cachedChunk(cache, fid, data) {
		t.Errorf("the newest chunk went with the file of older ones")
	}

	// Far under it: the rest goes, and nothing new is taken.
	disk.setFree(1 << 20)
	cache.giveBackSpace()
	if cachedChunk(cache, fid, data) {
		t.Errorf("the newest chunk is still cached with the disk far under its floor")
	}
	fid, data = testChunk(newest + 1)
	cache.SetChunk(fid, data)
	if cachedChunk(cache, fid, data) {
		t.Errorf("a chunk took new space on a disk under its floor")
	}

	// Once the disk has room again the cache fills it again.
	disk.setFree(50 << 20)
	cache.SetChunk(fid, data)
	if !cachedChunk(cache, fid, data) {
		t.Errorf("chunk not cached once the disk is back above its floor")
	}
}

func TestDiskCacheGivesBackTheOldestChunksOfAnyLayer(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()

	// An 8 KiB chunk lands in the big chunk layer, then a 4 KiB one, newer,
	// in the middle layer.
	bigFid, big := "1,1aabbccdd", bytes.Repeat([]byte{1}, 8192)
	cache.SetChunk(bigFid, big)
	time.Sleep(2 * time.Millisecond)
	fid, data := testChunk(2)
	cache.SetChunk(fid, data)

	disk.setFree(10<<20 - 1)
	cache.giveBackSpace()
	if cachedChunk(cache, bigFid, big) {
		t.Errorf("the older chunk of the big chunk layer is still cached")
	}
	if !cachedChunk(cache, fid, data) {
		t.Errorf("the newer chunk of the middle layer went first")
	}
}

func TestDiskCacheGivesBackNoMoreThanTheShortfallItFound(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()

	// Two full files, oldest first, and a third with one chunk.
	second := fillFiles(t, cache, 1, 1)
	newest := fillFiles(t, cache, second, 1)
	fid, data := testChunk(newest)
	cache.SetChunk(fid, data)

	// A byte more than the oldest file holds is missing, and the disk
	// never shows anything given back: the cache empties the two oldest
	// files, the second one more than covering what it found missing, and
	// keeps the newest.
	held := oldestHeld(cache)
	disk.setFree(10<<20 - held - 1)
	cache.giveBackSpace()
	if got := cachedChunks(cache, 1, newest); got != 0 {
		t.Errorf("%d chunks of the two oldest files left", got)
	}
	if !cachedChunk(cache, fid, data) {
		t.Errorf("the newest file was emptied too, past the shortfall")
	}
}

func TestCachesSharingADiskDoNotAllGiveBackTheSameShortfall(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()

	second := fillFiles(t, cache, 1, 1)
	newest := fillFiles(t, cache, second, 1)

	// Two files' worth is missing. By the time this cache has emptied its
	// oldest file, another cache on the disk has given back the rest: the
	// disk is at its floor again, and this cache keeps its other files.
	held := oldestHeld(cache)
	disk.setFree(10<<20 - 2*held)
	looks := 0
	diskStatusOf = func(dir string) (*volume_server_pb.DiskStatus, error) {
		looks++
		if looks == 2 {
			disk.setFree(10 << 20)
		}
		return disk.status(dir)
	}
	cache.giveBackSpace()
	if got := cachedChunks(cache, 1, second); got != 0 {
		t.Errorf("%d chunks of the oldest file left", got)
	}
	if got, want := cachedChunks(cache, second, newest), newest-second; got != want {
		t.Errorf("%d of the %d chunks of the second file left once the disk was back at its floor", got, want)
	}
}

func TestDiskCacheGivesBackOnItsOwn(t *testing.T) {
	giveBackEvery(t, 5*time.Millisecond)
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	t.Cleanup(cache.Shutdown)

	fid, data := testChunk(1)
	cache.SetChunk(fid, data)
	disk.setFree(10<<20 - 1)
	deadline := time.Now().Add(10 * time.Second)
	for cachedChunk(cache, fid, data) {
		if time.Now().After(deadline) {
			t.Fatalf("chunk still cached 10s after the disk went under its floor")
		}
		time.Sleep(5 * time.Millisecond)
	}

	done := make(chan struct{})
	go func() {
		cache.Shutdown()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("Shutdown did not return: the give-back loop did not stop")
	}
}

func TestNoGivingBackWithoutAFloor(t *testing.T) {
	giveBackEvery(t, 5*time.Millisecond)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, nil)
	defer cache.Shutdown()
	if cache.stopGivingBack != nil {
		t.Errorf("a cache keeping no free space runs a give-back loop")
	}
}

// readAll reads chunks from through to, hits and misses alike, so every file
// of every layer is looked into.
func readAll(c *TieredChunkCache, from, to int) {
	for i := from; i <= to; i++ {
		fid, data := testChunk(i)
		c.IsInCache(fid, true)
		cachedChunk(c, fid, data)
	}
}

func TestAFileThatFailsToResetStaysClosedInPlace(t *testing.T) {
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, nil)
	defer cache.Shutdown()

	layer := cache.diskCaches[1]
	files := len(layer.diskCaches)
	lastFile := layer.diskCaches[files-1]
	if err := os.Chmod(lastFile.fileName+".dat", 0444); err != nil {
		t.Fatal(err)
	}

	// Filling the front file rotates the last one in, which cannot open
	// again: the chunk is not cached, and the file stays where it is,
	// closed, while the layer keeps the others.
	next := fillFiles(t, cache, 1, 1)
	fid, data := testChunk(next)
	cache.SetChunk(fid, data)
	if cachedChunk(cache, fid, data) {
		t.Fatalf("chunk cached though the file it needed failed to reset")
	}
	if got := len(layer.diskCaches); got != files {
		t.Fatalf("layer has %d files after a reset failed, want all %d", got, files)
	}
	if layer.diskCaches[files-1].isOpen() {
		t.Fatalf("the file that failed to reset is open")
	}
	// Reads look into every file: the closed one must not panic them.
	readAll(cache, 1, next)

	// More chunks while the retry waits touch no other file: the front
	// file keeps its chunks.
	if err := os.Chmod(lastFile.fileName+".dat", 0644); err != nil {
		t.Fatal(err)
	}
	for i := next; i < next+5; i++ {
		fid, data := testChunk(i)
		cache.SetChunk(fid, data)
		if cachedChunk(cache, fid, data) {
			t.Fatalf("chunk %d cached before the failed file's retry was due", i)
		}
	}
	if got, want := cachedChunks(cache, 1, next), next-1; got != want {
		t.Errorf("%d of the %d chunks of the front file left while the retry waited", got, want)
	}

	// Once the retry is due, the file opens again and takes the chunk.
	layer.resetRetryAt = time.Time{}
	cache.SetChunk(fid, data)
	if !cachedChunk(cache, fid, data) {
		t.Errorf("chunk not cached once the failed file could reset")
	}
	for i, v := range layer.diskCaches {
		if !v.isOpen() {
			t.Errorf("file %d of the layer is still closed", i)
		}
	}
}

func TestGivingBackPastAFileThatFailsToReset(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()

	second := fillFiles(t, cache, 1, 1)
	newest := fillFiles(t, cache, second, 1)
	layer, i := cache.oldestHeldFile()
	oldest := layer.diskCaches[i]
	// A directory in the place of its index: the reset truncates the data,
	// then cannot open the file again. The file is closed first, so its
	// index can be replaced on Windows too; giving back takes a closed file
	// that holds disk space once its layer's retry is due, as it is here.
	oldest.Shutdown()
	if err := os.Remove(oldest.fileName + ".idx"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(oldest.fileName+".idx", 0o755); err != nil {
		t.Fatal(err)
	}

	// The oldest file fails to reset: it is closed, its chunks unreadable,
	// and reads still look into the layer without panicking. Its data was
	// truncated, so it gave its space back, and the newer file stays.
	disk.setFree(10<<20 - 1)
	cache.giveBackSpace()
	if oldest.isOpen() {
		t.Fatalf("the file that failed to reset is open")
	}
	readAll(cache, 1, newest)
	if got := cachedChunks(cache, 1, second); got != 0 {
		t.Errorf("%d chunks of the closed file still read", got)
	}
	if got, want := cachedChunks(cache, second, newest), newest-second; got != want {
		t.Errorf("%d of the %d newer chunks left", got, want)
	}
	// Further give-backs pass over the closed file.
	cache.giveBackSpace()
	if got := cachedChunks(cache, second, newest); got != 0 {
		t.Errorf("%d newer chunks left after a give-back past the closed file", got)
	}
}

func TestGivingBackRetriesAFileItCouldNotTruncate(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()

	second := fillFiles(t, cache, 1, 1)
	newest := fillFiles(t, cache, second, 1)
	layer, i := cache.oldestHeldFile()
	oldest := layer.diskCaches[i]
	// A directory in the place of its data file: truncating it fails, so the
	// file still holds its disk space. The file is closed first, so its data
	// file can be replaced on Windows too.
	oldest.Shutdown()
	dat := oldest.fileName + ".dat"
	if err := os.Remove(dat); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dat, 0o755); err != nil {
		t.Fatal(err)
	}

	// The oldest file gives nothing back, so the newer one goes in the same
	// pass.
	disk.setFree(10<<20 - 1)
	cache.giveBackSpace()
	if oldest.isOpen() || oldest.reserved <= 0 {
		t.Fatalf("the file that could not be truncated: open %v, holding %d, want closed and holding its space", oldest.isOpen(), oldest.reserved)
	}
	if got := cachedChunks(cache, second, newest); got != 0 {
		t.Errorf("%d newer chunks left, though the oldest file gave nothing back", got)
	}

	// Once it can be truncated, the file is tried again, but not before its
	// layer's retry is due.
	if err := os.Remove(dat); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dat, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	cache.giveBackSpace()
	if layer.diskCaches[i].isOpen() {
		t.Fatalf("the file was tried again before its layer's retry was due")
	}
	layer.resetRetryAt = time.Time{}
	cache.giveBackSpace()
	if v := layer.diskCaches[i]; !v.isOpen() || v.reserved != 0 {
		t.Errorf("after the retry: open %v, holding %d, want an open, empty file", v.isOpen(), v.reserved)
	}
}

func TestShutdownStopsGivingBackBetweenFiles(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	next := fillFiles(t, cache, 1, 2)

	// Shutdown has begun: a give-back in progress empties nothing more.
	disk.setFree(1 << 20)
	cache.stopOnce.Do(func() { close(cache.stopGivingBack) })
	cache.giveBackSpace()
	if got := cachedChunks(cache, 1, next); got != next-1 {
		t.Errorf("%d of %d chunks left after a give-back that Shutdown had stopped", got, next-1)
	}
	cache.Shutdown()
	cache.Shutdown()
}

func TestNoGivingBackWhenTheDiskCannotBeRead(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()
	fid, data := testChunk(1)
	cache.SetChunk(fid, data)

	disk.setFree(1 << 20)
	disk.mu.Lock()
	disk.err = errors.New("statfs failed")
	disk.mu.Unlock()
	cache.giveBackSpace()

	disk.mu.Lock()
	disk.err, disk.all = nil, 0
	disk.mu.Unlock()
	cache.giveBackSpace()
	if !cachedChunk(cache, fid, data) {
		t.Errorf("chunk given back on a disk whose free space could not be read")
	}
}

func TestGivingBackOrdersFilesLoadedFromDiskWithNewOnes(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	dir := t.TempDir()

	// A cache that exited leaves a full file of older chunks behind.
	before := NewTieredChunkCache(2*1024, dir, 1024, 1024, minFreeSpace(t, "10"))
	next := fillFiles(t, before, 1, 1)
	before.Shutdown()

	// The cache reopened there writes a newer chunk; the old file, known
	// only by its modification time, still holds the oldest chunks.
	cache := NewTieredChunkCache(2*1024, dir, 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()
	// The first chunk of a file, at offset 0, can drop out of its map when
	// the map is rebuilt from the .idx on reopening, which takes offset 0
	// for a deletion; count from the second.
	if got := cachedChunks(cache, 2, next); got != next-2 {
		t.Fatalf("%d of %d chunks found after reopening", got, next-2)
	}
	fid, data := testChunk(next)
	cache.SetChunk(fid, data)

	disk.setFree(10<<20 - 1)
	cache.giveBackSpace()
	if got := cachedChunks(cache, 1, next); got != 0 {
		t.Errorf("%d chunks of the file loaded from disk left", got)
	}
	if !cachedChunk(cache, fid, data) {
		t.Errorf("the chunk written after reopening went first")
	}
}

// TestGivingBackUnderConcurrentUse gives back space while writers and readers
// use the cache and the disk keeps crossing its floor; run it with -race.
func TestGivingBackUnderConcurrentUse(t *testing.T) {
	giveBackEvery(t, time.Millisecond)
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(16*1024, t.TempDir(), 256, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()

	stop := make(chan struct{})
	var flipper sync.WaitGroup
	flipper.Add(1)
	go func() {
		defer flipper.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if i%3 == 0 {
				disk.setFree(5 << 20)
			} else {
				disk.setFree(50 << 20)
			}
			time.Sleep(time.Millisecond)
		}
	}()

	var workers sync.WaitGroup
	for w := 0; w < 4; w++ {
		workers.Add(1)
		go func(w int) {
			defer workers.Done()
			buf := make([]byte, 9000)
			for i := 0; i < 400; i++ {
				fid := fmt.Sprintf("%d,%xaabbccdd", w+1, i+1)
				data := bytes.Repeat([]byte{byte(w*31 + i)}, 512+(i%9)*1000)
				cache.SetChunk(fid, data)
				if n, _ := cache.ReadChunkAt(buf[:len(data)], fid, 0); n == len(data) && !bytes.Equal(buf[:n], data) {
					t.Errorf("chunk %s read back wrong data", fid)
				}
				cache.IsInCache(fid, true)
			}
		}(w)
	}
	workers.Wait()
	close(stop)
	flipper.Wait()
}

func TestAFrontFileThatFailedToResetOpensAgainForTheNextChunk(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()

	fid, data := testChunk(1)
	cache.SetChunk(fid, data)
	layer := cache.diskCaches[1]
	front := layer.diskCaches[0]
	if err := os.Chmod(front.fileName+".dat", 0444); err != nil {
		t.Fatal(err)
	}

	// Giving back empties the front file, which fails to reset: closed.
	disk.setFree(10<<20 - 1)
	cache.giveBackSpace()
	if front.isOpen() || layer.diskCaches[0] != front {
		t.Fatalf("front file open %v, in place %v after its reset failed", front.isOpen(), layer.diskCaches[0] == front)
	}

	// The next chunk, once the retry is due, opens it again in place.
	disk.setFree(50 << 20)
	if err := os.Chmod(front.fileName+".dat", 0644); err != nil {
		t.Fatal(err)
	}
	layer.resetRetryAt = time.Time{}
	fid, data = testChunk(2)
	cache.SetChunk(fid, data)
	if !cachedChunk(cache, fid, data) {
		t.Errorf("chunk not cached in the front file opened again")
	}
	if !layer.diskCaches[0].isOpen() {
		t.Errorf("front file still closed")
	}
}

// A file that failed to reset is closed, so another cache of the directory can
// open it. The retry must not empty it under that one.
func TestAFileThatFailedToResetIsLeftToTheCacheThatOpenedIt(t *testing.T) {
	fileName := filepath.Join(t.TempDir(), "c0_2_0")
	v, err := LoadOrCreateChunkCacheVolume(fileName, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.WriteNeedle(1, []byte("first")); err != nil {
		t.Fatal(err)
	}
	// Closed first, so its index can be replaced on Windows too.
	v.Shutdown()
	idx := fileName + ".idx"
	if err := os.Remove(idx); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(idx, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Reset(); err == nil {
		t.Fatal("reset with a directory in the place of the index")
	}
	if err := os.Remove(idx); err != nil {
		t.Fatal(err)
	}

	other, err := LoadOrCreateChunkCacheVolume(fileName, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.WriteNeedle(2, []byte("second")); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Reset(); err == nil {
		t.Fatal("reset while another cache has the file open")
	}
	if data, err := other.GetNeedle(2); err != nil || string(data) != "second" {
		t.Errorf("the other cache reads %q, %v", data, err)
	}
	other.Shutdown()

	v, err = v.Reset()
	if err != nil {
		t.Fatalf("reset once the other cache closed the file: %v", err)
	}
	defer v.Shutdown()
	if data, err := v.GetNeedle(2); err == nil {
		t.Errorf("found %q in an emptied file", data)
	}
}

func TestNoFileEmptiedOnceShutdownBegan(t *testing.T) {
	disk := useFakeDisk(t, 100<<20, 50<<20)
	cache := NewTieredChunkCache(2*1024, t.TempDir(), 1024, 1024, minFreeSpace(t, "10"))
	defer cache.Shutdown()
	if cache.stopGivingBack == nil {
		t.Fatal("the cache started no loop giving disk space back")
	}

	next := fillFiles(t, cache, 1, 1)
	// Shutdown begins while a give-back waits for the cache's lock: the
	// stop signal is closed, and the loop has ended.
	cache.stopOnce.Do(func() { close(cache.stopGivingBack) })
	<-cache.givingBackDone

	disk.setFree(10<<20 - 1)
	if _, ok := cache.emptyOldestFile(1); ok {
		t.Errorf("a file was emptied after Shutdown began")
	}
	if got, want := cachedChunks(cache, 1, next), next-1; got != want {
		t.Errorf("%d of the %d chunks left", got, want)
	}
}
