package chunk_cache

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const bootTestChunkSize = 2 << 20

// setBoot has the machine up in the boot named id until the test ends.
func setBoot(t *testing.T, id string) {
	realBootId := currentBootId
	currentBootId = func() string { return id }
	t.Cleanup(func() { currentBootId = realBootId })
}

func bootTestChunk(n int) (fileId string, data []byte) {
	return fmt.Sprintf("1,%daabbccdd", n), bytes.Repeat([]byte{byte(n)}, bootTestChunkSize)
}

func setChunks(c *TieredChunkCache, first, last int) {
	for n := first; n <= last; n++ {
		c.SetChunk(bootTestChunk(n))
	}
}

// chunksIn tells which of chunks 1 to 7 the cache has, and wants them to be
// right.
func chunksIn(t *testing.T, c *TieredChunkCache) string {
	t.Helper()
	var chunks []int
	for n := 1; n <= 7; n++ {
		fileId, want := bootTestChunk(n)
		data := make([]byte, len(want))
		if read, _ := c.ReadChunkAt(data, fileId, 0); read == 0 {
			continue
		}
		if !bytes.Equal(data, want) {
			t.Errorf("chunk %d reads %d..%d", n, data[0], data[len(data)-1])
		}
		chunks = append(chunks, n)
	}
	return fmt.Sprint(chunks)
}

func TestChunksOfAnEarlierBootAreDropped(t *testing.T) {
	setBoot(t, "first")
	dir := t.TempDir()
	open := func() *TieredChunkCache { return NewTieredChunkCache(0, dir, 256, 1<<20, nil) }

	c := open()
	setChunks(c, 1, 5)
	c.Shutdown()

	c = open() // as when the process was killed
	if got := chunksIn(t, c); got != "[1 2 3 4 5]" {
		t.Errorf("found chunks %s after an exit of the process", got)
	}
	c.Shutdown()

	// The machine loses power when half of chunk 3 is on the disk, and the index is.
	files, _ := filepath.Glob(filepath.Join(dir, "*.dat"))
	for _, file := range files {
		if info, err := os.Stat(file); err != nil {
			t.Fatal(err)
		} else if info.Size() > 0 {
			if err := os.Truncate(file, info.Size()/2); err != nil {
				t.Fatal(err)
			}
		}
	}
	setBoot(t, "second")

	c = open()
	if got := chunksIn(t, c); got != "[]" {
		t.Errorf("found chunks %s after a power loss", got)
	}
	setChunks(c, 3, 7)
	if got := chunksIn(t, c); got != "[3 4 5 6 7]" {
		t.Errorf("found chunks %s after they were fetched again", got)
	}
	c.Shutdown()

	c = open()
	if got := chunksIn(t, c); got != "[3 4 5 6 7]" {
		t.Errorf("found chunks %s after another exit of the process", got)
	}
	c.Shutdown()
}

// Two processes of one cache directory start together after the machine came up.
// The one that is late has read that the files are of an earlier boot, but the
// other one has them open by then.
func TestFilesInUseAreNotDropped(t *testing.T) {
	setBoot(t, "first")
	dir := t.TempDir()
	c := NewTieredChunkCache(0, dir, 256, 1<<20, nil)
	defer c.Shutdown()
	setChunks(c, 1, 5)

	setBoot(t, "second")
	late := NewTieredChunkCache(0, dir, 256, 1<<20, nil)
	defer late.Shutdown()
	setChunks(late, 6, 7)
	if got := chunksIn(t, late); got != "[]" {
		t.Errorf("the late one has chunks %s, want none on disk", got)
	}
	setChunks(c, 6, 6)
	if got := chunksIn(t, c); got != "[1 2 3 4 5 6]" {
		t.Errorf("found chunks %s in the cache that has the files open", got)
	}
}

// A smaller cache that starts after the machine came up opens only some of the
// files. It empties the others as well, so a larger one after it does not find
// their chunks, and its own are kept from then on.
func TestFilesOfALargerCacheAreDroppedOnceTheyOpen(t *testing.T) {
	setBoot(t, "first")
	dir := t.TempDir()
	open := func() *TieredChunkCache { return NewTieredChunkCache(0, dir, 256, 1<<20, nil) }
	c := open()
	setChunks(c, 1, 5)
	c.Shutdown()

	// number adds n to the numbers of the files. The cache has at most 3 in a layer.
	number := func(n int) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			for _, layer := range diskLayerNames {
				var i int
				var ext string
				if _, err := fmt.Sscanf(entry.Name(), layer+"_%d.%s", &i, &ext); err != nil || i+n < 0 {
					continue
				}
				if err := os.Rename(filepath.Join(dir, entry.Name()), filepath.Join(dir, fmt.Sprintf("%s_%d.%s", layer, i+n, ext))); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	number(10)
	setBoot(t, "second")
	c = open()
	if got := chunksIn(t, c); got != "[]" {
		t.Errorf("found chunks %s without the files that have them", got)
	}
	setChunks(c, 6, 7)
	c.Shutdown()
	c = open()
	if got := chunksIn(t, c); got != "[6 7]" {
		t.Errorf("found chunks %s after an exit of the process", got)
	}
	c.Shutdown()

	files, _ := filepath.Glob(filepath.Join(dir, "*_[0-9].*"))
	for _, file := range files {
		if err := os.RemoveAll(file); err != nil {
			t.Fatal(err)
		}
	}
	number(-10)
	c = open()
	defer c.Shutdown()
	if got := chunksIn(t, c); got != "[]" {
		t.Errorf("found chunks %s of the earlier boot once their files opened", got)
	}
}

// A file that does not open after the machine came up keeps its chunks, so the
// next start has to drop them.
func TestFileThatDidNotOpenIsDroppedByTheNextStart(t *testing.T) {
	setBoot(t, "first")
	dir := t.TempDir()
	open := func() *TieredChunkCache { return NewTieredChunkCache(0, dir, 256, 1<<20, nil) }
	c := open()
	setChunks(c, 1, 5)
	c.Shutdown()

	setBoot(t, "second")
	files, _ := filepath.Glob(filepath.Join(dir, "*.dat"))
	files = slices.DeleteFunc(files, func(file string) bool {
		info, err := os.Stat(file)
		return err != nil || info.Size() == 0
	})
	if len(files) != 1 {
		t.Fatalf("chunks are in files %v, want one", files)
	}
	inUse, err := LoadOrCreateChunkCacheVolume(strings.TrimSuffix(files[0], ".dat"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	c = open()
	if got := chunksIn(t, c); got != "[]" {
		t.Errorf("found chunks %s without the file that has them", got)
	}
	c.Shutdown()
	inUse.Shutdown()

	c = open()
	defer c.Shutdown()
	if got := chunksIn(t, c); got != "[]" {
		t.Errorf("found chunks %s of the earlier boot once the file opened", got)
	}
}

// A start that cannot read the id of the boot keeps the chunks, so it does not
// note the boot either.
func TestBootThatCouldNotBeReadIsNotNoted(t *testing.T) {
	setBoot(t, "first")
	dir := t.TempDir()
	open := func() *TieredChunkCache { return NewTieredChunkCache(0, dir, 256, 1<<20, nil) }
	c := open()
	setChunks(c, 1, 5)
	c.Shutdown()

	setBoot(t, "second")
	failed := false
	currentBootId = func() string {
		if !failed {
			failed = true
			return ""
		}
		return "second"
	}
	open().Shutdown()

	c = open()
	defer c.Shutdown()
	if got := chunksIn(t, c); got != "[]" {
		t.Errorf("found chunks %s of the earlier boot", got)
	}
}

// A file whose map cannot be removed is not empty, whether this cache uses it
// or a larger one did.
func TestBootIsNotNotedWhileTheMapOfAFileStays(t *testing.T) {
	for _, name := range []string{"c2_2_0", "c2_2_10"} {
		t.Run(name, func(t *testing.T) {
			setBoot(t, "first")
			dir := t.TempDir()
			open := func() *TieredChunkCache { return NewTieredChunkCache(0, dir, 256, 1<<20, nil) }
			open().Shutdown()
			v, err := LoadOrCreateChunkCacheVolume(filepath.Join(dir, name), 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			if err := v.WriteNeedle(1, []byte("chunk")); err != nil {
				t.Fatal(err)
			}
			v.Shutdown()
			stays := filepath.Join(dir, name+".ldb", "stays")
			if err := os.MkdirAll(filepath.Join(stays, "file"), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(stays, 0555); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Chmod(stays, 0755) })
			if os.Remove(filepath.Join(stays, "file")) == nil {
				t.Skip("permissions do not keep this user from removing files")
			}

			notedBoot := func() string {
				noted, err := os.ReadFile(filepath.Join(dir, bootIdFile))
				if err != nil {
					t.Fatal(err)
				}
				return string(noted)
			}
			setBoot(t, "second")
			open().Shutdown()
			if got := notedBoot(); got != "first" {
				t.Errorf("noted boot %q while the map stays", got)
			}

			if err := os.Chmod(stays, 0755); err != nil {
				t.Fatal(err)
			}
			open().Shutdown()
			if got := notedBoot(); got != "second" {
				t.Errorf("noted boot %q once the map was removed", got)
			}
		})
	}
}
