//go:build !windows

package mount

import (
	"bytes"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Measures the export and import of a table of a million inodes (a thousand
// directories of a thousand files, a few with hard links) and checks the
// result. The numbers go to the test log.
func TestHandoverLargeInodeTable(t *testing.T) {
	if testing.Short() {
		t.Skip("large table")
	}
	const dirs, perDir = 1000, 1000
	src := newHandoverWFS(t)
	now := time.Now().Unix()
	start := time.Now()
	var last uint64
	for d := 0; d < dirs; d++ {
		dir := util.FullPath(fmt.Sprintf("/d%04d", d))
		src.inodeToPath.Lookup(dir, now, true, false, 0, true)
		for f := 0; f < perDir; f++ {
			path := dir.Child(fmt.Sprintf("file-%06d.dat", f))
			last = src.inodeToPath.Lookup(path, now, false, false, 0, true)
			if f%250 == 0 { // a hard link
				src.inodeToPath.Lookup(dir.Child(fmt.Sprintf("link-%06d", f)), now, false, true, last, true)
			}
		}
	}
	t.Logf("built %d inodes in %v", len(src.inodeToPath.inode2path), time.Since(start).Round(time.Millisecond))

	var buf bytes.Buffer
	start = time.Now()
	if err := src.ExportHandoverState(&buf); err != nil {
		t.Fatalf("export: %v", err)
	}
	encode := time.Since(start)
	size := buf.Len()

	var before, after runtime.MemStats
	dst := newHandoverWFS(t)
	runtime.GC()
	runtime.ReadMemStats(&before)
	start = time.Now()
	if err := dst.ImportHandoverState(&buf); err != nil {
		t.Fatalf("import: %v", err)
	}
	decode := time.Since(start)
	runtime.ReadMemStats(&after)

	n := len(src.inodeToPath.inode2path)
	t.Logf("%d inodes: export %v (%.0f ns/inode), %d bytes (%.1f bytes/inode), import %v (%.0f ns/inode), import allocated %d MiB in total",
		n, encode.Round(time.Millisecond), float64(encode.Nanoseconds())/float64(n), size, float64(size)/float64(n),
		decode.Round(time.Millisecond), float64(decode.Nanoseconds())/float64(n), (after.TotalAlloc-before.TotalAlloc)>>20)
	requireSameInodeTables(t, src.inodeToPath, dst.inodeToPath)
}
