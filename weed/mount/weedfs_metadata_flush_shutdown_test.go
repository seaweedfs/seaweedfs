package mount

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Shutdown commits a handle the kernel never closed, so its writes reach the
// filer instead of dying with the process.
func TestFlushOpenFilesCommitsOpenHandle(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	observed := flushConditionEntry(1)
	live := flushConditionEntry(1, 3)
	live.Chunks[1].Offset = 2
	wfs.mapPbIdFromFilerToLocal(observed)
	wfs.mapPbIdFromFilerToLocal(live)
	fake := &contentFlushConditionFiler{entry: flushConditionEntry(1)}
	startFakeFiler(t, wfs, fake)
	fh := newFileHandle(wfs, 1, 42, live)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.baseEntry.Store(observed)
	fh.dirtyMetadata = true
	fh.RememberPath(util.FullPath("/dir/file"))
	wfs.fhMap.inode2fh[42], wfs.fhMap.fh2inode[1] = fh, 42

	wfs.flushOpenFiles()

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.calls != 1 || len(fake.entry.GetChunks()) != 2 {
		t.Fatalf("filer got %d calls and %d chunks, want 1 call storing 2 chunks", fake.calls, len(fake.entry.GetChunks()))
	}
	if fh.dirtyMetadata {
		t.Fatal("handle still dirty after the shutdown flush")
	}
}
