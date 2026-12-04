package mount

import (
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
)

// Shutdown uploads the bytes an open file still buffers and commits them, then
// refuses further writes instead of acknowledging data it cannot keep.
func TestFlushOpenFilesUploadsBufferedWrites(t *testing.T) {
	cluster := newProofCluster()
	_, addr := newProofFiler(t, cluster, newVolumeStub(t))
	wfs := newProofMount(t, scopedMountToken(), addr)
	fh := openDirtyFile(t, wfs, cluster)

	if !wfs.flushOpenFiles() {
		t.Fatal("shutdown flush failed")
	}
	if chunks := cluster.entry("/dir/file").GetChunks(); len(chunks) != 1 {
		t.Fatalf("stored chunks = %v, want the buffered write uploaded", chunks)
	}
	if fh.dirtyMetadata {
		t.Fatal("handle still dirty after the shutdown flush")
	}
	if _, code := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Size: 1}, []byte("x")); code != fuse.EIO {
		t.Fatalf("write after the shutdown flush = %v, want EIO", code)
	}
}
