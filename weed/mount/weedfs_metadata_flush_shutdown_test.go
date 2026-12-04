package mount

import (
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
)

// Shutdown uploads the bytes an open file still buffers and commits them, then
// refuses further changes instead of acknowledging data it cannot keep.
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
	wfs.copyBufferPool.New = func() any { return make([]byte, 1024) }
	in := fuse.InHeader{NodeId: fh.inode}
	for name, change := range map[string]func() fuse.Status{
		"write": func() fuse.Status {
			_, code := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Size: 1}, []byte("x"))
			return code
		},
		"copy_file_range": func() fuse.Status {
			_, code := wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(fh.fh), OffIn: 1 << 20, FhOut: uint64(fh.fh), Len: 1})
			return code
		},
		"fallocate": func() fuse.Status {
			return wfs.Fallocate(nil, &fuse.FallocateIn{Fh: uint64(fh.fh), Length: 1 << 20})
		},
		"truncate": func() fuse.Status {
			return wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: in, Valid: fuse.FATTR_SIZE | fuse.FATTR_FH, Fh: uint64(fh.fh), Size: 1}}, &fuse.AttrOut{})
		},
	} {
		if code := change(); code != fuse.EIO {
			t.Errorf("%s after the shutdown flush = %v, want EIO", name, code)
		}
	}
	if fh.dirtyMetadata {
		t.Fatal("a refused change left the handle dirty")
	}
}
