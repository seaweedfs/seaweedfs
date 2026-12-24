package mount

import (
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestLseekReturnsENXIOWhenNoDataFollowsOffset(t *testing.T) {
	wfs, fh := newOpenFileHandle(t, 1000)
	fh.SetEntry(&filer_pb.Entry{
		Name: "file.txt",
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0100644,
			FileSize: 1000,
			Inode:    fh.inode,
		},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "data", Offset: 0, Size: 100},
		},
	})

	in := &fuse.LseekIn{
		Fh:     uint64(fh.fh),
		Offset: 100,
		Whence: SEEK_DATA,
	}
	var out fuse.LseekOut

	if status := wfs.Lseek(nil, in, &out); status != ENXIO {
		t.Fatalf("Lseek(SEEK_DATA) status = %v, want ENXIO", status)
	}
}

func lseek(wfs *WFS, fh *FileHandle, offset uint64, whence uint32) (uint64, fuse.Status) {
	var out fuse.LseekOut
	status := wfs.Lseek(nil, &fuse.LseekIn{Fh: uint64(fh.fh), Offset: offset, Whence: whence}, &out)
	return out.Offset, status
}

// Data that is not in the file's chunks yet, or is never there, is still
// data: writes not uploaded yet, inline content, and the data of a remote
// file that is not cached. SEEK_DATA finds it at the offset, and SEEK_HOLE
// finds no hole before the end of the file.
func TestLseekFindsDataOutsideTheChunks(t *testing.T) {
	for name, setup := range map[string]func(t *testing.T, wfs *WFS, fh *FileHandle){
		"buffered write": func(t *testing.T, wfs *WFS, fh *FileHandle) {
			t.Cleanup(fh.dirtyPages.Destroy)
			if _, status := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Size: 100}, make([]byte, 100)); status != fuse.OK {
				t.Fatalf("write: %v", status)
			}
		},
		"inline content": func(t *testing.T, wfs *WFS, fh *FileHandle) {
			fh.SetEntry(&filer_pb.Entry{
				Name:       "file.txt",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 100, Inode: fh.inode},
				Content:    make([]byte, 100),
			})
		},
		"remote data": func(t *testing.T, wfs *WFS, fh *FileHandle) {
			fh.SetEntry(&filer_pb.Entry{
				Name:        "file.txt",
				Attributes:  &filer_pb.FuseAttributes{FileMode: 0100644, Mtime: 1, Inode: fh.inode},
				RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 100, RemoteMtime: 2},
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fh := newOpenFileHandle(t, 0)
			setup(t, wfs, fh)

			if got, status := lseek(wfs, fh, 10, SEEK_DATA); status != fuse.OK || got != 10 {
				t.Errorf("SEEK_DATA from 10 = %d, %v; want 10, OK", got, status)
			}
			if got, status := lseek(wfs, fh, 10, SEEK_HOLE); status != fuse.OK || got != 100 {
				t.Errorf("SEEK_HOLE from 10 = %d, %v; want 100, OK", got, status)
			}
			if _, status := lseek(wfs, fh, 100, SEEK_DATA); status != ENXIO {
				t.Errorf("SEEK_DATA from the end = %v, want ENXIO", status)
			}
		})
	}
}

// Bytes whose upload failed are in no chunk, and nothing is pending for them
// any more. Reported as a hole, a copy that skips holes would never read them
// and never meet the error a read of them returns.
func TestLseekFindsDataWhoseUploadFailed(t *testing.T) {
	wfs, fh := openFailedUploadHandle(t, nil, 0)
	// A whole chunk: it uploads at once, and the upload fails.
	if _, status := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Offset: 1024, Size: 1024}, make([]byte, 1024)); status != fuse.OK {
		t.Fatalf("write: %v", status)
	}
	waitForUploadSlot(wfs)

	if got, status := lseek(wfs, fh, 1024, SEEK_DATA); status != fuse.OK || got != 1024 {
		t.Errorf("SEEK_DATA from 1024 = %d, %v; want 1024, OK", got, status)
	}
	if got, status := lseek(wfs, fh, 1024, SEEK_HOLE); status != fuse.OK || got != 2048 {
		t.Errorf("SEEK_HOLE from 1024 = %d, %v; want 2048, OK", got, status)
	}
}

func TestLseekFindsTheHoleInACachedRemoteFile(t *testing.T) {
	wfs, fh := newOpenFileHandle(t, 0)
	fh.SetEntry(&filer_pb.Entry{
		Name:        "file.txt",
		Attributes:  &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 100, Mtime: 2, Inode: fh.inode},
		Chunks:      []*filer_pb.FileChunk{{FileId: "data", Offset: 0, Size: 10}},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 100, RemoteMtime: 1},
	})

	if got, status := lseek(wfs, fh, 0, SEEK_HOLE); status != fuse.OK || got != 10 {
		t.Errorf("SEEK_HOLE from 0 = %d, %v; want 10, OK", got, status)
	}
}

// Upload workers append chunks to the entry while lseek reads the size.
func TestLseekReadsTheSizeUnderTheEntryLock(t *testing.T) {
	wfs, fh := newOpenFileHandle(t, 0)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := int64(0); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			fh.GetEntry().AppendChunks([]*filer_pb.FileChunk{{FileId: "data", Offset: i * 10, Size: 10}})
		}
	}()
	for i := 0; i < 200; i++ {
		lseek(wfs, fh, 0, SEEK_HOLE)
	}
	close(stop)
	<-done
}

// A queued chmod takes entryLock for writing even on an ordinary local
// file. Checking for staged data must not take a second read lock.
func TestLseekDuringChmod(t *testing.T) {
	wfs, fh := newOpenFileHandle(t, 100)
	fh.dirtyMetadata.Store(true) // keep the mode change on the open handle
	fh.entry.Entry.Content = make([]byte, 100)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 256 {
			in := &fuse.SetAttrIn{}
			in.NodeId, in.Valid, in.Mode = fh.inode, fuse.FATTR_MODE, uint32(0600|i%2)
			if status := wfs.SetAttr(nil, in, &fuse.AttrOut{}); status != fuse.OK {
				t.Errorf("chmod: %v", status)
				return
			}
		}
	}()
	for range 1024 {
		if got, status := lseek(wfs, fh, 1, SEEK_DATA); status != fuse.OK || got != 1 {
			t.Errorf("SEEK_DATA = %d, %v; want 1, OK", got, status)
			break
		}
	}
	<-done
}
