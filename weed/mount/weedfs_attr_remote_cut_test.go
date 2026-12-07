package mount

import (
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A cached remote-backed file cut to zero and grown back to the remote size
// holds zeros: it must not read as a dropped local copy and fetch the object.
func TestSetAttrCutRemoteFileGrowsWithZeros(t *testing.T) {
	wfs, fh := newOpenFileHandle(t, 6)
	wfs.option.WritebackCache = true
	entry := fh.GetEntry().GetEntry()
	entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteETag: "etag", RemoteMtime: 1, RemoteSize: 6, LastLocalSyncTsNs: 2}
	entry.Chunks = []*filer_pb.FileChunk{{FileId: "1,01", Offset: 0, Size: 6}}

	in := &fuse.SetAttrIn{}
	in.NodeId = fh.inode
	in.Valid = fuse.FATTR_SIZE
	var out fuse.AttrOut
	for _, size := range []uint64{0, 6} {
		in.Size = size
		if status := wfs.SetAttr(nil, in, &out); status != fuse.OK {
			t.Fatalf("SetAttr size %d: got %v, want OK", size, status)
		}
	}
	entry = fh.GetEntry().GetEntry()
	if entry.IsInRemoteOnly() {
		t.Fatalf("a remote file cut to zero and grown back reads as remote-only: %+v", entry)
	}

	entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteETag: "etag2", RemoteMtime: 3, RemoteSize: 6}
	if !entry.IsInRemoteOnly() {
		t.Fatalf("a restamped entry stays local after its cut stamp was replaced")
	}
}
