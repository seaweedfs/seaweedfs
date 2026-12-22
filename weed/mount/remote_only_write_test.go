//go:build !freebsd

package mount

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// remoteCachePeer holds a file that is only in remote storage until the
// mount has the filer cache it.
type remoteCachePeer struct {
	*g6ConditionalPeer
	caches int
}

func (s *remoteCachePeer) CacheRemoteObjectToLocalCluster(_ context.Context, r *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entry.IsInRemoteOnly() {
		s.caches++
		chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: 1, Cookie: 1}, Size: uint64(len(inlineTestContent)), ModifiedTsNs: time.Now().UnixNano()}
		s.blobs[chunk.GetFileIdString()] = []byte(inlineTestContent)
		s.entry.Chunks = []*filer_pb.FileChunk{chunk}
		s.clock = max(max(s.clock, s.entry.CommitTsNs), 10000) + 1
		s.entry.CommitTsNs = s.clock
	}
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: proto.Clone(s.entry).(*filer_pb.Entry), LogTsNs: s.entry.CommitTsNs}, nil
}

func openRemoteOnlyFile(t *testing.T) (*WFS, uint64, *remoteCachePeer) {
	t.Helper()
	base := &filer_pb.Entry{
		Name:        "file",
		RemoteEntry: &filer_pb.RemoteEntry{StorageName: "cloud1", RemoteMtime: 1, RemoteSize: int64(len(inlineTestContent))},
		Attributes: &filer_pb.FuseAttributes{
			Inode: 42, Uid: 2000, Gid: 20, FileMode: 0644, FileSize: uint64(len(inlineTestContent)), Mtime: 10,
		},
		CommitTsNs: 100,
	}
	peer := &remoteCachePeer{g6ConditionalPeer: &g6ConditionalPeer{entry: proto.Clone(base).(*filer_pb.Entry), blobs: make(map[string][]byte)}}
	w, handle := openPeerFile(t, base, peer.g6ConditionalPeer, peer)
	return w, handle, peer
}

// A write to a file only in remote storage stored the written chunk alone,
// so the rest of the object read as zeros. The object is cached first, and
// the write lands over it.
func TestWriteToRemoteOnlyFileKeepsTheBytesItLeavesAlone(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset uint64
		data   string
		want   string
	}{
		{"an append", 10, "XY", "0123456789XY"},
		{"in the middle", 3, "AB", "012AB56789"},
		{"past the end", 12, "Q", "0123456789\x00\x00Q"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, handle, peer := openRemoteOnlyFile(t)
			writeInlineFile(t, w, handle, tc.offset, tc.data)
			if got := storedInlineFile(t, w, handle, peer.g6ConditionalPeer); string(got) != tc.want {
				t.Fatalf("stored %q, want %q", got, tc.want)
			}
			if peer.caches != 1 {
				t.Fatalf("cached the remote object %d times, want once", peer.caches)
			}
		})
	}
}

func TestFallocateOfRemoteOnlyFileKeepsItsContent(t *testing.T) {
	w, handle, peer := openRemoteOnlyFile(t)
	if code := w.Fallocate(nil, &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: handle, Offset: 0, Length: 16}); code != fuse.OK {
		t.Fatalf("fallocate: %v", code)
	}
	want := inlineTestContent + "\x00\x00\x00\x00\x00\x00"
	if got := storedInlineFile(t, w, handle, peer.g6ConditionalPeer); string(got) != want {
		t.Fatalf("stored %q, want %q", got, want)
	}
}
