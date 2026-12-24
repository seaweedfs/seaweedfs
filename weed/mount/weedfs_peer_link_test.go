//go:build !freebsd

package mount

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/protobuf/proto"
)

// peerLink gives the file at name its first hard link on the filer, the way
// another mount does, and returns the event of the file's update, which this
// mount's subscription has not received yet.
func peerLink(fake *hardLinkFiler, name, newName string) *filer_pb.SubscribeMetadataResponse {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	old := fake.resolve(name)
	linked := proto.Clone(old).(*filer_pb.Entry)
	linked.HardLinkId, linked.HardLinkCounter = []byte("theirs"), 2
	linked.Attributes.Ctime = 9
	stored := fake.store(linked)
	linked.Name = newName
	fake.store(linked)
	return &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: stored.CommitTsNs, EventNotification: &filer_pb.EventNotification{
		OldEntry: old, NewEntry: stored, NewParentPath: "/",
	}}
}

// Another mount makes the first hard link of a file that is open here. It is
// the same file with a link id now: the writes of the open handle reach both
// names, whether its flush or the link's event comes first. They used to fail
// as if another file had taken the name.
func TestPeersFirstLinkKeepsOpenHandlePublishing(t *testing.T) {
	for _, dirty := range []bool{false, true} {
		for _, told := range []bool{false, true} {
			t.Run(fmt.Sprintf("dirty %v, told %v", dirty, told), func(t *testing.T) {
				wfs, fake, fh, _ := openLinkTestFile(t)
				chunks := 2
				if dirty {
					fh.UpdateEntry(func(e *filer_pb.Entry) {
						e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
						e.Attributes.FileSize = 200
					})
					fh.dirtyMetadata.Store(true)
					chunks = 3
				}
				event := peerLink(fake, "tmp", "final")
				if told {
					applyPeerEvent(t, wfs, event)
				}
				// the second flush publishes what the first one left the handle
				for ; chunks < 5; chunks++ {
					if code := appendAndFlush(t, wfs, fh, uint64(chunks)); code != fuse.OK {
						t.Fatalf("flush to %d chunks after the peer's link: %v", chunks, code)
					}
					wantStored(t, fake, "tmp", chunks, 2)
					wantStored(t, fake, "final", chunks, 2)
				}
			})
		}
	}
}

// A file gets its link id with its first hard link and keeps it, so an entry
// with another one, or without one again, is another file's.
func TestSameContentFileByLinkId(t *testing.T) {
	for _, tc := range []struct {
		base, stored string
		want         bool
	}{
		{"", "", true},
		{"", "ours", true},
		{"ours", "ours", true},
		{"ours", "theirs", false},
		{"ours", "", false},
	} {
		entry := func(id string) *filer_pb.Entry {
			return &filer_pb.Entry{HardLinkId: []byte(id), Attributes: &filer_pb.FuseAttributes{Inode: 42}}
		}
		if got := sameContentFile(entry(tc.stored), entry(tc.base)); got != tc.want {
			t.Errorf("link id %q stored over %q: same file %v, want %v", tc.stored, tc.base, got, tc.want)
		}
	}
}
