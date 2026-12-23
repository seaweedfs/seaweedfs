package remote_storage

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// TestStillCurrent: a delete guarded by a stamp removes the object only while
// it can still be the one the stamp read back. The ETag decides when the
// stamp has one; the mtime only when there is no ETag to compare, because a
// gateway with a write-back cache (rclone serve s3 over Google Drive) reports
// a later LastModified for the same bytes once they reach its backing store.
func TestStillCurrent(t *testing.T) {
	stamp := &filer_pb.RemoteEntry{RemoteETag: `"e1"`, RemoteSize: 7, RemoteMtime: 100}
	noETag := &filer_pb.RemoteEntry{RemoteSize: 7, RemoteMtime: 100}
	for _, tc := range []struct {
		name  string
		stamp *filer_pb.RemoteEntry
		live  *filer_pb.RemoteEntry
		want  bool
	}{
		{name: "the stamped object", stamp: stamp, live: &filer_pb.RemoteEntry{RemoteETag: `"e1"`, RemoteSize: 7, RemoteMtime: 100}, want: true},
		{name: "the same bytes restamped by a write-back", stamp: stamp, live: &filer_pb.RemoteEntry{RemoteETag: `"e1"`, RemoteSize: 7, RemoteMtime: 107}, want: true},
		{name: "other content", stamp: stamp, live: &filer_pb.RemoteEntry{RemoteETag: `"e2"`, RemoteSize: 7, RemoteMtime: 100}, want: false},
		{name: "other content, newer", stamp: stamp, live: &filer_pb.RemoteEntry{RemoteETag: `"e2"`, RemoteSize: 7, RemoteMtime: 200}, want: false},
		{name: "other size", stamp: stamp, live: &filer_pb.RemoteEntry{RemoteETag: `"e1"`, RemoteSize: 8, RemoteMtime: 100}, want: false},
		{name: "an object that dropped the stamp's ETag", stamp: stamp, live: &filer_pb.RemoteEntry{RemoteSize: 7, RemoteMtime: 100}, want: false},
		{name: "a stamp from a listing without the quotes", stamp: &filer_pb.RemoteEntry{RemoteETag: "e1", RemoteSize: 7, RemoteMtime: 100}, live: stamp, want: true},
		{name: "other content than a listing without the quotes had", stamp: &filer_pb.RemoteEntry{RemoteETag: "e2", RemoteSize: 7, RemoteMtime: 100}, live: stamp, want: false},
		{name: "no ETag, same time", stamp: noETag, live: &filer_pb.RemoteEntry{RemoteSize: 7, RemoteMtime: 100}, want: true},
		{name: "no ETag, newer", stamp: noETag, live: &filer_pb.RemoteEntry{RemoteSize: 7, RemoteMtime: 101}, want: false},
		{name: "no stamp", stamp: nil, live: &filer_pb.RemoteEntry{RemoteETag: `"e1"`, RemoteSize: 7, RemoteMtime: 100}, want: false},
	} {
		if got := StillCurrent(tc.stamp, tc.live); got != tc.want {
			t.Errorf("%s: StillCurrent = %v, want %v", tc.name, got, tc.want)
		}
	}
}
