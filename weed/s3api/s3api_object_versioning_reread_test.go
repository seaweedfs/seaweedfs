package s3api

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// newVersionsRereadServer serves "obj" with a .versions directory that has no
// latest-version metadata, so a latest-version lookup reads it again. onReread
// runs before that second read.
func newVersionsRereadServer(t *testing.T, onReread func(*anonymousReadFiler)) (*S3ApiServer, *anonymousReadFiler) {
	t.Helper()
	s3a, f := newAnonymousReadTestServer(t)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
	f.entries["/buckets/b/obj.versions"] = &filer_pb.Entry{Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	lookups := 0
	f.onLookup = func() {
		lookups++
		if lookups == 2 {
			onReread(f)
		}
	}
	return s3a, f
}

func removeVersionsDir(f *anonymousReadFiler) {
	delete(f.entries, "/buckets/b/obj.versions")
}

// A failed re-read of the .versions directory leaves no entry to inspect. It
// used to be dereferenced, which took down the whole gateway from the
// LifecycleDelete RPC, where no recover guards the handler.
func TestLifecycleDelete_VersionsDirRereadFails(t *testing.T) {
	for _, tc := range []struct {
		name     string
		onReread func(*anonymousReadFiler)
		outcome  s3_lifecycle_pb.LifecycleDeleteOutcome
	}{
		{"directory removed", removeVersionsDir, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"filer error", func(f *anonymousReadFiler) {
			f.lookupErr = status.Error(codes.Internal, "store failed")
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, _ := newVersionsRereadServer(t, tc.onReread)
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:     "b",
				ObjectPath: "obj",
				ActionKind: s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
			})
			require.NoError(t, err)
			require.Equal(t, tc.outcome, resp.Outcome, resp.Reason)
		})
	}
}

// The regular object answers when the .versions directory goes away mid-lookup,
// as it does when the directory was never there.
func TestGetLatestObjectVersion_VersionsDirRemovedFindsRegularObject(t *testing.T) {
	s3a, f := newVersionsRereadServer(t, removeVersionsDir)
	regular := anonymousReadEntry(nil)
	regular.Name = "obj"
	f.entries["/buckets/b/obj"] = regular

	entry, err := s3a.getLatestObjectVersion("b", "obj")
	require.NoError(t, err)
	require.Equal(t, "obj", entry.Name)
}
