package s3api

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// listCountingFiler counts the listings it is asked for.
type listCountingFiler struct {
	*ambiguousPutFiler
	lists atomic.Int32
}

func (f *listCountingFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.lists.Add(1)
	return f.ambiguousPutFiler.ListEntries(req, stream)
}

// A put into a bucket with suspended versioning demotes the latest version without
// reading the others, of which an object can have any number.
func TestSuspendedPointerUpdateDoesNotListTheVersions(t *testing.T) {
	const versionsPath = "/buckets/b/a" + s3_constants.VersionsFolder
	latest := invertedVersionId(time.Now())
	f := &listCountingFiler{ambiguousPutFiler: &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		versionsPath: {
			Name: "a.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte(latest),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + latest),
			},
		},
		versionsPath + "/v_" + latest: {
			Name: "v_" + latest, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(latest)},
		},
	}}}
	require.NoError(t, newPutTestServer(t, startFakeFiler(t, f)).updateIsLatestFlagsForSuspendedVersioning(context.Background(), "b", "a"))

	require.Zero(t, f.lists.Load(), "listings")
	f.mu.Lock()
	defer f.mu.Unlock()
	pointer := f.entries[versionsPath].Extended
	require.NotContains(t, pointer, s3_constants.ExtLatestVersionIdKey)
	require.NotContains(t, pointer, s3_constants.ExtLatestVersionFileNameKey)
	require.Equal(t, "true", string(pointer[s3_constants.ExtNullVersionIsLatestKey]))
	require.Contains(t, f.entries[versionsPath+"/v_"+latest].Extended, s3_constants.ExtNoncurrentSinceNsKey)
}
