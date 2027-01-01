package shell

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/stretchr/testify/require"
)

type bucketListRemote struct {
	remote_storage.RemoteStorageClient
	names []string
}

func (r *bucketListRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}

func (r *bucketListRemote) HasBucket() bool { return true }

func (r *bucketListRemote) ListBuckets() (buckets []*remote_storage.Bucket, err error) {
	for _, name := range r.names {
		buckets = append(buckets, &remote_storage.Bucket{Name: name})
	}
	return buckets, nil
}

func TestRemoteMountBucketsGivesEachBucketItsOwnDirectory(t *testing.T) {
	const remoteName = "bucketnamestest"
	remote := &bucketListRemote{}
	remote_storage.RemoteStorageClientMakers[remoteName] = remote
	t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, remoteName) })
	commandEnv := newRemoteCopyLocalTestEnv(t, remoteName, nil)

	for _, tc := range []struct {
		remote, local string
		args          []string
	}{
		{remote: "photos-0427 music", local: "photos music"},
		{remote: "logs-2023-north logs-2023-south", local: "logs-2023-north logs-2023-south"},
		{remote: "logs-2023 logs-2024", local: "logs-2023 logs-2024"},
		{remote: "photos photos-0427", local: "photos photos-0427"},
		{remote: "logs-2023 logs-2024", local: "logs", args: []string{"-bucketPattern=*-2024"}},
		{remote: "photos-0427", local: "photos-0427", args: []string{"-trimBucketSuffix=false"}},
	} {
		remote.names = strings.Fields(tc.remote)
		var out strings.Builder
		require.NoError(t, (&commandRemoteMountBuckets{}).Do(append(tc.args, "-remote="+remoteName), commandEnv, &out))
		var local []string
		for _, line := range strings.Split(out.String(), "\n") {
			if name, found := strings.CutPrefix(line, "bucket "); found {
				local = append(local, name)
			} else if _, name, found := strings.Cut(line, " as "); found {
				local[len(local)-1] = name
			}
		}
		require.Equal(t, tc.local, strings.Join(local, " "), "%s %v", tc.remote, tc.args)
	}
}
