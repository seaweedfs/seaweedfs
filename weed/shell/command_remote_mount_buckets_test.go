package shell

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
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

func newBucketListRemote(t *testing.T) (name string, remote *bucketListRemote) {
	// a name of its own, as the client of a configuration is cached
	name, remote = fmt.Sprintf("bucketlist%d", time.Now().UnixNano()), &bucketListRemote{}
	remote_storage.RemoteStorageClientMakers[name] = remote
	t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, name) })
	return name, remote
}

func TestRemoteMountBucketsGivesEachBucketItsOwnDirectory(t *testing.T) {
	remoteName, remote := newBucketListRemote(t)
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

// A bucket stays where an earlier run has mounted it, and no other one is mounted there.
func TestRemoteMountBucketsKeepsExistingMounts(t *testing.T) {
	remoteName, remote := newBucketListRemote(t)
	commandEnv := newRemoteCopyLocalTestEnv(t, remoteName, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/logs":   {Name: remoteName, Bucket: "logs-2023", Path: "/"},
		"/buckets/photos": {Name: "elsewhere", Bucket: "photos", Path: "/"},
		"/buckets/docs":   {Name: remoteName, Bucket: "docs", Path: "/archive"},
	})
	remote.names = []string{"logs-2023", "logs-2024", "photos", "docs", "videos-0427"}

	for _, tc := range []struct{ pattern, want, refused string }{
		{"logs-2023", "bucket logs-2023 is mounted as logs\n", ""},
		{"logs-202?", "bucket logs-2023 is mounted as logs\n", ""},
		{"logs-2024", "bucket logs-2024\n", ""},
		{"*s*", "mount bucket videos-0427 as videos\n", "photos, docs"},
	} {
		var out strings.Builder
		err := (&commandRemoteMountBuckets{}).Do([]string{"-remote=" + remoteName, "-bucketPattern=" + tc.pattern}, commandEnv, &out)
		if tc.refused == "" {
			require.NoError(t, err, tc.pattern)
		} else {
			require.ErrorContains(t, err, tc.refused)
		}
		require.Contains(t, out.String(), tc.want, tc.pattern)
		require.NotContains(t, out.String(), "logs-2024 as", tc.pattern)
	}
}

func TestRemoteMountBucketsKeepsTheSettingsOfAMount(t *testing.T) {
	fake, conf, mounted := newMountFiler(t, nil, map[string]string{"/a": "v1"})
	remote_storage.RemoteStorageClientMakers[conf.Type] = &bucketListRemote{RemoteStorageClient: fake.remote, names: []string{mounted.Bucket}}
	mounted.CacheWaitMs, mounted.ListingCacheTtlSeconds, mounted.LazyMetadata, mounted.MountedAtNs = proto.Int32(0), 300, true, 1
	for name, message := range map[string]proto.Message{
		filer.REMOTE_STORAGE_MOUNT_FILE:              &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{"/buckets/archive": mounted}},
		conf.Name + filer.REMOTE_STORAGE_CONF_SUFFIX: conf,
	} {
		content, err := proto.Marshal(message)
		require.NoError(t, err)
		fake.write(filer.DirectoryEtcRemote+"/"+name, &filer_pb.Entry{Content: content})
	}
	commandEnv := newFsDuTestCommandEnv(t, fake)

	var out strings.Builder
	require.NoError(t, (&commandRemoteMountBuckets{}).Do([]string{"-remote=" + conf.Name, "-apply"}, commandEnv, &out), out.String())

	mounts, err := filer.ReadMountMappings(commandEnv.option.GrpcDialOption, commandEnv.FilerAddress())
	require.NoError(t, err)
	require.Len(t, mounts.Mappings, 1)
	mounted.LazyMetadata = false // the metadata is pulled whole
	require.True(t, proto.Equal(mounted, mounts.Mappings["/buckets/archive"]), "%v", mounts.Mappings)
}
