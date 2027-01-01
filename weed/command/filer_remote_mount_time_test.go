package command

import (
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// historyRemote notes what is deleted and which buckets are made.
type historyRemote struct {
	*recordingRemote
	gone []string
}

func (r *historyRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}
func (r *historyRemote) HasBucket() bool { return true }
func (r *historyRemote) DeleteFile(loc *remote_pb.RemoteStorageLocation) error {
	r.gone = append(r.gone, loc.Path)
	return nil
}
func (r *historyRemote) RemoveDirectory(loc *remote_pb.RemoteStorageLocation) error {
	r.gone = append(r.gone, loc.Path+"/")
	return nil
}
func (r *historyRemote) DeleteBucket(name string) error {
	r.gone = append(r.gone, "bucket "+name)
	return nil
}

// What was deleted or renamed in a folder before remote.mount mounted it deletes
// nothing in the remote, which may hold objects of the same names.
func TestHistoryBeforeTheMountDeletesNothingInTheRemote(t *testing.T) {
	const kind = "mounttimetest"
	remote := &historyRemote{recordingRemote: &recordingRemote{}}
	remote_storage.RemoteStorageClientMakers[kind] = remote
	t.Cleanup(func() {
		delete(remote_storage.RemoteStorageClientMakers, kind)
		remote_storage.ResetRemoteStorageClients()
	})
	conf := &remote_pb.RemoteConf{Name: kind, Type: kind}
	mount := &remote_pb.RemoteStorageLocation{Name: kind, Bucket: "gold", Path: "/", MountedAtNs: 100}
	filerAddress, no := "localhost:1", ""
	noSuffix := false
	sync, err := (&RemoteSyncOptions{storageClass: &no}).makeEventProcessor(conf, "/buckets/gold", mount, nil)
	require.NoError(t, err)
	gateway, err := (&RemoteGatewayOptions{filerAddress: &filerAddress, bucketsDir: "/buckets", createBucketAt: &conf.Name, createBucketRandomSuffix: &noSuffix, include: &no, exclude: &no,
		mappings:    &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{"/buckets/gold": mount}},
		remoteConfs: map[string]*remote_pb.RemoteConf{kind: conf},
	}).makeBucketedEventProcessor(nil)
	require.NoError(t, err)

	const bucket = "/buckets/gold"
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: 1}}
	}
	dir := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1}}
	}
	processors := map[string]func(*filer_pb.SubscribeMetadataResponse) error{"sync": sync, "gateway": gateway}
	for _, tc := range []struct {
		name  string
		in    string
		event *filer_pb.EventNotification
		after string // what the event deletes when it is from after the mount
	}{
		{"file deleted", bucket, &filer_pb.EventNotification{OldEntry: file("a")}, ""},
		{"folder deleted", bucket, &filer_pb.EventNotification{OldEntry: dir("photos")}, "/photos/"},
		{"folder moved out", bucket, &filer_pb.EventNotification{OldEntry: dir("photos"), NewEntry: dir("photos"), NewParentPath: "/elsewhere"}, "/photos/"},
		{"delete marker", bucket + "/k.versions", &filer_pb.EventNotification{NewParentPath: bucket + "/k.versions", NewEntry: versionEntry("v_2",
			map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")})}, ""},
		{"bucket created", "/buckets", &filer_pb.EventNotification{NewParentPath: "/buckets", NewEntry: dir("gold")}, ""},
		{"bucket deleted", "/buckets", &filer_pb.EventNotification{OldEntry: dir("gold")}, ""},
	} {
		for name, process := range processors {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				remote.gone, remote.bucketCreates = nil, nil
				require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: tc.in, EventNotification: tc.event, TsNs: 200, MutationTsNs: 99}))
				require.Empty(t, remote.gone)
				require.Empty(t, remote.bucketCreates)
				if tc.after == "" {
					return
				}
				require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: tc.in, EventNotification: tc.event, TsNs: 200, MutationTsNs: 100}))
				require.Equal(t, []string{tc.after}, remote.gone)
			})
		}
	}
}

// The gateway replays the mount table too, and an older one does not have the
// bucket yet. One from after the bucket was unmounted does not have it any more.
func TestGatewayKnowsALaterMountWhenItReplaysTheMountTable(t *testing.T) {
	const bucket = "/buckets/gold"
	mount := &remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "gold", Path: "/", MountedAtNs: 100}
	other := &remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "silver", Path: "/"}
	content, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{"/buckets/silver": other}})
	require.NoError(t, err)
	withBucket, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{bucket: mount}})
	require.NoError(t, err)
	earlier, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{
		bucket: {Name: "cloud", Bucket: "gold", Path: "/", MountedAtNs: 30}}})
	require.NoError(t, err)
	type table struct {
		content []byte
		time    int64
		mounted bool
	}
	for name, tables := range map[string][]table{
		"a table from before the mount":             {{content, 90, true}, {content, 99, true}, {withBucket, 99, true}},
		"a table written after the start":           {{content, 101, true}, {content, 200, false}},
		"a table of an earlier mount of the bucket": {{earlier, 40, true}, {content, 50, true}, {withBucket, 99, true}},
		// The time of a mount is a little ahead, so the next change can seem older.
		"unmounted right after the mount": {{withBucket, 98, true}, {content, 99, false}},
	} {
		t.Run(name, func(t *testing.T) {
			option := &RemoteGatewayOptions{bucketsDir: "/buckets", startedAtNs: 200, mappings: &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{bucket: mount}}}
			process, err := option.makeBucketedEventProcessor(nil)
			require.NoError(t, err)
			old := content
			for _, table := range tables {
				require.NoError(t, process(tableChange(old, table.content, table.time)))
				old = table.content
				_, mounted := option.mappings.Mappings[bucket]
				require.Equal(t, table.mounted, mounted, "at %d", table.time)
				if mounted {
					require.Equal(t, mount.MountedAtNs, option.mappings.Mappings[bucket].MountedAtNs, "at %d", table.time)
				}
			}
		})
	}

	t.Run("the table deleted right after the mount", func(t *testing.T) {
		option := &RemoteGatewayOptions{bucketsDir: "/buckets", mappings: &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{bucket: mount}}}
		process, err := option.makeBucketedEventProcessor(nil)
		require.NoError(t, err)
		require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: filer.DirectoryEtcRemote, TsNs: 99, EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: withBucket}}}))
		require.NoError(t, process(tableChange(nil, content, 99)))
		require.NotContains(t, option.mappings.Mappings, bucket)
	})

	// A replay that starts past the mount sees the unmount first, and the
	// events of the purge after it are later than the mount.
	t.Run("unmounted before the replay saw the mount", func(t *testing.T) {
		remote := &historyRemote{recordingRemote: &recordingRemote{}}
		option := &RemoteGatewayOptions{bucketsDir: "/buckets", mappings: &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{bucket: mount}},
			remoteConfs: map[string]*remote_pb.RemoteConf{"cloud": {Name: "cloud", Type: "unmounttest"}}}
		remote_storage.RemoteStorageClientMakers["unmounttest"] = remote
		t.Cleanup(func() {
			delete(remote_storage.RemoteStorageClientMakers, "unmounttest")
			remote_storage.ResetRemoteStorageClients()
		})
		process, err := option.makeBucketedEventProcessor(nil)
		require.NoError(t, err)
		require.NoError(t, process(tableChange(withBucket, content, 99)))
		require.NotContains(t, option.mappings.Mappings, bucket)
		require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: bucket, TsNs: 101,
			EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{}}}}))
		require.Empty(t, remote.gone)
	})
}

// tableChange is the event of the mount table changing from old to new.
func tableChange(old, new []byte, tsNs int64) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{Directory: filer.DirectoryEtcRemote, TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
		OldEntry:      &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: old},
		NewEntry:      &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: new},
		NewParentPath: filer.DirectoryEtcRemote,
	}}
}

// A folder below the mounted one was mounted with it.
func TestLocationBelowTheMountKeepsItsTime(t *testing.T) {
	mount := &remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "gold", Path: "/data", MountedAtNs: 100}
	require.Equal(t, int64(100), dirRemoteLocation("/mirror", "/mirror/sub", mount).MountedAtNs)
	require.Equal(t, "/data/sub", dirRemoteLocation("/mirror", "/mirror/sub", mount).Path)
}

// A file written before the mount goes up as the folder has it now.
func TestFilesWrittenBeforeTheMountGoUpAsTheyAre(t *testing.T) {
	data := func(name, content string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Content: []byte(content), Attributes: &filer_pb.FuseAttributes{}}
	}
	version := func(name, content string) *filer_pb.Entry {
		entry := versionEntry(name, nil)
		entry.Content = []byte(content)
		return entry
	}
	// as an S3 upload of no bytes leaves it
	empty := &filer_pb.Entry{Name: "empty", Attributes: &filer_pb.FuseAttributes{Md5: []byte("digest of nothing")}}
	filerSource := &stubFilerClient{entries: map[string]*filer_pb.Entry{
		"/buckets/b/empty":          empty,
		"/buckets/b/kept":           data("kept", "now"),
		"/buckets/b/moved":          data("moved", "moved"),
		"/buckets/b/remote":         {Name: "remote", Attributes: &filer_pb.FuseAttributes{FileSize: 3}, RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 3}},
		"/buckets/b/k.versions":     {Name: "k.versions", IsDirectory: true, Extended: map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte("v_2")}},
		"/buckets/b/k.versions/v_1": version("v_1", "one"),
		"/buckets/b/k.versions/v_2": version("v_2", "two"),
		"/buckets/b/k.versions/v_3": data("v_3", "an object of its own"),
	}}
	for _, tc := range []struct {
		dir      string
		old, new *filer_pb.Entry
		want     string // the content that goes up
	}{
		{"/buckets/b", nil, data("kept", "then"), "now"},
		{"/buckets/b", data("before", "moved"), data("moved", "moved"), "moved"},
		{"/buckets/b", nil, data("deleted", "then"), ""},
		{"/buckets/b", nil, data("remote", "then"), ""}, // the remote's object has its place
		{"/buckets/b", nil, &filer_pb.Entry{Name: "kept"}, ""},
		{"/buckets/b", data("kept", "then"), nil, ""},
		{"/buckets/b/k.versions", nil, version("v_1", "one"), ""},
		{"/buckets/b/k.versions", nil, version("v_2", "two"), "two"},
		{"/buckets/b/k.versions", nil, data("v_3", "then"), "an object of its own"},
	} {
		event := &filer_pb.EventNotification{OldEntry: tc.old, NewEntry: tc.new}
		if tc.new != nil {
			event.NewParentPath = tc.dir
		}
		left, err := leftByMount(filerSource, &filer_pb.SubscribeMetadataResponse{Directory: tc.dir, EventNotification: event, TsNs: 7})
		require.NoError(t, err)
		if tc.want == "" {
			require.Nil(t, left, "%v -> %v", tc.old, tc.new)
			continue
		}
		require.True(t, filer_pb.IsCreate(left))
		require.Equal(t, tc.want, string(left.EventNotification.NewEntry.Content))
		require.Equal(t, tc.new.Name, left.EventNotification.NewEntry.Name)
		require.Equal(t, tc.dir, left.EventNotification.NewParentPath)
	}

	// no bytes to compare, so it is told by being there at all
	left, err := leftByMount(filerSource, &filer_pb.SubscribeMetadataResponse{Directory: "/buckets/b", EventNotification: &filer_pb.EventNotification{NewParentPath: "/buckets/b", NewEntry: empty}})
	require.NoError(t, err)
	require.NotNil(t, left)
	require.Equal(t, "empty", left.EventNotification.NewEntry.Name)

	filerSource.err = errors.New("no answer")
	_, err = leftByMount(filerSource, &filer_pb.SubscribeMetadataResponse{Directory: "/buckets/b", EventNotification: &filer_pb.EventNotification{NewParentPath: "/buckets/b", NewEntry: data("kept", "then")}})
	require.Error(t, err)
}
