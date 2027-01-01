package command

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// oneEntryFiler answers every lookup with the one entry it holds.
type oneEntryFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu    sync.Mutex
	entry *filer_pb.Entry
}

func (f *oneEntryFiler) set(entry *filer_pb.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entry = entry
}

func (f *oneEntryFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &filer_pb.LookupDirectoryEntryResponse{Entry: f.entry}, nil
}

func (f *oneEntryFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.set(req.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

// The object "k.versions/v_1" has the path a version of "k" would have. Both
// daemons write it back under its own key, and only a version goes to "k".
func TestObjectNamedLikeAVersionKeepsItsKeyOnTheRemote(t *testing.T) {
	const kind = "versionkeytest"
	const generatedId = "6761c63812bd9b64704acf08a3ba5800"
	for _, tc := range []struct {
		name      string
		bucket    string
		dir       string
		file      string
		versionId string
		want      string
		isVersion bool
	}{
		{"unversioned bucket", "b", "/k.versions", "v_1", "", "/k.versions/v_1", false},
		{"unversioned bucket, like a generated id", "b", "/k.versions", "v_" + generatedId, "", "/k.versions/v_" + generatedId, false},
		{"suspended bucket", "b", "/k.versions", "v_1", "null", "/k.versions/v_1", false},
		{"suspended bucket, like the null version", "b", "/k.versions", "v_null", "null", "/k.versions/v_null", false},
		{"bucket named like a versions folder", "b.versions", "", "v_1", "", "/v_1", false},
		{"folder without an object name", "b", "/.versions", "v_1", "", "/.versions/v_1", false},
		{"version", "b", "/k.versions", "v_" + generatedId, generatedId, "/k", true},
	} {
		for _, daemon := range []string{"sync", "gateway"} {
			t.Run(tc.name+"/"+daemon, func(t *testing.T) {
				remote := &recordingRemote{}
				remote_storage.RemoteStorageClientMakers[kind] = recordingRemoteMaker{client: remote}
				t.Cleanup(func() {
					delete(remote_storage.RemoteStorageClientMakers, kind)
					remote_storage.ResetRemoteStorageClients()
				})
				filer := &oneEntryFiler{}
				address, dialOption := startFiler(t, filer)
				filerAddress, storageClass := string(address), ""
				filerSource := &source.FilerSource{}
				require.NoError(t, filerSource.DoInitialize("", address.ToGrpcAddress(), "/", false))
				filerSource.SetGrpcDialOption(dialOption)

				mountedDir := "/buckets/" + tc.bucket
				conf := &remote_pb.RemoteConf{Name: kind, Type: kind}
				mount := &remote_pb.RemoteStorageLocation{Name: kind, Bucket: "data", Path: "/"}
				var process pb.ProcessMetadataFunc
				var err error
				if daemon == "sync" {
					process, err = (&RemoteSyncOptions{filerAddress: &filerAddress, grpcDialOption: dialOption, storageClass: &storageClass}).makeEventProcessor(conf, mountedDir, mount, filerSource)
				} else {
					process, err = (&RemoteGatewayOptions{filerAddress: &filerAddress, grpcDialOption: dialOption, bucketsDir: "/buckets",
						mappings:    &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{mountedDir: mount}},
						remoteConfs: map[string]*remote_pb.RemoteConf{kind: conf},
					}).makeBucketedEventProcessor(filerSource)
				}
				require.NoError(t, err)

				dir := mountedDir + tc.dir
				object := func(content string) *filer_pb.Entry {
					entry := entryWith(tc.file, nil)
					entry.Content = []byte(content)
					if tc.versionId != "" {
						entry.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(tc.versionId)}
					}
					return entry
				}
				paths := func(locations []*remote_pb.RemoteStorageLocation) (paths []string) {
					for _, location := range locations {
						paths = append(paths, location.Path)
					}
					return paths
				}

				filer.set(object("created"))
				require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: &filer_pb.EventNotification{
					NewEntry: object("created"), NewParentPath: dir}}))
				require.Equal(t, []string{tc.want}, paths(remote.writes))

				filer.set(object("updated"))
				require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: &filer_pb.EventNotification{
					OldEntry: object("created"), NewEntry: object("updated"), NewParentPath: dir}}))
				filer.set(nil)
				require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: &filer_pb.EventNotification{
					OldEntry: object("updated")}}))
				if tc.isVersion {
					// "k" stays as it is when one of its versions changes or goes
					require.Len(t, remote.writes, 1)
					require.Empty(t, remote.deletes)
					return
				}
				require.Equal(t, []string{tc.want, tc.want}, paths(remote.writes))
				require.Equal(t, []string{tc.want}, paths(remote.deletes))
			})
		}
	}
}
