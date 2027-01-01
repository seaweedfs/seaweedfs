package command

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// keptBuckets is a remote that holds buckets, each with the number of its objects.
type keptBuckets struct {
	bucketRemote
	objects map[string]int
}

func (r keptBuckets) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}
func (r keptBuckets) CreateBucket(name string) error {
	r.objects[name] += 0
	return nil
}
func (r keptBuckets) DeleteBucket(name string) error {
	delete(r.objects, name)
	return nil
}
func (r keptBuckets) ListBuckets() (buckets []*remote_storage.Bucket, err error) {
	for name := range r.objects {
		buckets = append(buckets, &remote_storage.Bucket{Name: name})
	}
	return buckets, nil
}
func (r keptBuckets) ListDirectory(_ context.Context, loc *remote_pb.RemoteStorageLocation, visit remote_storage.VisitFunc) error {
	count, found := r.objects[loc.Bucket]
	if !found {
		return errors.New("NoSuchBucket")
	}
	for range count {
		if err := visit("/", "f", false, &filer_pb.RemoteEntry{}); err != nil {
			return err
		}
	}
	return nil
}

func unmountedBucketEvent(t *testing.T, name string, mounted *remote_pb.RemoteStorageLocation) *filer_pb.SubscribeMetadataResponse {
	content, err := proto.Marshal(mounted)
	require.NoError(t, err)
	return &filer_pb.SubscribeMetadataResponse{Directory: "/buckets", TsNs: 10, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
			filer.ExtKeepRemoteObjectKey: []byte("true"), filer.ExtEndedMountKey: content,
		}},
	}}
}

// The filer has ended the mount of a deleted bucket. The remote bucket goes with
// it when it is empty, whether the table without the mount comes before or after.
func TestRemoteBucketOfAnUnmountedBucket(t *testing.T) {
	gold := &remote_pb.RemoteStorageLocation{Name: tableStorage, Bucket: "gold-1", Path: "/", MountedAtNs: 1}
	folder := &remote_pb.RemoteStorageLocation{Name: tableStorage, Bucket: "gold-1", Path: "/folder", MountedAtNs: 1}
	for _, tc := range []struct {
		name       string
		mounted    *remote_pb.RemoteStorageLocation
		objects    int
		tableFirst bool
		stays      bool
	}{
		{"empty", gold, 0, false, false},
		{"empty, the table comes first", gold, 0, true, false},
		{"with objects", gold, 2, true, true},
		{"only a folder was mounted", folder, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{"/buckets/gold": tc.mounted})
			remote := keptBuckets{objects: map[string]int{"gold-1": tc.objects}}
			remote_storage.RemoteStorageClientMakers[tableStorage] = remote
			without := tableChange(fake.table, nil, 9)
			if tc.tableFirst {
				require.NoError(t, process(without))
			}
			for range 2 { // the event can come again
				require.NoError(t, process(unmountedBucketEvent(t, "gold", tc.mounted)))
				require.Nil(t, option.mountOf("/buckets/gold"))
				_, stays := remote.objects["gold-1"]
				require.Equal(t, tc.stays, stays)
			}
			if !tc.tableFirst {
				require.NoError(t, process(without))
			}
			require.Empty(t, option.ownMounts)
		})
	}
}

// What a deleted bucket left on the remote is not handed to the next one of the name.
func TestNewBucketIsNotMountedOnTheObjectsOfAnother(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{})
	remote := keptBuckets{objects: map[string]int{"gold": 3, "silver": 0}}
	remote_storage.RemoteStorageClientMakers[tableStorage] = remote
	table := fake.table
	require.NoError(t, process(folderEvent("/buckets", "gold")))
	require.Nil(t, option.mountOf("/buckets/gold"))
	require.Equal(t, table, fake.table)
	require.Equal(t, 3, remote.objects["gold"])

	require.NoError(t, process(folderEvent("/buckets", "silver")))
	require.NotNil(t, option.mountOf("/buckets/silver"))
}
