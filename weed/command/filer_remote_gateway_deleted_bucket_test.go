package command

import (
	"context"
	"errors"
	"fmt"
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

func TestRemoteBucketOfAnotherMountStays(t *testing.T) {
	gold := &remote_pb.RemoteStorageLocation{Name: tableStorage, Bucket: "shared", Path: "/", MountedAtNs: 1}
	_, _, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/gold": gold, "/buckets/silver": {Name: tableStorage, Bucket: "shared", Path: "/folder"},
	})
	remote := keptBuckets{objects: map[string]int{"shared": 0}}
	remote_storage.RemoteStorageClientMakers[tableStorage] = remote
	require.NoError(t, process(unmountedBucketEvent(t, "gold", gold)))
	require.Contains(t, remote.objects, "shared")
}

// retainingRemote lists nothing, but knows of what it retains.
type retainingRemote struct{ keptBuckets }

func (r retainingRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}
func (r retainingRemote) ListDirectory(context.Context, *remote_pb.RemoteStorageLocation, remote_storage.VisitFunc) error {
	return nil
}
func (r retainingRemote) IsBucketEmpty(name string) (bool, error) { return r.objects[name] == 0, nil }

func TestRemoteBucketWithRetainedObjectsStays(t *testing.T) {
	gold := &remote_pb.RemoteStorageLocation{Name: tableStorage, Bucket: "gold", Path: "/", MountedAtNs: 1}
	_, _, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{"/buckets/gold": gold})
	remote := retainingRemote{keptBuckets{objects: map[string]int{"gold": 1}}}
	remote_storage.RemoteStorageClientMakers[tableStorage] = remote
	require.NoError(t, process(unmountedBucketEvent(t, "gold", gold)))
	require.Contains(t, remote.objects, "gold")
}

// versionedRemote lists nothing of a bucket with old versions, and refuses to delete it.
type versionedRemote struct{ keptBuckets }

func (r versionedRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}
func (r versionedRemote) ListDirectory(context.Context, *remote_pb.RemoteStorageLocation, remote_storage.VisitFunc) error {
	return nil
}
func (r versionedRemote) DeleteBucket(name string) error {
	return fmt.Errorf("delete bucket %s: %w", name, remote_storage.ErrBucketNotEmpty)
}

// An event that fails is tried again for ever, and the other buckets wait for it.
func TestRemoteBucketWithOldVersionsDoesNotHoldUpTheOthers(t *testing.T) {
	gold := &remote_pb.RemoteStorageLocation{Name: tableStorage, Bucket: "gold", Path: "/", MountedAtNs: 1}
	option, _, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{"/buckets/gold": gold})
	remote_storage.RemoteStorageClientMakers[tableStorage] = versionedRemote{}
	require.NoError(t, process(unmountedBucketEvent(t, "gold", gold)))
	require.Nil(t, option.mountOf("/buckets/gold"))
}

// goneRemote has no such bucket, and does not let the gateway list the others.
type goneRemote struct{ keptBuckets }

func (r goneRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}
func (r goneRemote) ListDirectory(context.Context, *remote_pb.RemoteStorageLocation, remote_storage.VisitFunc) error {
	return fmt.Errorf("list directory: %w", remote_storage.ErrBucketNotFound)
}
func (r goneRemote) ListBuckets() ([]*remote_storage.Bucket, error) {
	return nil, errors.New("access denied")
}

func TestRemoteBucketThatIsGoneNeedsNoListOfBuckets(t *testing.T) {
	gold := &remote_pb.RemoteStorageLocation{Name: tableStorage, Bucket: "gold", Path: "/", MountedAtNs: 1}
	_, _, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{"/buckets/gold": gold})
	remote_storage.RemoteStorageClientMakers[tableStorage] = goneRemote{}
	require.NoError(t, process(unmountedBucketEvent(t, "gold", gold)))
}

// brokenRemote has no client.
type brokenRemote struct{ keptBuckets }

func (r brokenRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return nil, errors.New("no credentials")
}

// The creation is tried again as one of a new bucket.
func TestCreationWithoutARemoteClientIsTriedAgainInFull(t *testing.T) {
	option, _, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{})
	remote := keptBuckets{objects: map[string]int{"gold": 3}}
	remote_storage.RemoteStorageClientMakers[tableStorage] = brokenRemote{remote}
	require.ErrorContains(t, process(folderEvent("/buckets", "gold")), "no credentials")
	require.Nil(t, option.mountOf("/buckets/gold"))
	remote_storage.RemoteStorageClientMakers[tableStorage] = remote
	require.NoError(t, process(folderEvent("/buckets", "gold")))
	require.Nil(t, option.mountOf("/buckets/gold"), "the remote bucket has objects")
}

// fullBuckets deletes a bucket only when it is empty.
type fullBuckets struct{ keptBuckets }

func (r fullBuckets) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}
func (r fullBuckets) DeleteBucket(name string) error {
	if r.objects[name] > 0 {
		return fmt.Errorf("delete bucket %s: %w", name, remote_storage.ErrBucketNotEmpty)
	}
	return r.keptBuckets.DeleteBucket(name)
}

// A remote bucket that is not empty stays, and the changes of the other buckets go on.
func TestRemoteBucketThatIsNotEmptyStays(t *testing.T) {
	gold := &filer_pb.Entry{Name: "gold", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	silver := &filer_pb.Entry{Name: "silver", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	for _, tc := range []struct {
		name    string
		message *filer_pb.EventNotification
		mounted bool
	}{
		{"deleted", &filer_pb.EventNotification{OldEntry: gold}, false},
		// its files are renamed in events of their own, from the old mount
		{"renamed", &filer_pb.EventNotification{OldEntry: gold, NewEntry: silver, NewParentPath: "/buckets"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
				"/buckets/gold": {Name: tableStorage, Bucket: "gold", Path: "/"},
			})
			remote := fullBuckets{keptBuckets{objects: map[string]int{"gold": 1}}}
			remote_storage.RemoteStorageClientMakers[tableStorage] = remote
			require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: "/buckets", TsNs: 1, EventNotification: tc.message}))
			require.Equal(t, 1, remote.objects["gold"])
			require.Equal(t, tc.mounted, option.mountOf("/buckets/gold") != nil)
			require.Equal(t, tc.mounted, option.mountOf("/buckets/silver") != nil)
			table, err := filer.UnmarshalRemoteStorageMappings(fake.table)
			require.NoError(t, err)
			require.Equal(t, tc.mounted, table.Mappings["/buckets/gold"] != nil)
		})
	}
}
