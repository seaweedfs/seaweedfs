package command

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// tableFiler keeps the mount table. A read of it waits a moment for a second
// one, so that two writers which do not take turns both read the same table.
type tableFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu     sync.Mutex
	table  []byte
	reads  int
	second chan struct{}
	full   bool // takes no writes
	lost   bool // takes writes, but the answers are lost
	onFull func()
	ahead  time.Duration // of the clock here
}

func (f *tableFiler) Ping(context.Context, *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	return &filer_pb.PingResponse{StartTimeNs: time.Now().Add(f.ahead).UnixNano()}, nil
}

func (f *tableFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	table := f.table
	f.reads++
	if f.reads == 2 {
		close(f.second)
	}
	f.mu.Unlock()
	select {
	case <-f.second:
	case <-time.After(200 * time.Millisecond):
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: table, Attributes: &filer_pb.FuseAttributes{}}}, nil
}

func (f *tableFiler) ListEntries(*filer_pb.ListEntriesRequest, grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	return nil
}

func (f *tableFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.full {
		if f.onFull != nil {
			f.onFull()
		}
		return nil, errors.New("no space left on device")
	}
	if !bytes.Equal(f.table, req.Condition.GetClauses()[0].ExpectedEntry.Content) {
		return &filer_pb.CreateEntryResponse{Error: "changed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	f.table = req.Entry.Content
	if f.lost {
		return nil, errors.New("connection reset by peer")
	}
	return &filer_pb.CreateEntryResponse{}, nil
}

type bucketRemote struct{ *recordingRemote }

func (r bucketRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}
func (r bucketRemote) HasBucket() bool           { return true }
func (r bucketRemote) CreateBucket(string) error { return nil }
func (r bucketRemote) DeleteBucket(string) error { return nil }

// newTableGateway returns a gateway with one remote storage, the filer that keeps
// its mount table, and what processes the events. mounts are in the table and
// known to the gateway.
func newTableGateway(t *testing.T, mounts map[string]*remote_pb.RemoteStorageLocation) (*RemoteGatewayOptions, *tableFiler, func(*filer_pb.SubscribeMetadataResponse) error) {
	remote_storage.RemoteStorageClientMakers[tableStorage] = bucketRemote{&recordingRemote{}}
	t.Cleanup(func() {
		delete(remote_storage.RemoteStorageClientMakers, tableStorage)
		remote_storage.ResetRemoteStorageClients()
	})
	table, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: mounts})
	require.NoError(t, err)

	var listener net.Listener
	// the filer address carries the HTTP port, which is the gRPC port - 10000
	for port := 0; port <= 10000; port = listener.Addr().(*net.TCPAddr).Port {
		listener, err = net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
	}
	fake := &tableFiler{table: table, second: make(chan struct{})}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, fake)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	address := "127.0.0.1:" + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port-10000)
	createAt, no, noSuffix := "", "", false
	option := &RemoteGatewayOptions{filerAddress: &address, grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		bucketsDir: "/buckets", createBucketAt: &createAt, createBucketRandomSuffix: &noSuffix, include: &no, exclude: &no,
		mappings:    &remote_pb.RemoteStorageMapping{PrimaryBucketStorageName: tableStorage, Mappings: mounts},
		remoteConfs: map[string]*remote_pb.RemoteConf{tableStorage: {Name: tableStorage, Type: tableStorage}},
	}
	require.NoError(t, option.noteStart())
	process, err := option.makeBucketedEventProcessor(nil)
	require.NoError(t, err)
	return option, fake, process
}

const tableStorage = "mounttabletest"

func newEntryEvent(dir string, entry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{Directory: dir, TsNs: 1, EventNotification: &filer_pb.EventNotification{NewParentPath: dir, NewEntry: entry}}
}

func folderEvent(dir, name string) *filer_pb.SubscribeMetadataResponse {
	return newEntryEvent(dir, &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}})
}

func tableEvent(table []byte) *filer_pb.SubscribeMetadataResponse {
	return newEntryEvent(filer.DirectoryEtcRemote, &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: table})
}

// The gateway's jobs run side by side: two buckets created at once both stay in
// the mount table, while the gateway takes in the table and configuration it is
// told of and looks buckets up in them.
func TestGatewayJobsShareTheMountTable(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/bronze": {Name: tableStorage, Bucket: "bronze", Path: "/", MountedAtNs: 1},
	})
	before := fake.table
	confContent, err := proto.Marshal(&remote_pb.RemoteConf{Name: tableStorage, Type: tableStorage})
	require.NoError(t, err)
	sideBySide := func(events ...*filer_pb.SubscribeMetadataResponse) {
		var wg sync.WaitGroup
		for _, resp := range events {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := process(resp); err != nil {
					t.Error(err)
				}
			}()
		}
		option.findRemoteStorageClient("gold")
		option.detectBucketInfo("/buckets/silver")
		wg.Wait()
	}

	// An entry without data is looked up in the table and no more.
	sideBySide(folderEvent("/buckets", "gold"), folderEvent("/buckets", "silver"), folderEvent("/buckets/gold", "folder"),
		tableEvent(before), newEntryEvent(filer.DirectoryEtcRemote, &filer_pb.Entry{Name: tableStorage + filer.REMOTE_STORAGE_CONF_SUFFIX, Content: confContent}))
	// The creation of a bucket that is mounted comes again.
	sideBySide(folderEvent("/buckets", "bronze"), folderEvent("/buckets/bronze", "1"), folderEvent("/buckets/bronze", "2"), folderEvent("/buckets/bronze", "3"))

	mappings, err := filer.UnmarshalRemoteStorageMappings(fake.table)
	require.NoError(t, err)
	for _, bucket := range []string{"/buckets/gold", "/buckets/silver", "/buckets/bronze"} {
		require.Contains(t, mappings.Mappings, bucket)
		require.NotNil(t, option.mountOf(bucket), bucket)
	}
}

// The table that is written for one new bucket comes along the log while another
// one is mounted already, but not in that table. What is written to the second
// bucket until its own table comes has to go up too.
func TestMountOfANewBucketOutlastsAnOlderTable(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{})
	require.NoError(t, process(folderEvent("/buckets", "gold")))
	older := fake.table
	require.NoError(t, process(folderEvent("/buckets", "silver")))
	newer := fake.table

	require.NoError(t, process(tableEvent(older)))
	require.NotNil(t, option.mountOf("/buckets/gold"))
	require.NotNil(t, option.mountOf("/buckets/silver"), "the table is from before the mount")
	require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: filer.DirectoryEtcRemote, TsNs: 1, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: older},
	}}))
	require.NotNil(t, option.mountOf("/buckets/silver"), "the table was deleted before the mount")

	require.NoError(t, process(tableEvent(newer)))
	require.NotNil(t, option.mountOf("/buckets/silver"))
	require.NoError(t, process(tableEvent(older)))
	require.Nil(t, option.mountOf("/buckets/silver"), "a table without a mount that was in one before has it unmounted")
}

// A bucket is deleted and created again under its name, and the tables from
// before and after the deletion come only then.
func TestMountOfABucketCreatedAgain(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/gold": {Name: tableStorage, Bucket: "gold-1", Path: "/"},
	})
	*option.createBucketRandomSuffix = true
	first := fake.table
	require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: "/buckets", TsNs: 1, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "gold", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	}}))
	require.Nil(t, option.mountOf("/buckets/gold"))
	deleted := fake.table
	require.NoError(t, process(folderEvent("/buckets", "gold")))
	mount := option.mountOf("/buckets/gold")
	require.NotNil(t, mount)
	require.NotEqual(t, "gold-1", mount.Bucket)

	require.NoError(t, process(tableEvent(first)))
	require.Same(t, mount, option.mountOf("/buckets/gold"), "the table has the mount of the deleted bucket")
	require.NoError(t, process(tableEvent(deleted)))
	require.Same(t, mount, option.mountOf("/buckets/gold"), "the table is from before the second mount")
}

// The gateway is ahead of the log: the tables from before it deleted and created
// a bucket again come later, and may have the same mount as the new one.
func TestMountOfABucketAheadOfItsTables(t *testing.T) {
	deleteGold := &filer_pb.SubscribeMetadataResponse{Directory: "/buckets", TsNs: 1, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "gold", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	}}
	createGold := folderEvent("/buckets", "gold")
	for name, tablesBetween := range map[string]int{"created again before any table": 0, "created again after the first table": 1} {
		for _, suffix := range []bool{false, true} {
			t.Run(name+", random suffix "+strconv.FormatBool(suffix), func(t *testing.T) {
				option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{})
				*option.createBucketRandomSuffix = suffix
				require.NoError(t, process(createGold))
				tables := [][]byte{fake.table}
				require.NoError(t, process(deleteGold))
				tables = append(tables, fake.table)
				for _, table := range tables[:tablesBetween] {
					require.NoError(t, process(tableEvent(table)))
					require.Nil(t, option.mountOf("/buckets/gold"), "the table is from before the deletion")
				}
				require.NoError(t, process(createGold))
				mount := option.mountOf("/buckets/gold")
				require.NotNil(t, mount)
				for _, table := range tables[tablesBetween:] {
					require.NoError(t, process(tableEvent(table)))
					require.Same(t, mount, option.mountOf("/buckets/gold"), "the table is from before the second mount")
				}
				require.NoError(t, process(tableEvent(fake.table)))
				require.NotNil(t, option.mountOf("/buckets/gold"))
				require.NoError(t, process(tableEvent(tables[1])))
				require.Nil(t, option.mountOf("/buckets/gold"), "unmounted after all")
			})
		}
	}
}

// A mount that cannot be saved is made anew when the stream starts again. The
// remote may have refused the name.
func TestUnsavedMountEndsWithTheStream(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{})
	fake.full = true
	require.Error(t, process(folderEvent("/buckets", "gold")))
	require.NoError(t, option.collectRemoteStorageConf())
	require.Nil(t, option.mountOf("/buckets/gold"))
	require.NoError(t, process(tableEvent(nil)))
	require.Nil(t, option.mountOf("/buckets/gold"))
}

type refusingRemote struct {
	bucketRemote
	err error
}

func (r refusingRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}
func (r refusingRemote) CreateBucket(string) error { return r.err }

// A creation that fails holds up the changes of all buckets. One that would fail
// at each try is left out, and the bucket is not mounted.
func TestBucketWhoseNameIsRefusedIsLeftOut(t *testing.T) {
	for _, tc := range []struct {
		name         string
		err          error
		randomSuffix bool
		leftOut      bool
	}{
		{"invalid name", remote_storage.ErrBucketNameInvalid, false, true},
		{"invalid name with a suffix", remote_storage.ErrBucketNameInvalid, true, true},
		{"name of another account", remote_storage.ErrBucketNameTaken, false, true},
		{"the next name has another suffix", remote_storage.ErrBucketNameTaken, true, false},
		{"no permission", errors.New("access denied"), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
				"/buckets/bronze": {Name: tableStorage, Bucket: "bronze", Path: "/"},
			})
			remote_storage.RemoteStorageClientMakers[tableStorage] = refusingRemote{bucketRemote{&recordingRemote{}}, fmt.Errorf("create bucket: %w", tc.err)}
			option.createBucketRandomSuffix = &tc.randomSuffix
			table := fake.table
			require.Equal(t, tc.leftOut, process(folderEvent("/buckets", "gold")) == nil)
			require.NoError(t, process(tableEvent(table)))
			require.Nil(t, option.mountOf("/buckets/gold"))
			require.Equal(t, table, fake.table)

			// The bucket of the old name would be deleted next.
			renamed := folderEvent("/buckets", "gold")
			renamed.EventNotification.OldEntry = &filer_pb.Entry{Name: "bronze", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
			require.Error(t, process(renamed))
			require.NotNil(t, option.mountOf("/buckets/bronze"))
		})
	}
}

// A deletion whose table could not be saved is tried again with the same mount.
func TestDeletedBucketIsUnmountedWhenTriedAgain(t *testing.T) {
	deleteGold := &filer_pb.SubscribeMetadataResponse{Directory: "/buckets", TsNs: 1, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "gold", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	}}
	for _, saved := range []bool{false, true} {
		t.Run("saved "+strconv.FormatBool(saved), func(t *testing.T) {
			option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
				"/buckets/gold": {Name: tableStorage, Bucket: "gold", Path: "/"},
			})
			mounted := fake.table
			fake.full, fake.lost = !saved, saved
			require.Error(t, process(deleteGold))
			fake.full, fake.lost = false, false
			if saved {
				require.NoError(t, process(tableChange(mounted, fake.table, 2)))
			}
			require.NoError(t, process(deleteGold))
			mappings, err := filer.UnmarshalRemoteStorageMappings(fake.table)
			require.NoError(t, err)
			require.Empty(t, mappings.Mappings)
			require.Nil(t, option.mountOf("/buckets/gold"))

			if !saved {
				require.NoError(t, process(tableChange(mounted, fake.table, 2)))
			}
			require.NoError(t, process(tableChange(fake.table, mounted, 3)))
			require.NotNil(t, option.mountOf("/buckets/gold"), "mounted again with remote.mount")
		})
	}
}

// A deletion fails after the stream has started again and the deletion has come
// once more. It takes back its own change only.
func TestFailedDeletionKeepsTheUnmountOfTheNextStream(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/gold": {Name: tableStorage, Bucket: "gold", Path: "/"},
	})
	fake.full = true
	fake.onFull = func() {
		option.mountsLock.Lock()
		defer option.mountsLock.Unlock()
		option.ownMounts = nil
		option.addOwnMount("/buckets/gold", &remote_pb.RemoteStorageLocation{})
	}
	require.Error(t, process(&filer_pb.SubscribeMetadataResponse{Directory: "/buckets", TsNs: 1, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "gold", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	}}))
	require.Nil(t, option.mountOf("/buckets/gold"))
	require.Len(t, option.ownMounts["/buckets/gold"], 1)
}

// Without a primary storage new buckets go to the storage of the only mount.
func TestNewBucketGoesToTheOnlyMountedStorage(t *testing.T) {
	option, _, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/bronze": {Name: tableStorage, Bucket: "bronze", Path: "/"},
	})
	option.mappings.PrimaryBucketStorageName = ""
	require.NoError(t, process(folderEvent("/buckets", "gold")))
	require.Equal(t, tableStorage, option.mountOf("/buckets/gold").GetName())
}

// A stream that starts again replays events from before a bucket was created
// again. They neither take its mount nor reach its remote bucket.
func TestReplayKeepsTheMountsOfTheGateway(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{})
	*option.createBucketRandomSuffix = true
	at := func(tsNs int64, resp *filer_pb.SubscribeMetadataResponse) *filer_pb.SubscribeMetadataResponse {
		resp.TsNs = tsNs
		return resp
	}
	remove := &filer_pb.SubscribeMetadataResponse{Directory: "/buckets", EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "gold", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	}}
	empty := fake.table
	require.NoError(t, process(at(10, folderEvent("/buckets", "gold"))))
	first := fake.table
	require.NoError(t, process(at(20, remove)))
	require.NoError(t, process(at(30, folderEvent("/buckets", "gold"))))
	mount := option.mountOf("/buckets/gold")

	mappings, err := filer.UnmarshalRemoteStorageMappings(fake.table)
	require.NoError(t, err)
	mappings.PrimaryBucketStorageName = tableStorage
	option.mappings, option.ownMounts = mappings, nil
	process, err = option.makeBucketedEventProcessor(nil)
	require.NoError(t, err)
	reads := fake.reads
	for _, resp := range []*filer_pb.SubscribeMetadataResponse{
		at(5, tableEvent(empty)), at(10, folderEvent("/buckets", "gold")), at(15, tableEvent(first)), at(20, remove), at(25, tableEvent(empty)),
		at(30, folderEvent("/buckets", "gold")), at(35, tableEvent(empty)), at(40, tableEvent(fake.table)),
	} {
		require.NoError(t, process(resp))
		require.Equal(t, mount.Bucket, option.mountOf("/buckets/gold").GetBucket(), "after the event at %d", resp.TsNs)
	}
	require.Equal(t, reads, fake.reads, "the bucket is not made again")
	require.NoError(t, process(at(50, tableEvent(empty))))
	require.Nil(t, option.mountOf("/buckets/gold"), "unmounted after all")
}

// The mount of an older gateway has no time. The replayed creation leaves it, and
// the bucket on the remote, as they are.
func TestReplayedCreationOfABucketMountedWithoutATime(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/gold": {Name: tableStorage, Bucket: "gold", Path: "/"},
	})
	require.NoError(t, process(folderEvent("/buckets", "gold")))
	require.Zero(t, fake.reads, "the bucket is not made again")
	require.NoError(t, process(tableChange(fake.table, nil, 2)))
	require.Nil(t, option.mountOf("/buckets/gold"))
}

// The table of a new bucket is written some time after its creation, and one that
// is written for another bucket in between does not have it. A replay that starts
// there still knows the mount.
func TestReplayOfATableBetweenACreationAndItsMount(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/gold": {Name: tableStorage, Bucket: "gold-1", Path: "/", MountedAtNs: 30},
	})
	require.NoError(t, process(tableChange(nil, nil, 35)))
	require.Equal(t, "gold-1", option.mountOf("/buckets/gold").GetBucket())
	require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: filer.DirectoryEtcRemote, TsNs: 36, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE},
	}}))
	require.Equal(t, "gold-1", option.mountOf("/buckets/gold").GetBucket(), "the table was deleted before the mount")
	require.NoError(t, process(tableChange(nil, fake.table, 40)))
	require.NoError(t, process(tableChange(fake.table, nil, 50)))
	require.Nil(t, option.mountOf("/buckets/gold"))
}

// The clock of the filer tells whether a table is from before the start: here it
// is an hour ahead.
func TestReplayOfATableStampedByAFilerWhoseClockIsAhead(t *testing.T) {
	option, fake, _ := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/gold": {Name: tableStorage, Bucket: "gold-1", Path: "/", MountedAtNs: 30},
	})
	fake.ahead = time.Hour
	require.NoError(t, option.noteStart())
	process, err := option.makeBucketedEventProcessor(nil)
	require.NoError(t, err)
	now := time.Now().Add(fake.ahead)
	require.NoError(t, process(tableChange(nil, nil, now.Add(-time.Minute).UnixNano())))
	require.Equal(t, "gold-1", option.mountOf("/buckets/gold").GetBucket(), "a table from before the start")
	require.NoError(t, process(tableChange(nil, nil, now.Add(time.Minute).UnixNano())))
	require.Nil(t, option.mountOf("/buckets/gold"), "a table from after it")
}

// A job of the last stream can still run when the next one has started.
func TestNextStreamLeavesTheStartOfTheLastOne(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/gold": {Name: tableStorage, Bucket: "gold-1", Path: "/", MountedAtNs: 30},
	})
	unmounted := tableChange(nil, nil, time.Now().Add(time.Minute).UnixNano())
	fake.ahead = time.Hour
	require.NoError(t, option.noteStart())
	require.NoError(t, process(unmounted))
	require.Nil(t, option.mountOf("/buckets/gold"))
}

// A creation that is tried again is one mount, which one table brings.
func TestUnmountAfterACreationTriedAgain(t *testing.T) {
	option, fake, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{})
	fake.full = true
	require.Error(t, process(folderEvent("/buckets", "gold")))
	require.Error(t, process(folderEvent("/buckets", "gold")))
	fake.full = false
	require.NoError(t, process(folderEvent("/buckets", "gold")))
	require.NoError(t, process(tableChange(nil, fake.table, 2)))
	require.NoError(t, process(tableChange(fake.table, nil, 3)))
	require.Nil(t, option.mountOf("/buckets/gold"))
}

// Without the random suffix a bucket that is created again has the same place on
// the remote, and only the time tells its mount from the one before.
func TestTableOfTheDeletedBucketDoesNotBringTheNewMount(t *testing.T) {
	option, _, process := newTableGateway(t, map[string]*remote_pb.RemoteStorageLocation{})
	first, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/gold": {Name: tableStorage, Bucket: "gold", Path: "/", MountedAtNs: 10},
	}})
	require.NoError(t, err)
	create := folderEvent("/buckets", "gold")
	create.TsNs = 30
	require.NoError(t, process(create))
	require.NoError(t, process(tableChange(first, first, 31)))
	require.NoError(t, process(tableChange(first, nil, 32)))
	require.Equal(t, int64(30), option.mountOf("/buckets/gold").GetMountedAtNs())
}

// Jobs run side by side, but not those on the two sides of an unmount: what was
// deleted before it is deleted on the remote, what the unmount purges is not.
func TestGatewayKeepsTheOrderAroundAnUnmount(t *testing.T) {
	var mu sync.Mutex
	var done []int64
	processor := newWriteBackProcessor(func(resp *filer_pb.SubscribeMetadataResponse) error {
		for range 100 {
			runtime.Gosched() // lets the jobs beside it overtake
		}
		mu.Lock()
		defer mu.Unlock()
		done = append(done, resp.TsNs)
		return nil
	}, 0)
	gold := map[string]*remote_pb.RemoteStorageLocation{"/buckets/gold": {Name: tableStorage, Bucket: "gold", Path: "/"}}
	admit := admitAroundUnmounts(processor)
	for i := range int64(50) {
		require.NoError(t, admit(fileEvent(1+i, "/buckets/gold", strconv.FormatInt(i, 10), true)))
	}
	require.NoError(t, admit(mountTableEvent(t, 100, gold, map[string]*remote_pb.RemoteStorageLocation{})))
	for i := range int64(50) {
		require.NoError(t, admit(fileEvent(101+i, "/buckets/gold", strconv.FormatInt(i, 10), true)))
	}
	processor.Drain()
	require.Len(t, done, 101)
	require.Equal(t, int64(100), done[50])
	require.Less(t, slices.Max(done[:50]), int64(100), "the changes before the unmount")
	require.Greater(t, slices.Min(done[51:]), int64(100), "the changes after it")
}

func TestTablesThatEndAMount(t *testing.T) {
	at := func(bucket string) map[string]*remote_pb.RemoteStorageLocation {
		return map[string]*remote_pb.RemoteStorageLocation{"/buckets/gold": {Name: tableStorage, Bucket: bucket, Path: "/"}}
	}
	both := at("gold")
	both["/buckets/silver"] = &remote_pb.RemoteStorageLocation{Name: tableStorage, Bucket: "silver", Path: "/"}
	require.True(t, endsAMount(mountTableEvent(t, 1, both, at("gold"))))
	require.True(t, endsAMount(mountTableEvent(t, 1, at("gold"), at("other"))))
	require.True(t, endsAMount(mountTableEvent(t, 1, at("gold"), nil)), "the table is deleted")
	require.False(t, endsAMount(mountTableEvent(t, 1, at("gold"), both)))
	require.False(t, endsAMount(mountTableEvent(t, 1, nil, both)))
	require.False(t, endsAMount(folderEvent("/buckets", "gold")))
}
