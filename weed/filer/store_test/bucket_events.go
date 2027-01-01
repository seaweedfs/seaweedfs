package store_test

import (
	"context"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// loggedFiler is a filer on a store, and the events of what was done through it.
type loggedFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	t      *testing.T
	f      *filer.Filer
	events []*filer_pb.SubscribeMetadataResponse
}

func newLoggedFiler(t *testing.T, store filer.FilerStore) *loggedFiler {
	dial := &filer.DialOptions{Filer: grpc.WithTransportCredentials(insecure.NewCredentials())}
	f := filer.NewFiler(pb.ServerDiscovery{}, dial, "", "", "", "", "", 255, nil)
	f.DirBucketsPath = "/buckets"
	f.SetStore(store)
	// a collection that the bucket does not own needs no master to be deleted
	require.NoError(t, f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/", Collection: "shared"}))
	return &loggedFiler{t: t, f: f}
}

func (l *loggedFiler) log(change func(ctx context.Context) error) {
	l.t.Helper()
	ctx, sink := filer.WithMetadataEventSink(context.Background())
	require.NoError(l.t, change(ctx))
	l.events = append(l.events, proto.Clone(sink.Last()).(*filer_pb.SubscribeMetadataResponse))
}

func (l *loggedFiler) create(path util.FullPath, mode os.FileMode) {
	l.t.Helper()
	l.log(func(ctx context.Context) error {
		now := time.Now()
		return l.f.CreateEntry(ctx, &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: mode, Mtime: now, Crtime: now}}, nil, false, false, nil, false, 255)
	})
}

func (l *loggedFiler) mkdir(path util.FullPath) {
	l.t.Helper()
	l.create(path, os.ModeDir|0755)
}

func (l *loggedFiler) remove(path util.FullPath) {
	l.t.Helper()
	l.log(func(ctx context.Context) error {
		return l.f.DeleteEntryMetaAndData(ctx, path, true, false, false, false, nil, time.Time{})
	})
}

func (l *loggedFiler) names(dir util.FullPath) (names []string) {
	l.t.Helper()
	_, err := l.f.Store.ListDirectoryEntries(context.Background(), dir, "", true, 100, func(entry *filer.Entry) (bool, error) {
		names = append(names, entry.Name())
		return true, nil
	})
	require.NoError(l.t, err)
	return names
}

func (l *loggedFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: l.f.Signature, Digest: util.Digest()}, nil
}

func (l *loggedFiler) SubscribeLocalMetadata(_ *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
	for _, event := range l.events {
		if err := stream.Send(event); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

// reads has the filer follow the log of peer, which can be the filer itself, and
// returns once all of it is applied.
func (l *loggedFiler) reads(peer *loggedFiler) {
	l.t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(l.t, err)
	address := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, peer)
	go server.Serve(lis)
	defer pb.InvalidateGrpcConnection(address.ToGrpcAddress())
	defer server.Stop()

	from := time.Unix(0, peer.events[0].TsNs-1)
	if peer.f.Signature != l.f.Signature {
		offset := make([]byte, 8)
		util.Uint64toBytes(offset, uint64(from.UnixNano()))
		require.NoError(l.t, l.f.Store.KvPut(context.Background(), filer.GetPeerMetaOffsetKey(peer.f.Signature), offset))
	}
	if l.f.MetaAggregator == nil {
		l.f.MetaAggregator = filer.NewMetaAggregator(l.f, "127.0.0.1:2", l.f.GrpcDialOption)
		l.t.Cleanup(l.f.MetaAggregator.Shutdown)
	}
	l.f.MetaAggregator.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(address), IsAdd: true}, from)
	last := peer.events[len(peer.events)-1].TsNs
	require.Eventually(l.t, func() bool { return l.f.MetaAggregator.PeerDeliveredThrough(address, last) }, time.Minute, time.Millisecond)
}

// TestBucketEvents checks that a store which keeps each bucket apart loses what
// it has of a deleted bucket, and not what is in a bucket made again under the
// name by the time the event of the delete is read. hasPlace tells whether the
// store keeps a place for a bucket.
func TestBucketEvents(t *testing.T, newStore func(t *testing.T) filer.FilerStore, hasPlace func(store filer.FilerStore, bucket string) bool) {
	t.Run("own log", func(t *testing.T) {
		store := newStore(t)
		l := newLoggedFiler(t, store)
		for _, name := range []string{"again", "gone"} {
			bucket := util.FullPath("/buckets/" + name)
			l.mkdir(bucket)
			l.create(bucket.Child("old"), 0644)
			l.remove(bucket)
			require.False(t, hasPlace(store, name))
		}
		l.mkdir("/buckets/again")
		l.create("/buckets/again/new", 0644)
		l.mkdir("/buckets/from")
		l.log(func(ctx context.Context) error {
			from, err := l.f.FindEntry(ctx, "/buckets/from")
			require.NoError(t, err)
			to := from.ShallowClone()
			to.FullPath = "/buckets/to"
			require.NoError(t, l.f.Store.InsertEntry(ctx, to))
			require.NoError(t, l.f.Store.DeleteEntry(ctx, from.FullPath))
			l.f.NotifyUpdateEvent(ctx, from, to, false, false, nil)
			return nil
		})
		require.False(t, hasPlace(store, "from"))
		l.mkdir("/buckets/from")
		l.create("/buckets/from/new", 0644)

		for range 2 {
			l.reads(l)
			require.Equal(t, []string{"new"}, l.names("/buckets/again"))
			require.Equal(t, []string{"new"}, l.names("/buckets/from"))
			require.False(t, hasPlace(store, "gone"), "the events of a bucket leave nothing behind")
		}
	})

	t.Run("peer with a store of its own", func(t *testing.T) {
		store := newStore(t)
		l, peer, other := newLoggedFiler(t, store), newLoggedFiler(t, newStore(t)), newLoggedFiler(t, newStore(t))
		for _, name := range []string{"again", "gone", "changed"} {
			bucket := util.FullPath("/buckets/" + name)
			peer.mkdir(bucket)
			peer.mkdir(bucket.Child("dir"))
			peer.create(bucket.Child("dir").Child("old"), 0644)
		}
		l.reads(peer)
		require.Equal(t, []string{"old"}, l.names("/buckets/again/dir"))
		require.True(t, hasPlace(store, "gone"))

		peer.events = nil
		for _, name := range []string{"again", "gone", "changed"} {
			peer.remove(util.FullPath("/buckets/" + name))
		}
		other.mkdir("/buckets/again")
		other.create("/buckets/again/new", 0644)
		l.reads(other)
		l.create("/buckets/changed/kept", 0644) // while nobody here knows of the delete
		for range 2 {
			l.reads(peer)
			require.Equal(t, []string{"new"}, l.names("/buckets/again"))
			require.Empty(t, l.names("/buckets/again/dir"))
			require.Equal(t, []string{"kept"}, l.names("/buckets/changed"))
			require.False(t, hasPlace(store, "gone"))
			require.ElementsMatch(t, []string{"again", "changed"}, l.names("/buckets"))
		}
	})
}

// TestBucketEventsOfSharedStore is for two stores on one database.
func TestBucketEventsOfSharedStore(t *testing.T, first, second filer.FilerStore) {
	l, peer := newLoggedFiler(t, first), newLoggedFiler(t, second)
	require.Equal(t, l.f.Signature, peer.f.Signature)
	for _, name := range []string{"again", "gone"} {
		bucket := util.FullPath("/buckets/" + name)
		peer.mkdir(bucket)
		peer.create(bucket.Child("old"), 0644)
		require.Equal(t, []string{"old"}, l.names(bucket))
		peer.remove(bucket)
	}
	peer.mkdir("/buckets/again")
	peer.create("/buckets/again/new", 0644)
	l.reads(peer)
	require.Equal(t, []string{"new"}, l.names("/buckets/again"))
	require.Equal(t, []string{"new"}, peer.names("/buckets/again"))
	l.create("/buckets/gone/made", 0644) // the place that it knew is gone
	require.Equal(t, []string{"made"}, peer.names("/buckets/gone"))
}
