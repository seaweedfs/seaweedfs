package weed_server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestBucketIsHandedOverAndGivenBack(t *testing.T) {
	master := &shardMaster{leaseMs: 10_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	var filers []*FilerServer
	for i := range 2 {
		fs := newShardTestFilerOn(t, address, newLevelDB3Store(t))
		fs.option.Host = pb.ServerAddress(strings.Replace(string(fs.option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
		filers = append(filers, fs)
	}
	home, other := filers[0], filers[1]
	create := func(fs *FilerServer, name string) error {
		return pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			return filer_pb.CreateEntry(t.Context(), client, &filer_pb.CreateEntryRequest{Directory: "/buckets/b", SkipCheckParentDirectory: true, Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes()}})
		})
	}
	master.move(home.option.Host, other.option.Host)
	for _, fs := range filers {
		// the name is too short for a bucket that is made on the way
		require.NoError(t, fs.filer.Store.InsertEntry(t.Context(), &filer.Entry{FullPath: "/buckets/b", Attr: filer.Attr{Mode: os.ModeDir | 0o755}}))
		fs.startBucketLease(fs.masterCtx)
		go fs.followBucketOwners(fs.masterCtx)
		go fs.keepBucketCopies(fs.masterCtx)
		go fs.keepBucketDeletions(fs.masterCtx)
	}
	require.NoError(t, create(home, "first"))
	require.NoError(t, create(home, "old"))
	require.Eventually(t, func() bool { return master.isUpToDate(other) }, 20*time.Second, 20*time.Millisecond)
	owner := func() string {
		master.mu.Lock()
		defer master.mu.Unlock()
		return master.owner
	}

	// writes come to both filers all the time, and none may fail
	stop, written := make(chan struct{}), make([]int, 4)
	var writing sync.WaitGroup
	for w := range written {
		writing.Add(1)
		go func() {
			defer writing.Done()
			for ; ; written[w]++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := create(filers[w%2], fmt.Sprintf("f%d.%d", w, written[w])); err != nil {
					t.Errorf("write %d of %d: %v", written[w], w, err)
					return
				}
			}
		}()
	}
	// these began before and do not end in time
	started, release := make(chan struct{}), make(chan struct{})
	slow := make(chan error, 4)
	go func() {
		_, err := home.bucketUnary(t.Context(), &filer_pb.DeleteEntryRequest{Directory: "/buckets/b", Name: "first"}, &grpc.UnaryServerInfo{FullMethod: filer_pb.SeaweedFiler_DeleteEntry_FullMethodName}, func(ctx context.Context, req any) (any, error) {
			started <- struct{}{}
			<-release
			return home.DeleteEntry(ctx, req.(*filer_pb.DeleteEntryRequest))
		})
		slow <- err
	}()
	go func() {
		request := &filer_pb.CreateEntryRequest{Directory: "/buckets/b", SkipCheckParentDirectory: true, Entry: &filer_pb.Entry{Name: "slow", Attributes: raceFileAttributes()}}
		_, err := home.bucketUnary(t.Context(), request, &grpc.UnaryServerInfo{FullMethod: filer_pb.SeaweedFiler_CreateEntry_FullMethodName}, func(ctx context.Context, req any) (any, error) {
			started <- struct{}{}
			<-release
			return home.CreateEntry(ctx, req.(*filer_pb.CreateEntryRequest))
		})
		slow <- err
	}()
	go func() {
		rename := &renameRequestStream{ctx: t.Context(), req: &filer_pb.StreamRenameEntryRequest{OldDirectory: "/buckets/b", OldName: "old", NewDirectory: "/buckets/b", NewName: "new"}}
		slow <- home.bucketStream(nil, rename, &grpc.StreamServerInfo{FullMethod: filer_pb.SeaweedFiler_StreamRenameEntry_FullMethodName}, func(_ any, stream grpc.ServerStream) error {
			req := &filer_pb.StreamRenameEntryRequest{}
			if err := stream.RecvMsg(req); err != nil {
				return err
			}
			started <- struct{}{}
			<-release
			typed := &grpc.GenericServerStream[filer_pb.StreamRenameEntryRequest, filer_pb.StreamRenameEntryResponse]{ServerStream: stream}
			if err := sendRenameKeepAlive(typed); err != nil {
				return err
			}
			return home.StreamRenameEntry(req, typed)
		})
	}()
	go func() {
		put := func(name string) *filer_pb.ObjectMutation {
			return &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: "/buckets/b", Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes()}}
		}
		request := &filer_pb.ObjectTransactionRequest{LockKey: "/buckets/b/put1", RequestId: "slow", Mutations: []*filer_pb.ObjectMutation{put("put1"), put("put2")}}
		resp, err := home.bucketUnary(t.Context(), request, &grpc.UnaryServerInfo{FullMethod: filer_pb.SeaweedFiler_ObjectTransaction_FullMethodName}, func(ctx context.Context, req any) (any, error) {
			started <- struct{}{}
			<-release
			return home.ObjectTransaction(ctx, req.(*filer_pb.ObjectTransactionRequest))
		})
		if err == nil && resp.(*filer_pb.ObjectTransactionResponse).Error != "" {
			err = errors.New(resp.(*filer_pb.ObjectTransactionResponse).Error)
		}
		slow <- err
	}()
	for range cap(slow) {
		<-started
	}

	began := time.Now()
	require.NoError(t, home.handOver(t.Context(), "b", other.option.Host, string(home.option.Host)))
	require.Greater(t, time.Since(began), handoverRunningWait)
	require.Equal(t, string(other.option.Host), owner())
	close(release)
	for range cap(slow) {
		require.NoError(t, <-slow)
	}

	go other.returnBuckets(other.masterCtx)
	require.Eventually(t, func() bool { return owner() == string(home.option.Host) }, 20*time.Second, 20*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	close(stop)
	writing.Wait()
	require.Empty(t, master.home)
	require.Eventually(t, func() bool { return master.isUpToDate(other) }, 20*time.Second, 20*time.Millisecond)

	want := bucketContents(t, home)
	for w, count := range written {
		require.Positive(t, count)
		for i := range count {
			name := util.FullPath(fmt.Sprintf("/buckets/b/f%d.%d", w, i))
			_, err := home.filer.Store.FindEntry(t.Context(), name)
			_, otherErr := other.filer.Store.FindEntry(t.Context(), name)
			require.NoError(t, err, "%s of %v, at the other filer: %v", name, written, otherErr)
		}
	}
	for _, name := range []string{"slow", "new", "put1", "put2"} {
		_, err := home.filer.Store.FindEntry(t.Context(), util.FullPath("/buckets/b").Child(name))
		require.NoError(t, err, name)
	}
	for _, name := range []string{"first", "old"} {
		_, err := home.filer.Store.FindEntry(t.Context(), util.FullPath("/buckets/b").Child(name))
		require.ErrorIs(t, err, filer_pb.ErrNotFound, name)
	}
	require.Eventually(t, func() bool { return len(bucketContents(t, other)) == len(want) }, 5*time.Second, 20*time.Millisecond)
	require.Equal(t, want, bucketContents(t, other))
	for _, fs := range filers {
		// a hand-over ends a little after the master names the new owner
		require.Eventually(t, func() bool {
			fs.bucketShards.usesMu.Lock()
			defer fs.bucketShards.usesMu.Unlock()
			return len(fs.bucketShards.uses) == 0
		}, 20*time.Second, 20*time.Millisecond)
	}

	// a copy that can not be asked leaves the bucket where it is
	other.isLeaving.Store(true)
	require.Eventually(t, func() bool { return !home.bucketCopies.isFollowedBy(other.option.Host) }, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, create(home, "alone"))
	require.Error(t, home.handOver(t.Context(), "b", other.option.Host, ""))
	require.Equal(t, string(home.option.Host), owner())
	spent, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, home.handOver(spent, "b", other.option.Host, ""), context.Canceled)
	require.NoError(t, create(home, "still served"))
}

type renameRequestStream struct {
	grpc.ServerStream
	ctx context.Context
	req *filer_pb.StreamRenameEntryRequest
}

func (s *renameRequestStream) Context() context.Context     { return s.ctx }
func (s *renameRequestStream) SetHeader(metadata.MD) error  { return nil }
func (s *renameRequestStream) SendHeader(metadata.MD) error { return nil }
func (s *renameRequestStream) SetTrailer(metadata.MD)       {}
func (s *renameRequestStream) SendMsg(any) error            { return nil }
func (s *renameRequestStream) RecvMsg(m any) error {
	proto.Merge(m.(proto.Message), s.req)
	return nil
}

func TestBucketGoesToACopyThatFollows(t *testing.T) {
	var c bucketCopies
	c.streams = map[*followStream]struct{}{{filer: "f3:8888"}: {}}
	upToDate := []string{"f2:8888", "f3:8888"}
	for start := range upToDate {
		to, isFollowed := c.followedCopy(upToDate, start)
		require.True(t, isFollowed)
		require.Equal(t, pb.ServerAddress("f3:8888"), to, "f2 stopped following, so it may be down")
	}
	_, isFollowed := c.followedCopy([]string{"f2:8888"}, 0)
	require.False(t, isFollowed)
}

// The copy never renews by itself: it has to be told of the new owner.
func TestCopiesFollowTheNewOwnerAtOnce(t *testing.T) {
	master := &shardMaster{leaseMs: 60_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	var filers []*FilerServer
	for i := range 3 {
		fs := newShardTestFilerOn(t, address, newLevelDB3Store(t))
		fs.option.Host = pb.ServerAddress(strings.Replace(string(fs.option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
		filers = append(filers, fs)
	}
	home, next, copied := filers[0], filers[1], filers[2]
	create := func(fs *FilerServer, name string) error {
		_, err := fs.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/b", SkipCheckParentDirectory: true, Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes()}})
		return err
	}
	master.move(home.option.Host, next.option.Host, copied.option.Host)
	for _, fs := range filers {
		require.NoError(t, fs.renewBucketLease(fs.masterCtx))
		go fs.followBucketOwners(fs.masterCtx)
		go fs.keepBucketCopies(fs.masterCtx)
	}
	require.NoError(t, create(home, "first"))
	require.Eventually(t, func() bool { return master.isUpToDate(next, copied) }, 20*time.Second, 20*time.Millisecond)

	home.isLeaving.Store(true)
	require.NoError(t, home.handOver(t.Context(), "b", next.option.Host, ""))
	require.NoError(t, next.renewBucketLease(t.Context()))
	require.NoError(t, create(next, "second"))
	require.Eventually(t, func() bool {
		_, err := copied.filer.Store.FindEntry(t.Context(), "/buckets/b/second")
		return err == nil
	}, 5*time.Second, 20*time.Millisecond)
}
