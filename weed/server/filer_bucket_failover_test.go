package weed_server

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestCopyWithTheMostTakesOver(t *testing.T) {
	master := &shardMaster{leaseMs: 10_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	var filers []*FilerServer
	for i := range 3 {
		fs := newShardTestFilerOn(t, address, newLevelDB3Store(t))
		fs.option.Host = pb.ServerAddress(strings.Replace(string(fs.option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
		filers = append(filers, fs)
	}
	first, behind, ahead := filers[0], filers[1], filers[2]
	write := func(fs *FilerServer, name string) {
		t.Helper()
		_, err := fs.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/b", SkipCheckParentDirectory: true, Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes()}})
		require.NoError(t, err)
	}
	owner := func() string {
		master.mu.Lock()
		defer master.mu.Unlock()
		return master.owner
	}
	lapse := func(owners ...string) {
		master.mu.Lock()
		master.lapsed = owners
		master.mu.Unlock()
		for _, fs := range filers {
			require.NoError(t, fs.renewBucketLease(t.Context()))
		}
	}
	master.move(first.option.Host, behind.option.Host, ahead.option.Host)
	stop := make([]context.CancelFunc, len(filers))
	for i, fs := range filers {
		fs.startBucketLease(fs.masterCtx)
		var following context.Context
		following, stop[i] = context.WithCancel(fs.masterCtx)
		go fs.followBucketOwners(following)
		go fs.keepBucketCopies(fs.masterCtx)
	}
	write(first, "all have it")
	require.Eventually(t, func() bool { return master.isUpToDate(behind, ahead) }, 20*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return len(bucketContents(t, behind)) == len(bucketContents(t, first)) }, 5*time.Second, 20*time.Millisecond)
	stop[1]()
	time.Sleep(100 * time.Millisecond)
	write(first, "one has it")
	require.Eventually(t, func() bool { return len(bucketContents(t, ahead)) == len(bucketContents(t, first)) }, 5*time.Second, 20*time.Millisecond)

	shards := func(fs *FilerServer) int { return len(fs.bucketShards.lapsedCopies(fs.option.Host)) }
	lapse()
	require.Zero(t, shards(ahead), "the owner has its lease")
	lapse(string(first.option.Host))
	require.Zero(t, shards(first))
	require.Equal(t, 1, shards(behind))
	for range 2 {
		behind.takeOver(t.Context(), behind.bucketShards.lapsedCopies(behind.option.Host)[string(first.option.Host)], false, map[string]bool{})
		require.Equal(t, string(first.option.Host), owner(), "another copy has more")
	}

	// while the one with more does not answer, the other one waits for some time
	ahead.isLeaving.Store(true)
	lapsed := behind.bucketShards.lapsedCopies(behind.option.Host)[string(first.option.Host)]
	silent := map[string]bool{}
	behind.takeOver(t.Context(), lapsed, true, silent)
	require.Equal(t, string(first.option.Host), owner())
	require.Equal(t, map[string]bool{string(ahead.option.Host): true}, silent, "it is not asked again in this round")
	ahead.isLeaving.Store(false)

	go behind.takeOverBuckets(behind.masterCtx)
	go ahead.takeOverBuckets(ahead.masterCtx)
	require.Eventually(t, func() bool { return owner() == string(ahead.option.Host) }, 10*time.Second, 20*time.Millisecond)
	master.mu.Lock()
	require.Equal(t, string(first.option.Host), master.home)
	require.ElementsMatch(t, []string{string(first.option.Host), string(behind.option.Host)}, master.copies)
	require.Equal(t, []string{string(behind.option.Host)}, master.upToDate)
	master.mu.Unlock()
	lapse()
	write(ahead, "after")
	want := bucketContents(t, ahead)
	require.Len(t, want, 4, "the files, and when the log began")
	require.Eventually(t, func() bool { return len(bucketContents(t, first)) == len(want) }, 20*time.Second, 20*time.Millisecond)
	require.Equal(t, want, bucketContents(t, first), "the former owner follows")

	// the last one that is left goes on without the others in the end
	for _, fs := range []*FilerServer{first, ahead} {
		fs.isLeaving.Store(true)
	}
	master.mu.Lock()
	master.owner, master.copies = string(ahead.option.Host), []string{string(first.option.Host), string(behind.option.Host)}
	master.upToDate = []string{string(first.option.Host), string(behind.option.Host)}
	master.version++
	master.mu.Unlock()
	lapse(string(ahead.option.Host))
	lapsed = behind.bucketShards.lapsedCopies(behind.option.Host)[string(ahead.option.Host)]
	behind.takeOver(t.Context(), lapsed, false, map[string]bool{})
	require.Equal(t, string(behind.option.Host), owner())
}

func TestCopyWithoutALeaseDoesNotAnswer(t *testing.T) {
	master := &shardMaster{leaseMs: 10_000}
	fs := newShardTestFilerOn(t, startFakeMasterServerForLeaderLookup(t, master), newLevelDB3Store(t))
	ask := func() error {
		_, err := fs.LookupBucketLogs(t.Context(), &filer_pb.LookupBucketLogsRequest{Buckets: []string{"b"}})
		return err
	}
	require.Equal(t, codes.Unavailable, status.Code(ask()), "it can not take over")
	require.NoError(t, fs.renewBucketLease(t.Context()))
	require.NoError(t, ask())
}

func TestOwnerComparesItselfWithItsCopies(t *testing.T) {
	master := &shardMaster{leaseMs: 60_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	filers := make([]*FilerServer, 3)
	for i := range filers {
		filers[i] = newShardTestFilerOn(t, address, newLevelDB3Store(t))
		filers[i].option.Host = pb.ServerAddress(strings.Replace(string(filers[i].option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
	}
	before, owner, copied := filers[0], filers[1], filers[2]
	create := func(ctx context.Context, fs *FilerServer, name string) error {
		return pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			_, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/buckets/b", SkipCheckParentDirectory: true, Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes()}})
			return err
		})
	}
	master.move(before.option.Host, copied.option.Host)
	for _, fs := range []*FilerServer{before, copied} {
		fs.startBucketLease(fs.masterCtx)
		go fs.keepBucketCopies(fs.masterCtx)
	}
	go copied.followBucketOwners(copied.masterCtx)
	require.NoError(t, create(t.Context(), before, "kept"))
	require.Eventually(t, func() bool { return master.isUpToDate(copied) }, 20*time.Second, 20*time.Millisecond)
	require.NoError(t, create(t.Context(), before, "answered"))
	require.Eventually(t, func() bool { return len(bucketContents(t, copied)) == len(bucketContents(t, before)) }, 5*time.Second, 20*time.Millisecond)

	// the owner starts again with an empty disk, while its copy does not answer
	copied.isLeaving.Store(true)
	master.mu.Lock()
	master.owner = string(owner.option.Host)
	master.version++
	master.mu.Unlock()
	require.NoError(t, copied.renewBucketLease(t.Context()))
	owner.startBucketLease(owner.masterCtx)
	go owner.keepBucketCopies(owner.masterCtx)
	require.True(t, owner.bucketShards.isStarting("b"))
	require.Nil(t, owner.ownedShardFor("b", copied.option.Host), "the copy must not start over")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	require.Error(t, create(ctx, owner, "too early"))
	shard, _, _ := owner.bucketShards.get("b")
	require.ErrorContains(t, owner.compareBucket(t.Context(), owner.bucketLogStore(), shard, nil, false), "its log is lost")
	require.True(t, owner.bucketShards.isStarting("b"))

	copied.isLeaving.Store(false)
	go owner.followBucketOwners(owner.masterCtx)
	require.NoError(t, create(t.Context(), owner, "after"), "waits for the owner that is ahead")
	master.mu.Lock()
	require.Equal(t, string(copied.option.Host), master.owner)
	require.Equal(t, string(owner.option.Host), master.home)
	master.mu.Unlock()
	want := bucketContents(t, copied)
	require.Len(t, want, 4, "three files, and when the log began")
	require.Eventually(t, func() bool { return master.isUpToDate(owner) }, 20*time.Second, 20*time.Millisecond)
	require.Equal(t, want, bucketContents(t, owner))
	require.False(t, owner.bucketShards.isStarting("b"))
}

func TestOwnerWithAllThatItsCopiesHaveGoesOn(t *testing.T) {
	master := &shardMaster{leaseMs: 60_000}
	fs := newShardTestFilerOn(t, startFakeMasterServerForLeaderLookup(t, master), newLevelDB3Store(t))
	copied := pb.ServerAddress("127.0.0.1:2.1")
	master.move(fs.option.Host, copied)
	master.mu.Lock()
	master.upToDate = []string{string(copied)}
	master.mu.Unlock()
	fs.startBucketLease(fs.masterCtx)
	shard, _, _ := fs.bucketShards.get("b")
	db, err := fs.bucketLogStore().BucketLog("b")
	require.NoError(t, err)
	require.NoError(t, fs.bucketLogStore().Write(t.Context(), db, [][]byte{[]byte("k")}, [][]byte{[]byte("v")}))
	last, err := db.LastLog()
	require.NoError(t, err)

	require.NoError(t, fs.compareBucket(t.Context(), fs.bucketLogStore(), shard, nil, true))
	require.True(t, fs.bucketShards.isStarting("b"), "the copy may still answer")
	answers := map[string]map[string]*filer_pb.BucketLogRecord{string(copied): {"b": toBucketLogRecord(last)}}
	require.NoError(t, fs.compareBucket(t.Context(), fs.bucketLogStore(), shard, answers, true))
	require.False(t, fs.bucketShards.isStarting("b"))

	require.True(t, fs.bucketShards.compareOwn(fs.option.Host))
	require.NoError(t, fs.compareBucket(t.Context(), fs.bucketLogStore(), shard, nil, false))
	require.False(t, fs.bucketShards.isStarting("b"), "a copy that is gone does not hold it up for ever")
}
