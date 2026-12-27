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
