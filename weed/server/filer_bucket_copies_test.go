package weed_server

import (
	"context"
	"crypto/rand"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (m *shardMaster) move(owner pb.ServerAddress, copies ...pb.ServerAddress) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.version++
	m.term = m.version
	m.owner, m.copies, m.upToDate = string(owner), nil, nil
	for _, copied := range copies {
		m.copies = append(m.copies, string(copied))
	}
}

func (m *shardMaster) isUpToDate(filers ...*FilerServer) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.upToDate) == len(filers) && !slices.ContainsFunc(filers, func(fs *FilerServer) bool { return !hasFiler(m.upToDate, fs.option.Host) })
}

func bucketContents(t *testing.T, fs *FilerServer) map[string]string {
	t.Helper()
	db, err := fs.bucketLogStore().BucketLog("b")
	require.NoError(t, err)
	iter := db.NewIterator(nil, nil)
	defer iter.Release()
	all := map[string]string{}
	for iter.Next() {
		if !strings.HasPrefix(string(iter.Key()), "\x00log") {
			all[string(iter.Key())] = string(iter.Value())
		}
	}
	require.NoError(t, iter.Error())
	return all
}

func TestCopiesFollowTheOwnerOfABucket(t *testing.T) {
	master := &shardMaster{leaseMs: 10_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var filers []*FilerServer
	for i := range 3 {
		fs := newShardTestFilerOn(t, address, newLevelDB3Store(t))
		fs.option.Host = pb.ServerAddress(strings.Replace(string(fs.option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
		filers = append(filers, fs)
	}
	write := func(fs *FilerServer, name string) {
		t.Helper()
		_, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/buckets/b", Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes()}})
		require.NoError(t, err)
	}
	requireSame := func(owner *FilerServer, copies ...*FilerServer) {
		t.Helper()
		require.Eventually(t, func() bool { return master.isUpToDate(copies...) }, 20*time.Second, 20*time.Millisecond)
		want := bucketContents(t, owner)
		for _, copied := range copies {
			require.Eventually(t, func() bool { return len(bucketContents(t, copied)) == len(want) }, 5*time.Second, 20*time.Millisecond)
			require.Equal(t, want, bucketContents(t, copied))
		}
	}
	for i := range 2000 {
		write(filers[0], fmt.Sprint("before", i))
	}
	write(filers[1], "stale")

	master.move(filers[0].option.Host, filers[1].option.Host, filers[2].option.Host)
	for _, fs := range filers {
		fs.startBucketLease(fs.masterCtx)
		go fs.followBucketOwners(fs.masterCtx)
		go fs.keepBucketCopies(fs.masterCtx)
	}
	var writing sync.WaitGroup
	for w := range 4 {
		writing.Add(1)
		go func() {
			defer writing.Done()
			for i := range 500 {
				write(filers[0], fmt.Sprintf("while%d.%d", w, i))
				time.Sleep(time.Millisecond)
			}
		}()
	}
	writing.Wait()
	requireSame(filers[0], filers[1:]...)
	require.Len(t, bucketContents(t, filers[2]), 4001, "the files, and when the log began")
	_, err := filers[0].DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/buckets/b", Name: "while0.0"})
	require.NoError(t, err)
	requireSame(filers[0], filers[1:]...)

	// another filer goes on, and the former owner follows it
	master.move(filers[1].option.Host, filers[0].option.Host, filers[2].option.Host)
	for _, fs := range filers {
		require.NoError(t, fs.renewBucketLease(ctx))
	}
	write(filers[1], "after")
	created := &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "while0.0", Attributes: raceFileAttributes()}, NewParentPath: "/buckets/b"}
	for _, fs := range filers { // an event of the former owner comes late
		require.NoError(t, fs.filer.Replay(&filer_pb.SubscribeMetadataResponse{Directory: "/buckets/b", EventNotification: created, TsNs: time.Now().Add(-time.Second).UnixNano()}))
		_, err := fs.filer.Store.FindEntry(ctx, "/buckets/b/while0.0")
		require.ErrorIs(t, err, filer_pb.ErrNotFound)
	}
	requireSame(filers[1], filers[0], filers[2])

	// a bucket that was deleted and made again is not mixed up with the old one
	require.NoError(t, filers[1].filer.Store.DeleteFolderChildren(ctx, util.FullPath("/buckets/b")))
	write(filers[1], "again")
	requireSame(filers[1], filers[0], filers[2])
	require.Len(t, bucketContents(t, filers[0]), 2)
}

type sentBucketLogs struct {
	filer_pb.SeaweedFiler_FollowBucketsServer
	sent []*filer_pb.FollowBucketsResponse
}

func (s *sentBucketLogs) Send(resp *filer_pb.FollowBucketsResponse) error {
	s.sent = append(s.sent, resp)
	return nil
}

func TestCopyIsBehindAfterTheOwnerStartsAgain(t *testing.T) {
	master := &shardMaster{leaseMs: 10_000}
	fs := newShardTestFilerOn(t, startFakeMasterServerForLeaderLookup(t, master), newLevelDB3Store(t))
	copied := pb.ServerAddress("copy:1.2")
	master.move(fs.option.Host, copied)
	require.NoError(t, fs.renewBucketLease(t.Context()))
	store := fs.bucketLogStore()
	db, err := store.BucketLog("b")
	require.NoError(t, err)
	var has leveldb_handle.LogRecord
	for i := range 40 {
		_, err := fs.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/b", Entry: &filer_pb.Entry{
			Name: fmt.Sprint(i), Attributes: raceFileAttributes(), Content: []byte(rand.Text() + strings.Repeat("x", 100_000))}})
		require.NoError(t, err)
		if i == 0 {
			has, err = db.LastLog()
			require.NoError(t, err)
		}
	}

	c := &fs.bucketCopies
	c.buckets = nil
	s, stream := &followStream{filer: copied, wake: make(chan struct{}, 1), sent: map[string]sentLog{}, pending: map[string]bool{}}, &sentBucketLogs{}
	c.report(s, &filer_pb.FollowBucketsRequest{Bucket: "b", Start: true, Last: toBucketLogRecord(has)})
	require.NoError(t, fs.sendBucketLog(store, s, "b", stream))
	require.False(t, c.bucket("b").isUpToDate(copied, false), "it said that it is behind")
	for len(stream.sent) < 100 && s.pending["b"] {
		sent := stream.sent[len(stream.sent)-1].Records
		c.report(s, &filer_pb.FollowBucketsRequest{Bucket: "b", Last: sent[len(sent)-1]})
		require.False(t, c.bucket("b").isUpToDate(copied, false), "there is more")
		s.pending = map[string]bool{}
		require.NoError(t, fs.sendBucketLog(store, s, "b", stream))
	}
	require.Greater(t, len(stream.sent), 2)
	sent := stream.sent[len(stream.sent)-1].Records
	c.report(s, &filer_pb.FollowBucketsRequest{Bucket: "b", Last: sent[len(sent)-1]})
	require.True(t, c.bucket("b").isUpToDate(copied, false))
}

func TestChunksAreDeletedOnceTheCopiesKnow(t *testing.T) {
	master := &shardMaster{leaseMs: 10_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	var filers []*FilerServer
	for i := range 3 {
		fs := newShardTestFilerOn(t, address, newLevelDB3Store(t))
		fs.option.Host = pb.ServerAddress(strings.Replace(string(fs.option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
		fs.filer.HoldDeletions = fs.holdDeletions
		filers = append(filers, fs)
	}
	owner, next, third := filers[0], filers[1], filers[2]
	write := func(fs *FilerServer, name string, fileIds ...string) {
		t.Helper()
		entry := &filer_pb.Entry{Name: name, Attributes: raceFileAttributes()}
		for i, fileId := range fileIds {
			entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fileId, Offset: int64(i), Size: 1, ModifiedTsNs: time.Now().UnixNano()})
		}
		_, err := fs.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/b", Entry: entry})
		require.NoError(t, err)
	}
	all := map[string]bool{}
	deleted := func(fs *FilerServer, fileId string) bool {
		fs.filer.FileIdDeletionQueue.Consume(func(fileIds []string) {
			for _, id := range fileIds {
				all[string(fs.option.Host)+id] = true
			}
		})
		return all[string(fs.option.Host)+fileId]
	}
	requireDeleted := func(fs *FilerServer, fileId string) {
		t.Helper()
		require.Eventually(t, func() bool { return deleted(fs, fileId) }, 20*time.Second, 20*time.Millisecond, fileId)
	}

	write(owner, "f", "1,0100000001")
	write(owner, "f", "1,0200000002")
	requireDeleted(owner, "1,0100000001") // a bucket without copies

	master.move(owner.option.Host, next.option.Host, third.option.Host)
	stop := make([]context.CancelFunc, 3)
	for i, fs := range filers {
		fs.startBucketLease(fs.masterCtx)
		var following context.Context
		following, stop[i] = context.WithCancel(fs.masterCtx)
		go fs.followBucketOwners(following)
		go fs.keepBucketCopies(fs.masterCtx)
		go fs.keepBucketDeletions(fs.masterCtx)
	}
	require.Eventually(t, func() bool { return master.isUpToDate(next, third) }, 20*time.Second, 20*time.Millisecond)
	write(owner, "f", "1,0300000003")
	requireDeleted(owner, "1,0200000002")

	// one copy no longer hears of the changes, and may take over all the same
	stop[1]()
	time.Sleep(100 * time.Millisecond)
	write(owner, "f", "1,0400000004")
	time.Sleep(3 * time.Second)
	require.True(t, master.isUpToDate(next, third))
	require.False(t, deleted(owner, "1,0300000003"))
	master.move(next.option.Host, owner.option.Host, third.option.Host)
	for _, fs := range filers {
		require.NoError(t, fs.renewBucketLease(t.Context()))
	}
	entry, err := next.filer.Store.FindEntry(t.Context(), "/buckets/b/f")
	require.NoError(t, err)
	require.Equal(t, "1,0300000003", entry.GetChunks()[0].GetFileIdString())
	require.True(t, owner.holdDeletions("b", false, []string{"1,0300000003"}), "of a write that was under way")
	require.Eventually(t, func() bool { return master.isUpToDate(owner, third) }, 20*time.Second, 20*time.Millisecond)
	require.False(t, deleted(owner, "1,0300000003"))

	// the next owner deletes what the last one stored
	db, err := third.bucketLogStore().BucketLog("b")
	require.NoError(t, err)
	stop[0]()
	time.Sleep(100 * time.Millisecond)
	write(next, "f", "1,0500000005")
	require.Eventually(t, func() bool {
		rows := 0
		require.NoError(t, db.EachDeletions(func(_ uint64, value []byte) {
			if slices.Contains(toHeldFileIds(0, value).fileIds, "1,0300000003") {
				rows++
			}
		}))
		return rows == 1
	}, 5*time.Second, 20*time.Millisecond)
	require.False(t, deleted(next, "1,0300000003"))
	master.move(third.option.Host) // it has no copies, but the file ids that it got
	for _, fs := range filers {
		require.NoError(t, fs.renewBucketLease(t.Context()))
	}
	requireDeleted(third, "1,0300000003")
	require.Eventually(t, func() bool {
		rows := 0
		require.NoError(t, db.EachDeletions(func(uint64, []byte) { rows++ }))
		return rows == 0
	}, 5*time.Second, 20*time.Millisecond)
	require.False(t, deleted(owner, "1,0300000003"))
	require.False(t, deleted(third, "1,0500000005"))
}

func TestCopyThatFallsBehind(t *testing.T) {
	a, b := pb.ServerAddress("a:1.2"), pb.ServerAddress("b:1.2")
	c := &bucketCopies{}
	c.onRecord("x", 10)
	bucket := c.bucket("x")
	require.True(t, bucket.isUpToDate(a, true), "it has time to come back")
	require.False(t, bucket.isUpToDate(a, false))
	bucket.of(a).caughtUpAt = time.Now().Add(-time.Hour)
	require.False(t, bucket.isUpToDate(a, true))

	bucket.of(b).reached = 10
	bucket.of(b).caughtUpAt = time.Now().Add(-time.Hour)
	require.True(t, bucket.isUpToDate(b, true), "nothing was written since")
	c.onRecord("x", 11)
	require.True(t, bucket.isUpToDate(b, true), "it had everything until now")
	bucket.of(b).caughtUpAt = time.Now().Add(-time.Hour)
	c.onRecord("x", 12)
	require.False(t, bucket.isUpToDate(b, true), "more writes do not give it more time")
}
