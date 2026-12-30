package weed_server

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// requireWaitsForCopies returns once a change to bucket b has found too few
// copies that have it: woken up, its request looks again and goes on waiting.
func requireWaitsForCopies(t *testing.T, c *bucketCopies, done chan error) {
	t.Helper()
	var waits []*copiedWait
	for len(waits) == 0 {
		select {
		case err := <-done:
			t.Fatalf("answered too early: %v", err)
		case <-time.After(time.Millisecond):
		}
		c.mu.Lock()
		waits = slices.Clone(c.bucket("b").waits)
		c.mu.Unlock()
	}
	// one may be left in the channel, and one be taken by a look from before
	for range 3 {
		select {
		case waits[0].progress <- struct{}{}:
		case err := <-done:
			t.Fatalf("answered too early: %v", err)
		}
	}
}

// requireWakes checks that a copy wakes up what waits for the last change.
func requireWakes(t *testing.T, c *bucketCopies, copies func()) {
	t.Helper()
	c.mu.Lock()
	b := c.bucket("b")
	wait := &copiedWait{position: b.last, progress: make(chan struct{}, 1)}
	b.waits = append(b.waits, wait)
	c.mu.Unlock()
	defer c.stopWaiting("b", wait)
	copies()
	require.Len(t, wait.progress, 1)
}

func TestAnswerWaitsForCopies(t *testing.T) {
	first, second := pb.ServerAddress("127.0.0.1:2"), pb.ServerAddress("127.0.0.1:3")
	master := &shardMaster{leaseMs: 60_000}
	fs := newShardTestFilerOn(t, startFakeMasterServerForLeaderLookup(t, master), newLevelDB3Store(t))
	master.move(fs.option.Host, first, second)
	fs.startBucketLease(fs.masterCtx)
	master.mu.Lock()
	master.upToDate = []string{string(first), string(second)}
	master.version++
	master.mu.Unlock()
	require.NoError(t, fs.renewBucketLease(t.Context()))
	c := &fs.bucketCopies
	streams := map[pb.ServerAddress]*followStream{}
	for _, copied := range []pb.ServerAddress{first, second} {
		streams[copied] = &followStream{filer: copied, wake: make(chan struct{}, 1), sent: map[string]sentLog{"b": {}}, pending: map[string]bool{}}
	}
	c.mu.Lock()
	c.streams = map[*followStream]struct{}{streams[first]: {}, streams[second]: {}}
	c.mu.Unlock()
	reports := func(copied pb.ServerAddress) {
		db, err := fs.bucketLogStore().BucketLog("b")
		require.NoError(t, err)
		last, err := db.LastLog()
		require.NoError(t, err)
		c.report(streams[copied], &filer_pb.FollowBucketsRequest{Bucket: "b", Last: toBucketLogRecord(last)})
	}
	create := func(name string, copies ...string) chan error {
		ctx, done := t.Context(), make(chan error, 1)
		for _, count := range copies {
			ctx = metadata.AppendToOutgoingContext(ctx, filer_pb.FilerCopiesKey, count)
		}
		go func() {
			done <- pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
				_, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/buckets/b", Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes()}})
				return err
			})
		}()
		return done
	}
	requireWaits := func(done chan error) {
		t.Helper()
		requireWaitsForCopies(t, c, done)
	}
	requireDone := func(done chan error) {
		t.Helper()
		require.NoError(t, <-done)
	}

	requireDone(create("none", "0"))
	one := create("one")
	requireWaits(one)
	_, err := fs.LookupDirectoryEntry(t.Context(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/b", Name: "one"})
	require.NoError(t, err, "a read does not wait")
	requireWakes(t, c, func() { reports(second) })
	requireDone(one)

	both := create("both", "2")
	requireWaits(both)
	reports(first)
	requireWaits(both)
	reports(second)
	requireDone(both)
	more := create("more", "9")
	requireWaits(more)
	reports(first)
	reports(second)
	requireDone(more)

	require.Equal(t, codes.InvalidArgument, status.Code(<-create("bad", "many")))
	_, err = fs.filer.FindEntry(t.Context(), "/buckets/b/bad")
	require.ErrorIs(t, err, filer_pb.ErrNotFound)

	fs.filer.FilerConf = filer.NewFilerConf()
	require.NoError(t, fs.filer.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/t", FilerCopies: proto.Uint32(0)}))
	requireDone(create("tmp"))
	asked := create("tmp2", "1")
	requireWaits(asked)
	reports(first)
	requireDone(asked)

	// neither copy follows any more: the master has to know before the answer
	c.mu.Lock()
	clear(c.streams)
	c.mu.Unlock()
	alone := create("alone")
	requireWaits(alone)
	go fs.keepBucketCopies(fs.masterCtx)
	requireDone(alone)
	require.True(t, master.isUpToDate())
}

func TestAnswerWaitsForCopiesOfAnOwnerThatHasJustStarted(t *testing.T) {
	require.Greater(t, bucketCopyFirstWait, bucketFollowRetryWait, "a copy has to have the time to follow again")
	copied := pb.ServerAddress("127.0.0.1:2")
	master := &shardMaster{leaseMs: 60_000}
	fs := newShardTestFilerOn(t, startFakeMasterServerForLeaderLookup(t, master), newLevelDB3Store(t))
	master.move(fs.option.Host, copied)
	fs.startBucketLease(fs.masterCtx)
	master.mu.Lock()
	master.upToDate = []string{string(copied)}
	master.version++
	master.mu.Unlock()
	require.NoError(t, fs.renewBucketLease(t.Context()))
	named := func() []string {
		master.mu.Lock()
		defer master.mu.Unlock()
		return master.upToDate
	}
	c, done := &fs.bucketCopies, make(chan error, 1)
	go func() {
		done <- pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			_, err := client.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/b", Entry: &filer_pb.Entry{Name: "x", Attributes: raceFileAttributes()}})
			return err
		})
	}()
	requireWaitsForCopies(t, c, done)
	c.mu.Lock()
	state := c.bucket("b").of(copied)
	require.False(t, state.caughtUpAt.IsZero())
	state.caughtUpAt = state.caughtUpAt.Add(time.Hour) // however slow this test is
	c.mu.Unlock()
	shard, _, _ := fs.bucketShards.get("b")
	c.giveUpCopies("b", shard, 1)
	require.NoError(t, fs.updateUpToDate(t.Context(), "b"))
	requireWaitsForCopies(t, c, done)
	require.Equal(t, []string{string(copied)}, named())
	s := &followStream{filer: copied, wake: make(chan struct{}, 1), sent: map[string]sentLog{"b": {}}, pending: map[string]bool{}}
	c.mu.Lock()
	c.streams = map[*followStream]struct{}{s: {}}
	last := c.bucket("b").last
	c.mu.Unlock()
	c.report(s, &filer_pb.FollowBucketsRequest{Bucket: "b", Last: &filer_pb.BucketLogRecord{Position: last}})
	require.NoError(t, <-done)
	require.Equal(t, []string{string(copied)}, named())
}

func TestAnswerWaitsForTheLeaseToBeRenewed(t *testing.T) {
	copied := pb.ServerAddress("127.0.0.1:2")
	for name, tc := range map[string]struct {
		next   func(master *shardMaster)
		limit  time.Duration
		failed string
	}{
		"renewed": {limit: time.Hour},
		"another owner": {limit: time.Hour, failed: "got another owner", next: func(master *shardMaster) {
			master.term, master.owner, master.upToDate = 9, "127.0.0.1:3", []string{"127.0.0.1:4"}
		}},
		"another owner without copies": {limit: time.Hour, failed: "got another owner", next: func(master *shardMaster) {
			master.term, master.owner, master.upToDate = 9, string(copied), nil
		}},
		"back from another owner": {limit: time.Hour, failed: "got another owner", next: func(master *shardMaster) {
			master.term, master.upToDate = 9, nil
		}},
		"no master": {failed: "ran out"},
	} {
		t.Run(name, func(t *testing.T) {
			limit := notWriteOwnerRetryLimit
			notWriteOwnerRetryLimit = cmp.Or(tc.limit, 500*time.Millisecond)
			t.Cleanup(func() { notWriteOwnerRetryLimit = limit })
			master := &shardMaster{leaseMs: 60_000, term: 1, upToDate: []string{string(copied)}, copies: []string{string(copied)}}
			fs := newShardTestFilerOn(t, startFakeMasterServerForLeaderLookup(t, master), newLevelDB3Store(t))
			master.set(5, fs.option.Host, 60_000)
			require.NoError(t, fs.renewBucketLease(t.Context()))
			c, done := &fs.bucketCopies, make(chan error, 1)
			s := &followStream{filer: copied, wake: make(chan struct{}, 1), sent: map[string]sentLog{"b": {}}, pending: map[string]bool{}}
			c.mu.Lock()
			c.streams = map[*followStream]struct{}{s: {}}
			c.mu.Unlock()
			require.NoError(t, fs.filer.Store.InsertEntry(t.Context(), &filer.Entry{FullPath: "/buckets/b/x"}))

			// it runs out after the change was made, and before the answer
			fs.bucketShards.mu.Lock()
			fs.bucketShards.leaseEnd = time.Now()
			fs.bucketShards.mu.Unlock()
			go func() { done <- fs.awaitCopied(t.Context(), "/buckets/b/x") }()
			if tc.limit == 0 {
				require.ErrorContains(t, <-done, tc.failed)
				return
			}
			requireWaitsForCopies(t, c, done)

			if tc.next != nil {
				master.mu.Lock()
				tc.next(master)
				master.version++
				master.mu.Unlock()
			}
			require.NoError(t, fs.renewBucketLease(t.Context()))
			if tc.failed != "" {
				require.ErrorContains(t, <-done, tc.failed)
				return
			}
			requireWaitsForCopies(t, c, done)
			c.mu.Lock()
			last := c.bucket("b").last
			c.mu.Unlock()
			c.report(s, &filer_pb.FollowBucketsRequest{Bucket: "b", Last: &filer_pb.BucketLogRecord{Position: last}})
			require.NoError(t, <-done)
		})
	}
}

func TestAnswerIsAnErrorWhileNoCopyHasTheChange(t *testing.T) {
	serve := func(await error, handler http.HandlerFunc) *httptest.ResponseRecorder {
		recorder, r := httptest.NewRecorder(), httptest.NewRequest(http.MethodPut, "/buckets/b/x", nil)
		w := &copiedWriter{ResponseWriter: recorder, r: r, await: func() error { return await }}
		handler(w, r)
		return recorder
	}
	created := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "2")
		w.Header().Set("Etag", "e")
		w.WriteHeader(http.StatusCreated)
		n, err := w.Write([]byte("ok"))
		require.NoError(t, err)
		require.Equal(t, 2, n)
	}
	answer := serve(nil, created)
	require.Equal(t, http.StatusCreated, answer.Code)
	require.Equal(t, "ok", answer.Body.String())
	answer = serve(context.DeadlineExceeded, created)
	require.Equal(t, http.StatusServiceUnavailable, answer.Code)
	require.NotContains(t, answer.Body.String(), "ok")
	require.Empty(t, answer.Header().Get("Etag"))
	answer = serve(errors.New("not asked"), func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) })
	require.Equal(t, http.StatusNotFound, answer.Code, "a refusal changed nothing")
}

func TestAnswerOnceACopyStartsAgainWithTheChange(t *testing.T) {
	copied := pb.ServerAddress("127.0.0.1:2")
	master := &shardMaster{leaseMs: 60_000}
	fs := newShardTestFilerOn(t, startFakeMasterServerForLeaderLookup(t, master), newLevelDB3Store(t))
	master.move(fs.option.Host, copied)
	fs.startBucketLease(fs.masterCtx)
	master.mu.Lock()
	master.upToDate = []string{string(copied)}
	master.version++
	master.mu.Unlock()
	require.NoError(t, fs.renewBucketLease(t.Context()))
	c, store := &fs.bucketCopies, fs.bucketLogStore()
	s := &followStream{filer: copied, wake: make(chan struct{}, 1), sent: map[string]sentLog{}, pending: map[string]bool{}}
	c.mu.Lock()
	c.streams = map[*followStream]struct{}{s: {}}
	c.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		done <- pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			_, err := client.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/b", Entry: &filer_pb.Entry{Name: "x", Attributes: raceFileAttributes()}})
			return err
		})
	}()
	requireWaitsForCopies(t, c, done)

	// the copy got the change, but followed again before it said so
	db, err := store.BucketLog("b")
	require.NoError(t, err)
	last, err := db.LastLog()
	require.NoError(t, err)
	c.report(s, &filer_pb.FollowBucketsRequest{Bucket: "b", Start: true, Last: toBucketLogRecord(last)})
	requireWakes(t, c, func() { require.NoError(t, fs.sendBucketLog(store, s, "b", &sentBucketLogs{})) })
	require.NoError(t, <-done)
}
