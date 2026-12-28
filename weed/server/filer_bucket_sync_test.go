package weed_server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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

func TestAnswerWaitsForCopies(t *testing.T) {
	first, second := pb.ServerAddress("127.0.0.1:2"), pb.ServerAddress("127.0.0.1:3")
	master := &shardMaster{leaseMs: 10_000}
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
		select {
		case err := <-done:
			t.Fatalf("answered too early: %v", err)
		case <-time.After(200 * time.Millisecond):
		}
	}
	requireDone := func(done chan error, limit time.Duration) {
		t.Helper()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(limit):
			t.Fatal("no answer")
		}
	}

	requireDone(create("none", "0"), time.Second)
	one := create("one")
	requireWaits(one)
	_, err := fs.LookupDirectoryEntry(t.Context(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/b", Name: "one"})
	require.NoError(t, err, "a read does not wait")
	reports(second)
	requireDone(one, time.Second)

	both := create("both", "2")
	requireWaits(both)
	reports(first)
	requireWaits(both)
	reports(second)
	requireDone(both, time.Second)
	more := create("more", "9")
	requireWaits(more)
	reports(first)
	reports(second)
	requireDone(more, time.Second)

	require.Equal(t, codes.InvalidArgument, status.Code(<-create("bad", "many")))
	_, err = fs.filer.FindEntry(t.Context(), "/buckets/b/bad")
	require.ErrorIs(t, err, filer_pb.ErrNotFound)

	fs.filer.FilerConf = filer.NewFilerConf()
	require.NoError(t, fs.filer.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/t", FilerCopies: proto.Uint32(0)}))
	requireDone(create("tmp"), time.Second)
	asked := create("tmp2", "1")
	requireWaits(asked)
	reports(first)
	requireDone(asked, time.Second)

	// neither copy follows any more: the master has to know before the answer
	go fs.keepBucketCopies(fs.masterCtx)
	c.mu.Lock()
	clear(c.streams)
	c.mu.Unlock()
	alone := create("alone")
	requireWaits(alone)
	requireDone(alone, 5*time.Second)
	require.True(t, master.isUpToDate())
}

func TestAnswerWaitsForCopiesOfAnOwnerThatHasJustStarted(t *testing.T) {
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
	go fs.keepBucketCopies(fs.masterCtx)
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
	select {
	case err := <-done:
		t.Fatalf("answered too early: %v", err)
	case <-time.After(3500 * time.Millisecond):
	}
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
	master := &shardMaster{leaseMs: 10_000}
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
	select {
	case err := <-done:
		t.Fatalf("answered too early: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	// the copy got the change, but followed again before it said so
	db, err := store.BucketLog("b")
	require.NoError(t, err)
	last, err := db.LastLog()
	require.NoError(t, err)
	c.report(s, &filer_pb.FollowBucketsRequest{Bucket: "b", Start: true, Last: toBucketLogRecord(last)})
	require.NoError(t, fs.sendBucketLog(store, s, "b", &sentBucketLogs{}))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(bucketCopiesInterval / 2):
		t.Fatal("not answered once the copy said that it has the change")
	}
}
