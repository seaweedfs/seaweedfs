package weed_server

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

type shardMaster struct {
	remoteCacheMaster
	mu      sync.Mutex
	version uint64
	owner   string
	leaseMs int64
	refuse  bool
	down    bool
	hangs   atomic.Bool

	term             uint64
	copies, upToDate []string
	home             string
	lapsed           []string
	filers           []string
}

func (m *shardMaster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	resp := &master_pb.ListClusterNodesResponse{}
	for _, address := range m.filers {
		resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: address})
	}
	return resp, nil
}

func (m *shardMaster) LeaseBucketShards(ctx context.Context, req *master_pb.LeaseBucketShardsRequest) (*master_pb.LeaseBucketShardsResponse, error) {
	if m.hangs.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.down {
		return nil, status.Error(codes.Unavailable, "down")
	}
	if m.refuse {
		return nil, status.Error(codes.PermissionDenied, "not on the whitelist")
	}
	resp := &master_pb.LeaseBucketShardsResponse{LeaseMs: m.leaseMs, TableVersion: m.version, LapsedOwners: m.lapsed}
	if m.owner != "" {
		resp.Shards = []*master_pb.BucketShard{{Bucket: "b", Version: m.version, Term: m.term, Owner: m.owner, Copies: m.copies, UpToDate: m.upToDate, Home: m.home}}
	}
	return resp, nil
}

func (m *shardMaster) set(version uint64, owner pb.ServerAddress, leaseMs int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.version, m.owner, m.leaseMs = version, string(owner), leaseMs
}

func (m *shardMaster) UpdateBucketShard(_ context.Context, req *master_pb.UpdateBucketShardRequest) (*master_pb.UpdateBucketShardResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	isConflict := req.Shard.Version != m.version
	if !isConflict {
		m.version++
		if req.Shard.Owner != m.owner {
			m.term = m.version
		}
		m.owner, m.copies, m.upToDate, m.home = req.Shard.Owner, req.Shard.Copies, req.Shard.UpToDate, req.Shard.Home
	}
	return &master_pb.UpdateBucketShardResponse{Conflict: isConflict, Shard: &master_pb.BucketShard{Bucket: "b", Version: m.version, Term: m.term, Owner: m.owner, Copies: m.copies, UpToDate: m.upToDate, Home: m.home}}, nil
}

func newShardTestFiler(t *testing.T, master pb.ServerAddress) *FilerServer {
	return newShardTestFilerOn(t, master, newRenameTestStore())
}

func newShardTestFilerOn(t *testing.T, master pb.ServerAddress, store filer.FilerStore) *FilerServer {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	fs := &FilerServer{filer: newRenameTestFiler(t, store), grpcDialOption: dialOption, entryLockTable: util.NewLockTable[util.FullPath]()}
	fs.filer.DirBucketsPath = "/buckets"
	fs.filer.MasterClient = wdclient.NewMasterClient(dialOption, "", cluster.FilerType, "", "", "",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": master}))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	fs.masterCtx, fs.masterCancel = ctx, cancel
	go fs.filer.MasterClient.KeepConnectedToMaster(ctx)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	fs.option = &FilerOption{Masters: pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": master}), Host: pb.NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port)}
	server := grpc.NewServer(fs.GrpcBucketServerOptions()...)
	filer_pb.RegisterSeaweedFilerServer(server, fs)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return fs
}

func TestRequestsFollowTheOwnerOfABucket(t *testing.T) {
	master := &shardMaster{leaseMs: 10_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	a, b := newShardTestFiler(t, address), newShardTestFiler(t, address)
	b.option.Host = pb.ServerAddress(strings.Replace(string(b.option.Host), ":1.", ":2.", 1))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var servedBy func(fs *FilerServer, ctx context.Context) (by *FilerServer, err error)
	servedBy = func(fs *FilerServer, ctx context.Context) (by *FilerServer, err error) {
		err = fs.atBucketOwner(ctx, "/buckets/b/f", func() error { by = fs; return nil }, func(ctx context.Context, owner pb.ServerAddress) (err error) {
			for _, other := range []*FilerServer{a, b} {
				if other.option.Host == owner {
					md, _ := metadata.FromOutgoingContext(ctx)
					// a server's context has no outgoing metadata
					ctx = metadata.NewOutgoingContext(ctx, nil)
					by, err = servedBy(other, metadata.NewIncomingContext(ctx, md))
					return err
				}
			}
			t.Errorf("sent to %s", owner)
			return nil
		})
		return by, err
	}
	for _, fs := range []*FilerServer{a, b} {
		require.NoError(t, fs.renewBucketLease(ctx))
		by, err := servedBy(fs, ctx)
		require.NoError(t, err)
		require.Same(t, fs, by, "a bucket without an owner")
	}

	// b is not told that it owns the bucket until the first request arrives
	master.set(5, b.option.Host, 10_000)
	require.NoError(t, a.renewBucketLease(ctx))
	by, err := servedBy(a, ctx)
	require.NoError(t, err)
	require.Same(t, b, by)

	// b knows of the next owner, a still sends the request to b, which sends it on
	master.set(6, a.option.Host, 10_000)
	require.NoError(t, b.renewBucketLease(ctx))
	by, err = servedBy(a, ctx)
	require.NoError(t, err)
	require.Same(t, a, by)

	// an owner whose lease ran out waits for a new one
	master.set(6, a.option.Host, 0)
	a.bucketShards.mu.Lock()
	a.bucketShards.leaseEnd = time.Now()
	a.bucketShards.mu.Unlock()
	short, cancelShort := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelShort()
	by, err = servedBy(a, short)
	require.Error(t, err)
	require.Nil(t, by)
	time.AfterFunc(200*time.Millisecond, func() { master.set(6, a.option.Host, 10_000) })
	by, err = servedBy(b, ctx)
	require.NoError(t, err)
	require.Same(t, a, by)

	master.set(7, "", 10_000)
	require.NoError(t, a.renewBucketLease(ctx))
	by, err = servedBy(b, ctx)
	require.NoError(t, err)
	require.Same(t, b, by, "the bucket has no owner any more")
}

func TestRequestsAreNotSentAfterTheRetryLimit(t *testing.T) {
	limit := notWriteOwnerRetryLimit
	notWriteOwnerRetryLimit = 500 * time.Millisecond
	t.Cleanup(func() { notWriteOwnerRetryLimit = limit })
	master := &shardMaster{leaseMs: 10_000}
	fs := newShardTestFiler(t, startFakeMasterServerForLeaderLookup(t, master))
	master.set(5, "127.0.0.1:2.2", 10_000)
	require.NoError(t, fs.renewBucketLease(context.Background()))
	master.hangs.Store(true)

	start, sent := time.Now(), 0
	err := fs.atBucketOwner(context.Background(), "/buckets/b/f", func() error { return nil }, func(context.Context, pb.ServerAddress) error {
		sent++
		require.Less(t, time.Since(start), notWriteOwnerRetryLimit)
		return errNotSent
	})
	require.ErrorIs(t, err, errNotSent)
	require.NotZero(t, sent)
	require.Less(t, time.Since(start), bucketLeaseRenewTimeout/2)
}

func TestNoBucketIsServedWhileTheMasterRefuses(t *testing.T) {
	fs := newShardTestFiler(t, "127.0.0.1:1")
	served := func(path util.FullPath) error {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		return fs.atBucketOwner(ctx, path, func() error { return nil }, nil)
	}
	require.NoError(t, served("/buckets/b/f"))
	fs.bucketShards.refuse(true)
	require.Error(t, served("/buckets/b/f"), "also after renewals that reach no master")
	require.NoError(t, served("/etc/f"))
	fs.bucketShards.refuse(false)
	require.NoError(t, served("/buckets/b/f"))
}

func TestRequestPath(t *testing.T) {
	fs := &FilerServer{filer: newRenameTestFiler(t, newRenameTestStore())}
	fs.filer.DirBucketsPath = "/buckets"
	lookup := func(dir string) *filer_pb.LookupDirectoryEntryRequest {
		return &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: "f"}
	}
	for want, requests := range map[string][]any{
		"b": {
			lookup("/buckets/b"),
			&filer_pb.LookupDirectoryEntriesRequest{Requests: []*filer_pb.LookupDirectoryEntryRequest{lookup("/buckets/b/x"), lookup("/buckets/b/y")}},
			&filer_pb.ListEntriesRequest{Directory: "/buckets/b"},
			&filer_pb.ListEntriesRecursiveRequest{Directory: "/buckets/b/"},
			&filer_pb.TraverseBfsMetadataRequest{Directory: "/buckets/b"},
			&filer_pb.CreateEntryRequest{Directory: "/buckets", Entry: &filer_pb.Entry{Name: "b"}},
			&filer_pb.UpdateEntryRequest{Directory: "/buckets/b", Entry: &filer_pb.Entry{Name: "f"}},
			&filer_pb.TouchAccessTimeRequest{Directory: "/buckets/b", Name: "f"},
			&filer_pb.AppendToEntryRequest{Directory: "/buckets/b", EntryName: "f"},
			&filer_pb.DeleteEntryRequest{Directory: "/buckets", Name: "b"},
			&filer_pb.ObjectTransactionRequest{LockKey: "/buckets/b/f"},
			&filer_pb.ObjectTransactionBatchRequest{Transactions: []*filer_pb.ObjectTransactionRequest{{LockKey: "/buckets/b/f"}, {LockKey: "/buckets/b/g"}}},
			&filer_pb.AtomicRenameEntryRequest{OldDirectory: "/buckets/b", OldName: "f"},
			&filer_pb.StreamRenameEntryRequest{OldDirectory: "/buckets/b", OldName: "f"},
			&filer_pb.LinkEntryRequest{OldDirectory: "/buckets/b", OldName: "f", NewDirectory: "/buckets/b/d", NewName: "g"},
			&filer_pb.IndexInodesRequest{Items: []*filer_pb.IndexInodesRequest_Item{{Directory: "/buckets", Name: "b"}, {Directory: "/buckets/b", Name: "f"}}},
			&filer_pb.LookupInodeRequest{Inode: 7, Under: "/buckets/b"},
			&filer_pb.CacheRemoteObjectToLocalClusterRequest{Directory: "/buckets/b", Name: "f"},
			&filer_pb.KvPutRequest{Key: []byte("k"), Directory: "/buckets/b"},
			&filer_pb.KvGetRequest{Key: []byte("k"), Directory: "/buckets/b/dir"},
		},
		"": {
			lookup("/"),
			lookup("/bucketsy/b"),
			&filer_pb.LookupDirectoryEntriesRequest{Requests: []*filer_pb.LookupDirectoryEntryRequest{lookup("/buckets/b"), lookup("/buckets/c")}},
			&filer_pb.ListEntriesRequest{Directory: "/buckets"},
			&filer_pb.IndexInodesRequest{Items: []*filer_pb.IndexInodesRequest_Item{{Directory: "/buckets/b", Name: "f"}, {Directory: "/buckets/c", Name: "f"}}},
			&filer_pb.LookupInodeRequest{Inode: 7, Under: "/buckets"},
			&filer_pb.CreateEntryRequest{Directory: "/x"},
			&filer_pb.AssignVolumeRequest{Path: "/buckets/b/f"},
			&filer_pb.KvGetRequest{Key: []byte("k")},
			&filer_pb.KvPutRequest{Key: []byte("k"), Directory: "/"},
		},
	} {
		for _, request := range requests {
			require.Equal(t, want, fs.filer.DetectBucket(fs.requestPath(request)), "%T %v", request, request)
		}
	}
}

func TestResponsesOfForwardedCalls(t *testing.T) {
	for _, method := range filer_pb.SeaweedFiler_ServiceDesc.Methods {
		_, err := newResponse("/filer_pb.SeaweedFiler/" + method.MethodName)
		require.NoError(t, err, method.MethodName)
	}
}

func TestProxyKeepsTheOwnersHeaders(t *testing.T) {
	owner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "7", r.Header.Get(bucketShardVersionKey))
		require.Equal(t, "/buckets/b/a%2Fb c?x=y", strings.ReplaceAll(r.URL.RequestURI(), "%20", " "))
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.WriteHeader(http.StatusTeapot)
	}))
	defer owner.Close()
	recorder := httptest.NewRecorder()
	recorder.Header().Set("Access-Control-Allow-Origin", "*")
	err := (&FilerServer{}).proxyToFiler(recorder, httptest.NewRequest(http.MethodGet, "/buckets/b/a%2Fb%20c?x=y", nil),
		pb.ServerAddress(strings.TrimPrefix(owner.URL, "http://")), "7")
	require.NoError(t, err)
	require.Equal(t, http.StatusTeapot, recorder.Code)
	require.Equal(t, []string{"*"}, recorder.Header().Values("Access-Control-Allow-Origin"))
}

// movingContext calls move once atBucketOwner has read the owner of the bucket.
type movingContext struct {
	context.Context
	move func()
}

func (c movingContext) Value(key any) any {
	if key == (filerCopiesKey{}) {
		c.move()
	}
	return c.Context.Value(key)
}

func TestUploadWhileItsBucketMoves(t *testing.T) {
	var stored []byte
	next := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stored, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusCreated)
	}))
	defer next.Close()
	master := &shardMaster{leaseMs: 10_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	fs, before := newShardTestFiler(t, address), newShardTestFiler(t, address)
	previous := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		before.proxyToBucketOwner(w, r, func(http.ResponseWriter, *http.Request) { t.Error("served by the previous owner") })
	}))
	defer previous.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	master.set(1, pb.ServerAddress(strings.TrimPrefix(previous.URL, "http://")), 10_000)
	require.NoError(t, fs.renewBucketLease(ctx))
	move := sync.OnceFunc(func() {
		master.set(2, pb.ServerAddress(strings.TrimPrefix(next.URL, "http://")), 10_000)
		require.NoError(t, fs.renewBucketLease(ctx))
		require.NoError(t, before.renewBucketLease(ctx))
	})
	recorder := httptest.NewRecorder()
	fs.proxyToBucketOwner(recorder, httptest.NewRequest(http.MethodPut, "/buckets/b/f", strings.NewReader("data")).WithContext(movingContext{ctx, move}), nil)
	require.Equal(t, http.StatusCreated, recorder.Code, recorder.Body)
	require.Equal(t, "data", string(stored))
}

func TestReadOnlyPortSendsOnlyReadsToTheOwner(t *testing.T) {
	var sent []string
	owner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sent = append(sent, r.Method)
	}))
	defer owner.Close()
	fs := &FilerServer{
		filer:      newRenameTestFiler(t, newRenameTestStore()),
		filerGuard: security.NewGuard(nil, "", 0, "", 0, "", ""),
		option:     &FilerOption{Host: "127.0.0.1:1"},
	}
	fs.filer.DirBucketsPath = "/buckets"
	fs.bucketShards.version, fs.bucketShards.leaseEnd = 1, time.Now().Add(time.Minute)
	fs.bucketShards.shards = map[string]*master_pb.BucketShard{"b": {Bucket: "b", Version: 1, Owner: strings.TrimPrefix(owner.URL, "http://")}}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodGet} {
		recorder := httptest.NewRecorder()
		fs.readonlyFilerHandler(recorder, httptest.NewRequest(method, "/buckets/b/f", nil))
		if method != http.MethodGet {
			require.Equal(t, http.StatusMethodNotAllowed, recorder.Code, method)
		}
	}
	require.Equal(t, []string{http.MethodGet}, sent)
}

type linkRecordFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	value  []byte
	tokens []string
}

func (f *linkRecordFiler) LookupDirectoryEntry(ctx context.Context, _ *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.tokens = append(f.tokens, metadata.ValueFromIncomingContext(ctx, "authorization")...)
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}}, nil
}

func (f *linkRecordFiler) CreateEntry(ctx context.Context, _ *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.tokens = append(f.tokens, metadata.ValueFromIncomingContext(ctx, "authorization")...)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *linkRecordFiler) KvGet(ctx context.Context, _ *filer_pb.KvGetRequest) (*filer_pb.KvGetResponse, error) {
	f.tokens = append(f.tokens, metadata.ValueFromIncomingContext(ctx, "authorization")...)
	return &filer_pb.KvGetResponse{Value: f.value}, nil
}

func TestLinkRecordFromAnOwnerWhileAnotherIsDown(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &linkRecordFiler{value: []byte("record")})
	go server.Serve(listener)
	defer server.Stop()
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadPort := dead.Addr().(*net.TCPAddr).Port
	dead.Close()

	limit := notWriteOwnerRetryLimit
	notWriteOwnerRetryLimit = 500 * time.Millisecond
	t.Cleanup(func() { notWriteOwnerRetryLimit = limit })
	store := newRenameTestStore()
	store.kv = map[string][]byte{}
	fs := newShardTestFilerOn(t, "127.0.0.1:1", store)
	fs.bucketShards.version, fs.bucketShards.leaseEnd = 1, time.Now().Add(time.Minute)
	fs.bucketShards.shards = map[string]*master_pb.BucketShard{
		"b": {Bucket: "b", Version: 1, Owner: string(pb.NewServerAddressWithGrpcPort("127.0.0.1:2", listener.Addr().(*net.TCPAddr).Port))},
		"c": {Bucket: "c", Version: 1, Owner: string(pb.NewServerAddressWithGrpcPort("127.0.0.1:3", deadPort))},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for range 32 {
		value, err := fs.linkRecordAtOwner(ctx, filer.NewHardLinkId())
		require.NoError(t, err)
		require.Equal(t, "record", string(value))
	}

	// a record outside every bucket is read here while an owner is down
	fs.bucketShards.shards = map[string]*master_pb.BucketShard{"c": fs.bucketShards.shards["c"]}
	local := filer.NewHardLinkId()
	require.NoError(t, fs.filer.Store.KvPut(ctx, local, []byte("local")))
	value, err := fs.linkRecordAtOwner(ctx, local)
	require.NoError(t, err)
	require.Equal(t, "local", string(value))
	_, err = fs.linkRecordAtOwner(ctx, filer.NewHardLinkId())
	require.Error(t, err, "a record no filer has, while one owner cannot be asked")
}

type metadataFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (metadataFiler) TraverseBfsMetadata(_ *filer_pb.TraverseBfsMetadataRequest, stream filer_pb.SeaweedFiler_TraverseBfsMetadataServer) error {
	mode := metadata.ValueFromIncomingContext(stream.Context(), filer_pb.TraverseModeHeaderKey)
	return stream.SendHeader(metadata.MD{filer_pb.TraverseModeHeaderKey: mode})
}

func (metadataFiler) ListEntries(_ *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	stream.SetTrailer(metadata.Pairs(filer_pb.ListSnapshotTsNsTrailerKey, "7"))
	return nil
}

func TestForwardedStreamKeepsItsMetadata(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, metadataFiler{})
	go server.Serve(listener)
	defer server.Stop()

	fs := newShardTestFiler(t, "127.0.0.1:1")
	fs.bucketShards.version, fs.bucketShards.leaseEnd = 1, time.Now().Add(time.Minute)
	fs.bucketShards.shards = map[string]*master_pb.BucketShard{
		"b": {Bucket: "b", Version: 1, Owner: string(pb.NewServerAddressWithGrpcPort("127.0.0.1:2", listener.Addr().(*net.TCPAddr).Port))},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
		traverse, err := client.TraverseBfsMetadata(metadata.AppendToOutgoingContext(ctx, filer_pb.TraverseModeHeaderKey, "asked"), &filer_pb.TraverseBfsMetadataRequest{Directory: "/buckets/b"})
		require.NoError(t, err)
		header, err := traverse.Header()
		require.NoError(t, err)
		require.Equal(t, []string{"asked"}, header.Get(filer_pb.TraverseModeHeaderKey))

		list, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{Directory: "/buckets/b"})
		require.NoError(t, err)
		_, err = list.Recv()
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, []string{"7"}, list.Trailer().Get(filer_pb.ListSnapshotTsNsTrailerKey))
		return nil
	}))
}

// The token of a scoped caller, or of an HTTP one, may not allow these calls.
func TestOwnerIsAskedAsAFiler(t *testing.T) {
	owner := &linkRecordFiler{value: []byte("record")}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, owner)
	go server.Serve(listener)
	defer server.Stop()

	fs := newShardTestFiler(t, "127.0.0.1:1")
	fs.filerGuard = security.NewGuard(nil, "filer-key", 10, "", 0, "", "")
	fs.bucketShards.version, fs.bucketShards.leaseEnd = 1, time.Now().Add(time.Minute)
	fs.bucketShards.shards = map[string]*master_pb.BucketShard{
		"b": {Bucket: "b", Version: 1, Owner: string(pb.NewServerAddressWithGrpcPort("127.0.0.1:2", listener.Addr().(*net.TCPAddr).Port))},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer caller"))
	_, err = fs.scopeFindEntry(ctx, "/buckets/b")
	require.NoError(t, err)
	_, err = fs.scopeKvGet(ctx, filer.NewHardLinkId())
	require.NoError(t, err)
	require.NoError(t, fs.createEntryAtOwner(ctx, &filer.Entry{FullPath: "/buckets/b/f"}, 255))
	require.Len(t, owner.tokens, 3)
	for _, token := range owner.tokens {
		require.True(t, strings.HasPrefix(token, "Bearer ") && token != "Bearer caller", token)
	}
}

func TestLinkRecordWhileItsBucketMoves(t *testing.T) {
	master := &shardMaster{leaseMs: 10_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	id := filer.NewHardLinkId()
	var filers []*FilerServer
	for i, record := range []string{"", "old", "new"} {
		fs := newShardTestFilerOn(t, address, newLevelDB3Store(t))
		fs.option.Host = pb.ServerAddress(strings.Replace(string(fs.option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
		require.NoError(t, fs.filer.Store.KvPut(filer.WithKvPath(t.Context(), "/buckets/b/f"), id, []byte(record+"record")))
		require.NoError(t, fs.filer.Store.KvPut(filer.WithKvPath(t.Context(), "/buckets/b/f"), filer.LinkPathsKey(id), []byte(record+"paths")))
		filers = append(filers, fs)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	asked, old, next := filers[0], filers[1], filers[2]
	master.set(1, old.option.Host, 10_000)
	require.NoError(t, asked.renewBucketLease(ctx))
	value, err := asked.linkRecordAtOwner(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "oldrecord", string(value))
	paths, err := asked.linkRecordAtOwner(ctx, filer.LinkPathsKey(id))
	require.NoError(t, err)
	require.Equal(t, "oldpaths", string(paths))

	master.set(2, next.option.Host, 10_000)
	require.NoError(t, old.renewBucketLease(ctx))
	value, err = asked.linkRecordAtOwner(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "newrecord", string(value))

	resp, err := old.KvGet(withIncomingShardVersion(ctx, "1"), &filer_pb.KvGetRequest{Key: id})
	require.NoError(t, err)
	require.Equal(t, "newrecord", string(resp.Value))

	// a filer without the row of the link asks all owners
	stranger := newShardTestFiler(t, address)
	stranger.option.Host = pb.ServerAddress(strings.Replace(string(stranger.option.Host), ":1.", ":4.", 1))
	stranger.bucketShards.update(&master_pb.LeaseBucketShardsResponse{TableVersion: 1, Shards: []*master_pb.BucketShard{{Bucket: "b", Version: 1, Owner: string(old.option.Host)}}}, time.Now())
	value, err = stranger.linkRecordAtOwner(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "newrecord", string(value))
	paths, err = stranger.linkRecordAtOwner(ctx, filer.LinkPathsKey(id))
	require.NoError(t, err)
	require.Equal(t, "newpaths", string(paths))

	// the table has changed for another bucket, and the master can not say so
	require.NoError(t, next.renewBucketLease(ctx))
	require.NoError(t, stranger.renewBucketLease(ctx))
	master.mu.Lock()
	master.down = true
	master.mu.Unlock()
	stranger.bucketShards.mu.Lock()
	stranger.bucketShards.version = 3
	stranger.bucketShards.mu.Unlock()
	value, err = stranger.linkRecordAtOwner(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "newrecord", string(value))
	next.bucketShards.mu.Lock()
	next.bucketShards.leaseEnd = time.Now()
	next.bucketShards.mu.Unlock()
	resp, err = next.KvGet(withIncomingShardVersion(ctx, "3"), &filer_pb.KvGetRequest{Key: id})
	require.NoError(t, err)
	require.NotEmpty(t, resp.Error, "it may not be the owner any more")
	master.mu.Lock()
	master.down = false
	master.mu.Unlock()

	// the old owner still has the row of a record that the owner removed
	require.NoError(t, next.filer.Store.KvDelete(filer.WithKvPath(ctx, "/buckets/b/f"), id))
	resp, err = old.KvGet(withIncomingShardVersion(ctx, "2"), &filer_pb.KvGetRequest{Key: id})
	require.NoError(t, err)
	require.Empty(t, resp.Value)
}

func serveFiler(t *testing.T, listener net.Listener, service filer_pb.SeaweedFilerServer) pb.ServerAddress {
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, service)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return pb.NewServerAddressWithGrpcPort("127.0.0.1:2", listener.Addr().(*net.TCPAddr).Port)
}

// A request can need the owner of another bucket than its own, or that of one
// it learns of only later.
func TestNestedCallsWaitForTheNextOwner(t *testing.T) {
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gone := pb.NewServerAddressWithGrpcPort("127.0.0.1:3", dead.Addr().(*net.TCPAddr).Port)
	dead.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	next := serveFiler(t, listener, &linkRecordFiler{value: []byte("record")})

	link := filer.NewHardLinkId()
	isRecord := func(value []byte, err error) error {
		if err == nil && string(value) != "record" {
			err = fmt.Errorf("got %q", value)
		}
		return err
	}
	for name, call := range map[string]func(ctx context.Context, fs *FilerServer) error{
		"find": func(ctx context.Context, fs *FilerServer) error {
			_, err := fs.findEntryAtOwner(ctx, "/buckets/b/f")
			return err
		},
		"create": func(ctx context.Context, fs *FilerServer) error {
			return fs.createEntryAtOwner(ctx, &filer.Entry{FullPath: "/buckets/b/f"}, 255)
		},
		"link": func(ctx context.Context, fs *FilerServer) error {
			return isRecord(fs.linkRecordAtOwner(ctx, link))
		},
		"link of an unknown bucket": func(ctx context.Context, fs *FilerServer) error {
			return isRecord(fs.linkRecordAtOwner(ctx, filer.NewHardLinkId()))
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			master := &shardMaster{leaseMs: 10_000}
			fs := newShardTestFilerOn(t, startFakeMasterServerForLeaderLookup(t, master), newLevelDB3Store(t))
			require.NoError(t, fs.filer.Store.KvPut(filer.WithKvPath(ctx, "/buckets/b/f"), link, []byte("old record")))
			master.set(1, gone, 10_000)
			require.NoError(t, fs.renewBucketLease(ctx))
			time.AfterFunc(300*time.Millisecond, func() { master.set(2, next, 10_000) })
			require.NoError(t, call(ctx, fs))
		})
	}
}

// droppingFiler gets requests, and answers none.
type droppingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	net.Listener
	received atomic.Int32
	conns    chan net.Conn
}

func (f *droppingFiler) Accept() (net.Conn, error) {
	conn, err := f.Listener.Accept()
	if err == nil {
		f.conns <- conn
	}
	return conn, err
}

func (f *droppingFiler) drop() error {
	f.received.Add(1)
	(<-f.conns).Close()
	return status.Error(codes.Unavailable, "dropped")
}

func (f *droppingFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return nil, f.drop()
}

func (f *droppingFiler) StreamRenameEntry(*filer_pb.StreamRenameEntryRequest, filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	return f.drop()
}

func (f *droppingFiler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	io.Copy(io.Discard, r.Body)
	f.received.Add(1)
	conn, _, _ := w.(http.Hijacker).Hijack()
	conn.Close()
}

// The owner may have made a change before its answer got lost.
func TestLostAnswersAreNotAskedForAgain(t *testing.T) {
	for name, call := range map[string]func(ctx context.Context, fs *FilerServer) error{
		"unary": func(ctx context.Context, fs *FilerServer) error {
			return pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
				_, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/buckets/b", Entry: &filer_pb.Entry{Name: "f"}})
				return err
			})
		},
		"stream": func(ctx context.Context, fs *FilerServer) error {
			return pb.WithFilerClient(true, 0, fs.option.Host, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
				stream, err := client.StreamRenameEntry(ctx, &filer_pb.StreamRenameEntryRequest{OldDirectory: "/buckets/b", OldName: "f", NewDirectory: "/buckets/b", NewName: "g"})
				if err == nil {
					_, err = stream.Recv()
				}
				return err
			})
		},
		"nested": func(ctx context.Context, fs *FilerServer) error {
			return fs.createEntryAtOwner(ctx, &filer.Entry{FullPath: "/buckets/b/f"}, 255)
		},
		"HTTP": func(ctx context.Context, fs *FilerServer) error {
			recorder := httptest.NewRecorder()
			fs.proxyToBucketOwner(recorder, httptest.NewRequest(http.MethodPut, "/buckets/b/f", strings.NewReader("data")).WithContext(ctx), nil)
			if recorder.Code != http.StatusOK {
				return fmt.Errorf("%d %s", recorder.Code, recorder.Body)
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			owner := &droppingFiler{Listener: listener, conns: make(chan net.Conn, 100)}
			address := serveFiler(t, owner, owner)
			if name == "HTTP" {
				server := httptest.NewServer(owner)
				defer server.Close()
				address = pb.ServerAddress(strings.TrimPrefix(server.URL, "http://"))
			}
			master := &shardMaster{leaseMs: 10_000}
			fs := newShardTestFiler(t, startFakeMasterServerForLeaderLookup(t, master))
			master.set(1, address, 10_000)
			require.NoError(t, fs.renewBucketLease(ctx))
			began := time.Now()
			require.Error(t, call(ctx, fs))
			require.Less(t, time.Since(began), notWriteOwnerRetryLimit/2)
			require.EqualValues(t, 1, owner.received.Load())
		})
	}
}
