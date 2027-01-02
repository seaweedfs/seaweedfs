package weed_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// remoteCacheMaster assigns every chunk its own volume on one fake volume server.
type remoteCacheMaster struct {
	reuseManifestMaster
	volume   pb.ServerAddress
	grpcPort int
	diskType atomic.Value // of the last assign
	space    atomic.Pointer[master_pb.StatisticsResponse]
}

func (m *remoteCacheMaster) Statistics(ctx context.Context, req *master_pb.StatisticsRequest) (*master_pb.StatisticsResponse, error) {
	if space := m.space.Load(); space != nil {
		return space, nil
	}
	return m.reuseManifestMaster.Statistics(ctx, req)
}

func (m *remoteCacheMaster) Assign(_ context.Context, req *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	m.diskType.Store(req.DiskType)
	if req.Ttl != "" {
		return &master_pb.AssignResponse{Error: "a volume that expires, ttl " + req.Ttl}, nil
	}
	id := m.next.Add(1)
	return &master_pb.AssignResponse{
		Fid:      fmt.Sprintf("%d,%x%08x", id, id, 0xc0de),
		Count:    1,
		Location: &master_pb.Location{Url: m.volume.ToHttpAddress(), PublicUrl: m.volume.ToHttpAddress(), GrpcPort: uint32(m.grpcPort)},
	}, nil
}

func (m *remoteCacheMaster) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	resp := &master_pb.LookupVolumeResponse{}
	for _, vid := range req.VolumeOrFileIds {
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{
			VolumeOrFileId: vid,
			Locations:      []*master_pb.Location{{Url: m.volume.ToHttpAddress(), PublicUrl: m.volume.ToHttpAddress()}},
		})
	}
	return resp, nil
}

// remoteCacheVolume accepts every remote fetch without storing anything.
type remoteCacheVolume struct {
	volume_server_pb.UnimplementedVolumeServerServer
}

func (remoteCacheVolume) FetchAndWriteNeedle(context.Context, *volume_server_pb.FetchAndWriteNeedleRequest) (*volume_server_pb.FetchAndWriteNeedleResponse, error) {
	return &volume_server_pb.FetchAndWriteNeedleResponse{ETag: "etag"}, nil
}

// startRemoteCacheCluster points fs at a fake master that assigns every chunk
// to volume, which serves them over HTTP too if it can.
func startRemoteCacheCluster(t *testing.T, fs *FilerServer, volume volume_server_pb.VolumeServerServer) *remoteCacheMaster {
	t.Helper()
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	fs.grpcDialOption = dialOption

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := lis.Addr().(*net.TCPAddr).Port
	volumeAddr := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), port)
	volumeServer := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(volumeServer, volume)
	go volumeServer.Serve(lis)
	t.Cleanup(volumeServer.Stop)

	if chunks, ok := volume.(http.Handler); ok {
		web := httptest.NewServer(chunks)
		t.Cleanup(web.Close)
		volumeAddr = pb.ServerAddress(web.Listener.Addr().String())
	}

	master := &remoteCacheMaster{volume: volumeAddr, grpcPort: port}
	master.volumeHost = volumeAddr.ToHttpAddress()
	masterAddr := startFakeMasterServerForLeaderLookup(t, master)
	fs.filer.MasterClient = wdclient.NewMasterClient(dialOption, "test", cluster.FilerType, pb.ServerAddress("localhost:0"), "", "",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"master": masterAddr}))
	masterCtx, cancelMaster := context.WithCancel(context.Background())
	t.Cleanup(cancelMaster)
	go fs.filer.MasterClient.KeepConnectedToMaster(masterCtx)
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelWait()
	require.NotEmpty(t, fs.filer.MasterClient.GetMaster(waitCtx), "fake master did not become available")
	return master
}

// With the wall clock behind the log, caching a remote object fences its
// commit above the log floor and below the commit's own event.
func TestCacheRemoteObjectLogTsNsAcrossClockStep(t *testing.T) {
	fs, store, _ := newRemoteMountTestServer(t)
	startRemoteCacheCluster(t, fs, remoteCacheVolume{})

	obj := remoteOnlyFileEntry("/buckets/b/obj.bin")
	store.entries[string(obj.FullPath)] = obj

	floor := stepMetaLogClockBack(fs.filer, time.Hour)
	resp, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
		Directory: "/buckets/b", Name: "obj.bin",
	})
	require.NoError(t, err)
	require.NotEmpty(t, resp.GetEntry().GetChunks(), "object was not cached")
	require.NotNil(t, resp.MetadataEvent, "cache commit logged no event")
	require.Greater(t, resp.LogTsNs, floor, "fence below the log floor")
	require.Less(t, resp.LogTsNs, resp.MetadataEvent.TsNs, "fence not below the commit's event")
	// A copy of the object onto itself replaces what it got here only.
	unchanged := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: resp.Entry}
	require.True(t, clauseSatisfied(unchanged, store.entries["/buckets/b/obj.bin"]), "the answer is not the stored entry")
}

// remoteStatClient reports every object as present on the remote.
type remoteStatClient struct {
	remote_storage.RemoteStorageClient
}

func (remoteStatClient) StatFile(*remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	return &filer_pb.RemoteEntry{RemoteSize: 10, RemoteMtime: 1700000000}, nil
}

// A lookup that imports a remote object returns an entry whose create event
// it logged itself; the lookup's fence must cover that event.
func TestLookupFenceCoversRemoteImport(t *testing.T) {
	fs, store, _ := newRemoteMountTestServer(t)
	fs.filer.BuildGuardedRemoteClient = func(context.Context, *remote_pb.RemoteConf, bool) (remote_storage.RemoteStorageClient, error) {
		return remoteStatClient{}, nil
	}
	for _, dir := range []string{"/buckets", "/buckets/b"} {
		entry := newFileEntry(dir, 1)
		entry.Attr.Mode = os.ModeDir | 0o755
		store.entries[dir] = entry
	}
	before := fs.filer.LocalMetaLogBuffer.LastTsNs.Load()

	resp, err := fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/b", Name: "imported.bin"})
	require.NoError(t, err)
	require.NotNil(t, resp.Entry.GetRemoteEntry(), "lookup did not import the remote object")
	require.NotNil(t, store.entries["/buckets/b/imported.bin"], "import was not persisted")
	delivered := fs.filer.LocalMetaLogBuffer.LastTsNs.Load()
	require.Greater(t, delivered, before, "import logged no event")
	require.GreaterOrEqual(t, resp.LogTsNs, delivered, "lookup fence below the import event it reflects")
}

// A name longer than the filer takes is never imported, and a lookup shows it all
// the same.
func TestUpdateOfARemoteObjectThatIsNotImportedStoresIt(t *testing.T) {
	fs, store, _ := newRemoteMountTestServer(t)
	fs.filer.BuildGuardedRemoteClient = func(context.Context, *remote_pb.RemoteConf, bool) (remote_storage.RemoteStorageClient, error) {
		return remoteStatClient{}, nil
	}
	name := strings.Repeat("x", int(fs.filer.MaxFilenameLength)+1)
	ctx := context.Background()
	found, err := fs.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/b", Name: name})
	require.NoError(t, err)
	require.Nil(t, store.entries["/buckets/b/"+name], "the object was imported")

	found.Entry.Attributes.Uid = 5
	_, err = fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/buckets/b", Entry: found.Entry})
	require.NoError(t, err)
	stored := store.entries["/buckets/b/"+name]
	require.NotNil(t, stored, "the update was not stored")
	require.EqualValues(t, 5, stored.Uid)
}

// remoteCacheVolumeHook runs onFetch while the remote object downloads.
type remoteCacheVolumeHook struct {
	remoteCacheVolume
	onFetch func()
}

func (v remoteCacheVolumeHook) FetchAndWriteNeedle(ctx context.Context, req *volume_server_pb.FetchAndWriteNeedleRequest) (*volume_server_pb.FetchAndWriteNeedleResponse, error) {
	v.onFetch()
	return v.remoteCacheVolume.FetchAndWriteNeedle(ctx, req)
}

// An entry that leaves the store during the download is imported again by the
// commit's re-read; the fence returned with that entry must cover the import.
func TestCacheRemoteObjectFenceCoversReimport(t *testing.T) {
	fs, store, _ := newRemoteMountTestServer(t)
	for _, dir := range []string{"/buckets", "/buckets/b"} {
		entry := newFileEntry(dir, 1)
		entry.Attr.Mode = os.ModeDir | 0o755
		store.entries[dir] = entry
	}
	obj := remoteOnlyFileEntry("/buckets/b/obj.bin")
	store.entries[string(obj.FullPath)] = obj
	fs.filer.BuildGuardedRemoteClient = func(context.Context, *remote_pb.RemoteConf, bool) (remote_storage.RemoteStorageClient, error) {
		return remoteStatClient{}, nil
	}
	startRemoteCacheCluster(t, fs, remoteCacheVolumeHook{onFetch: func() {
		store.mu.Lock()
		delete(store.entries, string(obj.FullPath))
		store.mu.Unlock()
	}})
	before := fs.filer.LocalMetaLogBuffer.LastTsNs.Load()

	resp, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
		Directory: "/buckets/b", Name: "obj.bin",
	})
	require.NoError(t, err)
	require.Nil(t, resp.MetadataEvent, "re-imported entry was committed over")
	require.Empty(t, resp.GetEntry().GetChunks(), "re-imported entry was cached")
	delivered := fs.filer.LocalMetaLogBuffer.LastTsNs.Load()
	require.Greater(t, delivered, before, "re-import logged no event")
	require.GreaterOrEqual(t, resp.LogTsNs, delivered, "fence below the re-import event it reflects")
}

// remoteCacheVolumeRanges records the ranges the filer asks for.
type remoteCacheVolumeRanges struct {
	remoteCacheVolume
	mu    sync.Mutex
	sizes map[int64]int64
}

func (v *remoteCacheVolumeRanges) FetchAndWriteNeedle(ctx context.Context, req *volume_server_pb.FetchAndWriteNeedleRequest) (*volume_server_pb.FetchAndWriteNeedleResponse, error) {
	v.mu.Lock()
	v.sizes[req.Offset] = req.Size
	v.mu.Unlock()
	return v.remoteCacheVolume.FetchAndWriteNeedle(ctx, req)
}

// A volume server holds a chunk in memory, so the chunks stay within a limit
// however large -maxMB or the object is.
func TestCacheRemoteObjectChunkSizeLimit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		maxMB      int
		remoteSize int64
		chunks     int
	}{
		{name: "maxMB over the limit", maxMB: 2048, remoteSize: 64 << 30, chunks: 256},
		{name: "a thousandth over the limit", maxMB: 4, remoteSize: 1000*maxRemoteCacheChunkSize + 1, chunks: 1001},
		{name: "a thousandth at the limit", maxMB: 4, remoteSize: 1000 * maxRemoteCacheChunkSize, chunks: 1000},
		{name: "a thousandth within the limit", maxMB: 4, remoteSize: 100 << 30, chunks: 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, store, _ := newRemoteMountTestServer(t)
			fs.option.MaxMB = tc.maxMB
			volume := &remoteCacheVolumeRanges{sizes: make(map[int64]int64)}
			startRemoteCacheCluster(t, fs, volume)

			obj := remoteOnlyFileEntry("/buckets/b/obj.bin")
			obj.Remote.RemoteSize = tc.remoteSize
			store.entries[string(obj.FullPath)] = obj

			resp, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
				Directory: "/buckets/b", Name: "obj.bin",
			})
			require.NoError(t, err)
			require.Len(t, resp.GetEntry().GetChunks(), tc.chunks)

			var next int64
			for _, chunk := range resp.GetEntry().GetChunks() {
				require.Equal(t, next, chunk.Offset)
				require.LessOrEqual(t, chunk.Size, uint64(maxRemoteCacheChunkSize))
				require.Equal(t, int64(chunk.Size), volume.sizes[chunk.Offset])
				next += int64(chunk.Size)
			}
			require.Equal(t, tc.remoteSize, next)
		})
	}
}

// The rule of a bucket, "/buckets/b/", places the objects directly in it too, and
// they can still be read through clients that need the copy when it is read-only.
func TestCacheRemoteObjectFollowsTheRuleOfItsPath(t *testing.T) {
	for _, tc := range []struct {
		name, readOnlyAt string
		refused          bool
	}{
		{name: "writable"},
		{name: "objects of the folder", readOnlyAt: "/buckets/b/"},
		{name: "objects of a name", readOnlyAt: "/buckets/b/obj"},
		{name: "the folder", readOnlyAt: "/buckets/b", refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, store, _ := newRemoteMountTestServer(t)
			fs.option.DiskType = "ssd"
			require.NoError(t, fs.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{
				LocationPrefix: "/buckets/b/",
				DiskType:       "hdd",
			}))
			if tc.readOnlyAt != "" {
				conf := &filer_pb.FilerConf_PathConf{LocationPrefix: tc.readOnlyAt, ReadOnly: true}
				if tc.readOnlyAt == "/buckets/b/" {
					conf.DiskType = "hdd"
				}
				require.NoError(t, fs.filer.FilerConf.AddLocationConf(conf))
			}
			master := startRemoteCacheCluster(t, fs, remoteCacheVolume{})

			obj := remoteOnlyFileEntry("/buckets/b/obj.bin")
			store.entries[string(obj.FullPath)] = obj

			_, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
				Directory: "/buckets/b", Name: "obj.bin",
			})
			if tc.refused {
				require.ErrorContains(t, err, filer_pb.ErrReadOnly.Error())
				return
			}
			require.NoError(t, err)
			require.Equal(t, "hdd", master.diskType.Load(), "disk type the chunks were assigned on")
		})
	}
}

// The chunk list of an entry stays within what its store holds.
func TestCacheRemoteObjectFoldsManyChunks(t *testing.T) {
	fs, store, _ := newRemoteMountTestServer(t)
	master := startRemoteCacheCluster(t, fs, remoteCacheVolume{})
	uploads := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, `{"name":"manifest","size":1}`)
	}))
	t.Cleanup(uploads.Close)
	master.volume = pb.ServerAddress(strings.TrimPrefix(uploads.URL, "http://"))

	obj := remoteOnlyFileEntry("/buckets/b/obj.bin")
	obj.Remote.RemoteSize = (filer.ManifestBatch + 1) * maxRemoteCacheChunkSize
	store.entries[string(obj.FullPath)] = obj

	resp, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
		Directory: "/buckets/b", Name: "obj.bin", ChunkConcurrency: 64,
	})
	require.NoError(t, err)
	chunks := resp.GetEntry().GetChunks()
	require.Len(t, chunks, 2)
	require.Equal(t, uint64(obj.Remote.RemoteSize), chunks[0].Size+chunks[1].Size)
	require.True(t, chunks[0].IsChunkManifest || chunks[1].IsChunkManifest)
}

// Chunks that are folded into a manifest count for the volumes that hold them.
func TestEvictionFindsTheChunksOfAManifest(t *testing.T) {
	fs, _ := newReuseManifestServer(t, newRenameTestStore())
	ctx := context.Background()
	entry := walEntry(filer.SmallChunkManifestBatch)
	entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteSize: int64(entry.Attributes.FileSize), LastLocalSyncTsNs: time.Now().UnixNano()}
	resp, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/test", Entry: entry, SkipCheckParentDirectory: true})
	require.NoError(t, err)
	require.Empty(t, resp.Error)
	stored, err := fs.filer.FindEntry(ctx, "/test/wal.log")
	require.NoError(t, err)
	require.Len(t, stored.GetChunks(), 1)
	require.True(t, stored.GetChunks()[0].IsChunkManifest)

	// the manifest is on volume 1, its chunks are on volume 3
	freed, err := fs.uncacheRemoteEntry(ctx, "/test/wal.log", 0, map[uint32]struct{}{2: {}})
	require.NoError(t, err)
	require.Zero(t, freed)
	freed, err = fs.uncacheRemoteEntry(ctx, "/test/wal.log", 0, map[uint32]struct{}{3: {}})
	require.NoError(t, err)
	require.Equal(t, int64(entry.Attributes.FileSize), freed)
	require.Equal(t, map[uint32]struct{}{1: {}, 3: {}}, fs.pendingRemoteCacheVids())
}

// No chunk is started after a failed one: a remote can report any size.
func TestCacheRemoteObjectStopsAtAFailedChunk(t *testing.T) {
	for _, remoteSize := range []int64{1 << 60, math.MaxInt64} {
		fs, store, _ := newRemoteMountTestServer(t)
		volume := &remoteCacheVolumeFailing{stored: map[uint32]struct{}{}}
		startRemoteCacheCluster(t, fs, volume)

		obj := remoteOnlyFileEntry("/buckets/b/obj.bin")
		obj.Remote.RemoteSize = remoteSize
		store.entries[string(obj.FullPath)] = obj

		_, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
			Directory: "/buckets/b", Name: "obj.bin", ChunkConcurrency: 1,
		})
		require.ErrorContains(t, err, "no space left")
		require.LessOrEqual(t, len(volume.sent), 2, "one can be waiting for its turn")
	}
}

// An object that cannot fit is refused before anything of it is stored.
func TestCacheRemoteObjectLargerThanTheFreeSpace(t *testing.T) {
	for _, tc := range []struct {
		name       string
		remoteSize int64
		space      *master_pb.StatisticsResponse
		refused    bool
	}{
		{name: "over the free space", remoteSize: 10<<30 + 1, space: &master_pb.StatisticsResponse{LogicalTotalSize: 100 << 30, LogicalUsedSize: 90 << 30}, refused: true},
		{name: "any size a remote reports", remoteSize: math.MaxInt64, space: &master_pb.StatisticsResponse{LogicalTotalSize: 100 << 30}, refused: true},
		{name: "a full cluster", remoteSize: 1 << 30, space: &master_pb.StatisticsResponse{LogicalTotalSize: 10 << 30, LogicalUsedSize: 11 << 30}, refused: true},
		{name: "within the free space", remoteSize: 10 << 30, space: &master_pb.StatisticsResponse{LogicalTotalSize: 100 << 30, LogicalUsedSize: 90 << 30}},
		{name: "one chunk", remoteSize: maxRemoteCacheChunkSize, space: &master_pb.StatisticsResponse{LogicalTotalSize: 10 << 30, LogicalUsedSize: 10 << 30}},
		{name: "a master without logical sizes", remoteSize: 1 << 30, space: &master_pb.StatisticsResponse{TotalSize: 1, UsedSize: 1}},
		{name: "a master that does not answer", remoteSize: 1 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _, obj := newReplacedObjectServer(t, &replaceableObject{size: tc.remoteSize, version: 1}, &readingVolume{})
			volume := &remoteCacheVolumeRanges{sizes: make(map[int64]int64)}
			startRemoteCacheCluster(t, fs, volume).space.Store(tc.space)
			obj.Remote.RemoteSize, obj.FileSize = tc.remoteSize, uint64(tc.remoteSize)

			resp, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
				Directory: "/buckets/b", Name: "obj.bin",
			})
			if tc.refused {
				require.ErrorContains(t, err, "not caching")
				require.Empty(t, volume.sizes)
				return
			}
			require.NoError(t, err)
			require.NotEmpty(t, resp.GetEntry().GetChunks())
		})
	}
}

// An object that does not fit evicts what is cached only if it would fit then.
func TestCacheRemoteObjectOverTheFreeSpaceEvicts(t *testing.T) {
	// 300 GiB of data in three copies
	space := &master_pb.StatisticsResponse{TotalSize: 1000 << 30, UsedSize: 900 << 30, LogicalTotalSize: 400 << 30, LogicalUsedSize: 300 << 30}
	for _, tc := range []struct {
		name        string
		replication string
		remoteSize  int64
		evicts      bool
	}{
		{name: "one copy fits in the disks", replication: "000", remoteSize: 500 << 30, evicts: true},
		{name: "two copies do not", replication: "001", remoteSize: 501 << 30},
		{name: "larger than the disks", replication: "000", remoteSize: 1001 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, store, obj := newReplacedObjectServer(t, &replaceableObject{size: tc.remoteSize, version: 1}, &readingVolume{})
			fs.option.RemoteCacheEvictThreshold = 0.9
			fs.option.DefaultReplication = tc.replication
			fs.filer.DeletionRetryQueue = filer.NewDeletionRetryQueue()
			startRemoteCacheCluster(t, fs, &readingVolume{}).space.Store(space)
			obj.Remote.RemoteSize, obj.FileSize = tc.remoteSize, uint64(tc.remoteSize)

			cached := remoteOnlyFileEntry("/buckets/b/cached.bin")
			cached.Chunks = []*filer_pb.FileChunk{{FileId: "7,0100000001", Size: 10}}
			cached.Remote.LastLocalSyncTsNs = time.Now().Add(-time.Hour).UnixNano()
			require.True(t, filer.IsEvictableRemoteEntry(cached))
			require.NoError(t, store.InsertEntry(context.Background(), cached))
			evicted := func() bool {
				entry, err := store.FindEntry(context.Background(), cached.FullPath)
				return err == nil && len(entry.GetChunks()) == 0
			}

			_, err := cacheObject(fs)
			require.ErrorContains(t, err, "not caching")
			if tc.evicts {
				require.Eventually(t, evicted, 10*time.Second, 10*time.Millisecond)
			} else {
				require.Never(t, evicted, 300*time.Millisecond, 10*time.Millisecond)
			}
		})
	}
}

// remoteCacheVolumeFailing refuses the chunk at failOffset and accepts the rest.
type remoteCacheVolumeFailing struct {
	volume_server_pb.UnimplementedVolumeServerServer
	failOffset int64
	mu         sync.Mutex
	sent       []string
	stored     map[uint32]struct{}
}

func (v *remoteCacheVolumeFailing) FetchAndWriteNeedle(_ context.Context, req *volume_server_pb.FetchAndWriteNeedleRequest) (*volume_server_pb.FetchAndWriteNeedleResponse, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	fileId := fmt.Sprintf("%d,%x%08x", req.VolumeId, req.NeedleId, req.Cookie)
	if req.Offset == v.failOffset {
		v.sent = append(v.sent, "?"+fileId) // the mark for a delete that checks the cookie
		return nil, errors.New("write needle: no space left on device")
	}
	v.sent = append(v.sent, fileId)
	v.stored[req.VolumeId] = struct{}{}
	return &volume_server_pb.FetchAndWriteNeedleResponse{ETag: "etag"}, nil
}

// A failed chunk write may have stored some of its copies, so its file id is
// cleaned up along with those of the chunks that succeeded. Only a chunk known
// to be stored gets its volume compacted.
func TestCacheRemoteObjectCleansUpFailedChunks(t *testing.T) {
	const chunkSize = 5 * 1024 * 1024
	for _, tc := range []struct {
		name       string
		object     string
		remoteSize int64
		chunks     int
	}{
		{name: "only chunk", object: "obj.bin", remoteSize: 10, chunks: 1},
		{name: "one of three chunks", object: "obj.bin", remoteSize: 3 * chunkSize, chunks: 3},
		// the volume server's error is not the object's name
		{name: "object named like a taken file id", object: "cookie mismatch.bin", remoteSize: 10, chunks: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, store, _ := newRemoteMountTestServer(t)
			fs.option.RemoteCacheEvictThreshold = 0.9
			fs.remoteCacheEvictMu.Lock() // keeps the reclaim pass from draining the queues
			volume := &remoteCacheVolumeFailing{stored: map[uint32]struct{}{}}
			startRemoteCacheCluster(t, fs, volume)

			obj := remoteOnlyFileEntry("/buckets/b/" + tc.object)
			obj.Remote.RemoteSize = tc.remoteSize
			store.entries[string(obj.FullPath)] = obj

			_, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
				Directory: "/buckets/b", Name: tc.object,
			})
			require.ErrorContains(t, err, "no space left")
			require.Len(t, volume.sent, tc.chunks)
			require.ElementsMatch(t, volume.sent, queuedDeletions(fs.filer))
			require.Len(t, volume.stored, tc.chunks-1)
			require.Equal(t, volume.stored, fs.pendingRemoteCacheVids())
		})
	}
}
