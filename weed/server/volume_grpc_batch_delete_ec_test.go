package weed_server

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ecVolumeWithDeletedNeedle mounts an EC volume holding one needle that has
// already been deleted. A runtime EC delete is recorded in the .ecj journal
// rather than by rewriting the sealed .ecx, and the load reads .ecj back into
// the in-memory deleted set, so locating the needle is enough to see it is
// gone -- no shard payload is needed.
func ecVolumeWithDeletedNeedle(t *testing.T, vid needle.VolumeId, id types.NeedleId) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	base := filepath.Join(dir, vid.String())

	entry := make([]byte, types.NeedleIdSize+types.OffsetSize+types.SizeSize)
	types.NeedleIdToBytes(entry[0:types.NeedleIdSize], id)
	types.OffsetToBytes(entry[types.NeedleIdSize:types.NeedleIdSize+types.OffsetSize], types.Offset{})
	types.SizeToBytes(entry[types.NeedleIdSize+types.OffsetSize:], types.Size(100))

	journal := make([]byte, types.NeedleIdSize)
	types.NeedleIdToBytes(journal, id)

	for name, content := range map[string][]byte{
		base + ".ecx":  entry,
		base + ".ecj":  journal,
		base + ".ec00": make([]byte, 8),
		base + ".vif":  {},
	} {
		if err := os.WriteFile(name, content, 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	location := storage.NewDiskLocation(dir, 100, util.MinFreeSpace{}, dir, types.HardDriveType, nil, stats.DiskIOProbeConfig{})
	// Close stops the location's disk-space goroutine and releases the mounted
	// EC volume's file handles. Registered before the mount so it also covers a
	// failure there.
	t.Cleanup(location.Close)
	if _, err := location.LoadEcShard("", vid, erasure_coding.ShardId(0)); err != nil {
		t.Fatalf("load ec shard: %v", err)
	}

	state, err := storage.NewState(dir)
	if err != nil {
		t.Fatalf("new store state: %v", err)
	}
	return &storage.Store{Locations: []*storage.DiskLocation{location}, State: state}
}

// Deleting a needle that is already gone is not a failure. The non-EC branch
// has always answered StatusNotModified; the EC branch used to answer 500,
// so a duplicate or replayed delete was booked as a server error.
func TestBatchDelete_AlreadyDeletedEcNeedleIsNotAnError(t *testing.T) {
	const vid = needle.VolumeId(7)
	const needleId = types.NeedleId(1)

	vs := &VolumeServer{
		store: ecVolumeWithDeletedNeedle(t, vid, needleId),
		guard: security.NewGuard(nil, "", 0, "", 0, "", ""),
	}

	ctx := peer.NewContext(context.Background(), &peer.Peer{
		Addr: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 12345},
	})

	resp, err := vs.BatchDelete(ctx, &volume_server_pb.BatchDeleteRequest{
		FileIds:         []string{"7,0100000000"},
		SkipCookieCheck: true,
	})
	if err != nil {
		t.Fatalf("BatchDelete: %v", err)
	}
	if len(resp.Results) != 1 {
		t.Fatalf("got %d results, want 1: %+v", len(resp.Results), resp.Results)
	}

	got := resp.Results[0]
	if got.Status != http.StatusNotModified {
		t.Fatalf("status = %d (error %q), want %d — an already-deleted needle is not a server error",
			got.Status, got.Error, http.StatusNotModified)
	}
	if got.Error != "" {
		t.Fatalf("error = %q, want empty", got.Error)
	}
}

// The HTTP delete handler has the same asymmetry, and one extra consequence:
// writeDeleteResult counts a failed delete in VolumeServerFileWriteFailures, so
// a replayed delete of an EC needle used to inflate a failure metric. The
// non-EC path answers 404 from its ReadVolumeNeedle pre-check instead.
func TestDeleteHandler_AlreadyDeletedEcNeedleIsNotAWriteFailure(t *testing.T) {
	const vid = needle.VolumeId(8)
	const needleId = types.NeedleId(1)

	vs := &VolumeServer{
		store: ecVolumeWithDeletedNeedle(t, vid, needleId),
		guard: security.NewGuard(nil, "", 0, "", 0, "", ""),
	}

	before := testutil.ToFloat64(stats.VolumeServerFileWriteFailures)

	w := httptest.NewRecorder()
	vs.DeleteHandler(w, httptest.NewRequest(http.MethodDelete, "/8,0100000000", nil))

	if w.Code != http.StatusNotFound {
		t.Fatalf("status = %d (%s), want %d — an already-deleted needle is not a server error",
			w.Code, w.Body.String(), http.StatusNotFound)
	}
	if after := testutil.ToFloat64(stats.VolumeServerFileWriteFailures); after != before {
		t.Fatalf("VolumeServerFileWriteFailures moved %v -> %v; a delete that found nothing to do is not a write failure", before, after)
	}
}

// deleteRecorder is the peer an EC delete goes to: the holder of the needle's
// shard, and the volume server with a manifest's chunks.
type deleteRecorder struct {
	volume_server_pb.UnimplementedVolumeServerServer
	ecDeletes, chunks []string
}

func (d *deleteRecorder) VolumeEcBlobDelete(_ context.Context, req *volume_server_pb.VolumeEcBlobDeleteRequest) (*volume_server_pb.VolumeEcBlobDeleteResponse, error) {
	d.ecDeletes = append(d.ecDeletes, types.NeedleId(req.FileKey).String())
	return &volume_server_pb.VolumeEcBlobDeleteResponse{}, nil
}

func (d *deleteRecorder) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	d.chunks = append(d.chunks, req.FileIds...)
	return &volume_server_pb.BatchDeleteResponse{}, nil
}

// An HTTP delete on an EC volume answers as one on a normal volume does.
func TestDeleteHandlerOnEcVolume(t *testing.T) {
	const vid = needle.VolumeId(44)
	const chunkVolume, chunkFid = "849300225", "849300225,01637037d6"

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	recorder := &deleteRecorder{}
	server := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(server, recorder)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	port := listener.Addr().(*net.TCPAddr).Port
	peerAddress := pb.NewServerAddressWithGrpcPort("127.0.0.1:1", port)

	vs := newProxyTestVolumeServer(t, chunkVolume, []*master_pb.Location{{Url: "127.0.0.1:1", GrpcPort: uint32(port)}}, nil)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")

	dir := t.TempDir()
	v, err := storage.NewVolume(dir, dir, "", vid, storage.NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	require.NoError(t, err)
	v.Close()
	store := storage.NewStore(vs.grpcDialOption, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dir}, []int32{10}, []util.MinFreeSpace{{}}, "",
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	vs.store = store

	plain := &needle.Needle{Id: 7, Cookie: 0x1234, Data: []byte("plain needle")}
	manifest := &needle.Needle{Id: 8, Cookie: 0x5678, Data: []byte(`{"size":1234,"chunks":[{"fid":"` + chunkFid + `","size":1234}]}`)}
	manifest.SetIsChunkManifest()
	for _, n := range []*needle.Needle{plain, manifest} {
		n.Checksum = needle.NewCRC(n.Data)
		_, err = store.WriteVolumeNeedle(vid, n, false, true)
		require.NoError(t, err)
	}
	require.NoError(t, store.UnmountVolume(vid))

	base := storage.VolumeFileName(dir, "", int(vid))
	datStat, err := os.Stat(base + ".dat")
	require.NoError(t, err)
	ecCtx := erasure_coding.BackgroundECContext()
	_, err = erasure_coding.WriteEcFiles(base, ecCtx)
	require.NoError(t, err)
	require.NoError(t, erasure_coding.WriteSortedFileFromIdx(base, ".ecx"))
	require.NoError(t, volume_info.SaveVolumeInfo(base+".vif", &volume_server_pb.VolumeInfo{
		Version:     uint32(needle.GetCurrentVersion()),
		DatFileSize: datStat.Size(),
		EcShardConfig: &volume_server_pb.EcShardConfig{
			DataShards:   erasure_coding.DataShardsCount,
			ParityShards: erasure_coding.ParityShardsCount,
			BlockSize:    ecCtx.BlockSize,
		},
	}))
	require.NoError(t, os.Remove(base+".dat"))
	require.NoError(t, os.Remove(base+".idx"))
	for shardId := 0; shardId < erasure_coding.TotalShardsCount; shardId++ {
		require.NoError(t, store.MountEcShards("", vid, erasure_coding.ShardId(shardId), ""))
	}
	ecVolume, found := store.FindEcVolume(vid)
	require.True(t, found)
	ecVolume.ShardLocationsLock.Lock()
	for shardId := 0; shardId < erasure_coding.TotalShardsCount; shardId++ {
		ecVolume.ShardLocations[erasure_coding.ShardId(shardId)] = []pb.ServerAddress{peerAddress}
	}
	ecVolume.ShardLocationsRefreshTime = time.Now()
	ecVolume.ShardLocationsLock.Unlock()

	for _, tc := range []struct {
		name, fid string
		code      int
		body      string
		ecDeletes int
		chunks    int
	}{
		{"missing needle", "44,0900001234", http.StatusNotFound, `{"size":0}`, 0, 0},
		{"wrong cookie", "44,0700004321", http.StatusBadRequest, `{"error":"File Random Cookie does not match."}`, 0, 0},
		{"zero cookie", "44,0700000000", http.StatusBadRequest, `{"error":"File Random Cookie does not match."}`, 0, 0},
		{"manifest, wrong cookie", "44,0800000000", http.StatusBadRequest, `{"error":"File Random Cookie does not match."}`, 0, 0},
		{"plain needle", "44,0700001234", http.StatusAccepted, fmt.Sprintf(`{"size":%d}`, plain.Size), 1, 0},
		{"manifest", "44,0800005678", http.StatusAccepted, `{"size":1234}`, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			vs.DeleteHandler(w, httptest.NewRequest(http.MethodDelete, "/"+tc.fid, nil))
			require.Equal(t, tc.code, w.Code, w.Body.String())
			require.JSONEq(t, tc.body, w.Body.String())
			require.Len(t, recorder.ecDeletes, tc.ecDeletes)
			require.Len(t, recorder.chunks, tc.chunks)
		})
	}

	// damage writes other garbage to each shard, so that none can make up for it
	damage := func(at int64, length int) {
		for shardId := range erasure_coding.TotalShardsCount {
			f, err := os.OpenFile(base+erasure_coding.ToExt(shardId), os.O_RDWR, 0)
			require.NoError(t, err)
			_, err = f.WriteAt(bytes.Repeat([]byte{byte(0x51 + 7*shardId*shardId)}, length), at)
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}
	}
	batchDelete := func(skipCookieCheck bool) *volume_server_pb.DeleteResult {
		ctx := peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 12345}})
		resp, err := vs.BatchDelete(ctx, &volume_server_pb.BatchDeleteRequest{FileIds: []string{"44,0700001234"}, SkipCookieCheck: skipCookieCheck})
		require.NoError(t, err)
		require.Len(t, resp.Results, 1)
		return resp.Results[0]
	}
	header := int64(super_block.SuperBlockSize) // needle 7 is the first one
	t.Run("damaged id", func(t *testing.T) {
		damage(header+types.CookieSize, types.NeedleIdSize)
		recorder.ecDeletes = nil
		result := batchDelete(false)
		require.EqualValues(t, http.StatusAccepted, result.Status, result.Error)
		require.Equal(t, []string{types.NeedleId(7).String()}, recorder.ecDeletes)
	})
	t.Run("damaged data", func(t *testing.T) {
		damage(header+types.NeedleHeaderSize+types.DataSizeSize, len(plain.Data))
		recorder.ecDeletes = nil
		require.EqualValues(t, http.StatusNotFound, batchDelete(false).Status)
		require.Empty(t, recorder.ecDeletes)
		result := batchDelete(true)
		require.EqualValues(t, http.StatusAccepted, result.Status, result.Error)
		require.Equal(t, []string{types.NeedleId(7).String()}, recorder.ecDeletes)
	})
}
