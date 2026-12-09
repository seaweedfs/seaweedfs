package weed_server

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// With -dir.idx the decode moves the rebuilt .idx next to the .dat for the
// mount. If that move fails, the decode must fail so the caller keeps the
// shards, still covered by their .ecsum, rather than mounting whatever the
// data dir holds.
func TestVolumeEcShardsToVolume_FailsWhenIndexCannotBeCoLocated(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	idxDir := filepath.Join(root, "idx")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.MkdirAll(idxDir, 0o755))
	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dataDir}, []int32{100}, []util.MinFreeSpace{{}}, idxDir,
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-store.NewVolumesChan:
			case <-store.NewEcShardsChan:
			case <-store.DeletedVolumesChan:
			case <-store.DeletedEcShardsChan:
			case <-store.StateUpdateChan:
			case <-done:
				return
			}
		}
	}()
	t.Cleanup(func() {
		store.Close()
		close(done)
	})
	st, err := storage.NewState(t.TempDir())
	require.NoError(t, err)
	store.State = st
	vs := &VolumeServer{store: store, needleMapKind: storage.NeedleMapInMemory}

	collection := "col"
	vid := needle.VolumeId(43)
	v, err := storage.NewVolume(dataDir, idxDir, collection, vid, storage.NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	require.NoError(t, err)
	v.Close()
	require.NoError(t, store.MountVolume(vid, &collection))
	n := &needle.Needle{Id: types.Uint64ToNeedleId(7), Cookie: 0x1234, Data: []byte("decoded needle body")}
	n.Checksum = needle.NewCRC(n.Data)
	_, err = store.WriteVolumeNeedle(vid, n, false, true)
	require.NoError(t, err)
	require.NoError(t, store.UnmountVolume(vid))

	dataBase := storage.VolumeFileName(dataDir, collection, int(vid))
	idxBase := storage.VolumeFileName(idxDir, collection, int(vid))
	datStat, err := os.Stat(dataBase + ".dat")
	require.NoError(t, err)
	ecCtx := erasure_coding.BackgroundECContext()
	prot, err := erasure_coding.WriteEcFiles(dataBase, ecCtx)
	require.NoError(t, err)
	sidecar := erasure_coding.BitrotSidecarPath(dataBase, 0)
	require.NoError(t, erasure_coding.SaveBitrotSidecar(sidecar, prot))
	require.NoError(t, erasure_coding.WriteSortedFileFromIdx(idxBase, ".ecx"))
	require.NoError(t, os.WriteFile(idxBase+".ecj", nil, 0o644))
	require.NoError(t, volume_info.SaveVolumeInfo(dataBase+".vif", &volume_server_pb.VolumeInfo{
		Version:     uint32(needle.GetCurrentVersion()),
		DatFileSize: datStat.Size(),
		EcShardConfig: &volume_server_pb.EcShardConfig{
			DataShards:   erasure_coding.DataShardsCount,
			ParityShards: erasure_coding.ParityShardsCount,
			BlockSize:    ecCtx.BlockSize,
		},
	}))
	require.NoError(t, os.Remove(dataBase+".dat"))
	require.NoError(t, os.Remove(idxBase+".idx"))
	for shardId := 0; shardId < erasure_coding.TotalShardsCount; shardId++ {
		require.NoError(t, store.MountEcShards(collection, vid, erasure_coding.ShardId(shardId), ""))
	}

	// Block the data-dir .idx so the move cannot land there.
	require.NoError(t, os.MkdirAll(filepath.Join(dataBase+".idx", "blocker"), 0o755))

	_, err = vs.VolumeEcShardsToVolume(context.Background(), &volume_server_pb.VolumeEcShardsToVolumeRequest{
		VolumeId:   uint32(vid),
		Collection: collection,
	})
	require.ErrorContains(t, err, "co-locate rebuilt index")
	_, statErr := os.Stat(idxBase + ".idx")
	require.NoError(t, statErr, "the rebuilt index must stay in the index dir")
	_, statErr = os.Stat(sidecar)
	require.NoError(t, statErr, "the kept shards must keep their bitrot sidecar")
}
