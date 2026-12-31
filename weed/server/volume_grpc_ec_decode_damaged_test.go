package weed_server

import (
	"bytes"
	"context"
	"math/rand"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The shards are deleted after a decode. A needle that the parity shards still make up
// for, as reads do, must not be lost then. These volumes have no checksum sidecar.
func TestVolumeEcShardsToVolumeWithADamagedDataShard(t *testing.T) {
	for _, tc := range []struct {
		name         string
		before       []uint64 // needles that are damaged before the volume is encoded
		after        []uint64 // and in their data shard
		onlyId       bool     // in the header, and not in the data
		alsoIn       []int    // other shards that are damaged at the same place
		parityShards int
		wantErr      string
	}{
		{"intact", nil, nil, false, nil, 4, ""},
		{"in several shards", nil, []uint64{1, 7, 20}, false, nil, 4, ""},
		{"one parity shard is left", nil, []uint64{7}, false, nil, 1, ""},
		{"no parity shard is left", nil, []uint64{7}, false, nil, 0, "needle 7 is damaged, and shards [10 11 12 13] cannot be read"},
		{"as many as can be restored", nil, []uint64{7}, false, []int{6, 11, 12}, 4, ""},
		{"more than can be restored", nil, []uint64{7}, false, []int{6, 9, 11, 12, 13}, 4, "needle 7 is damaged, and its shards do not match each other"},
		{"before the encode", []uint64{3}, []uint64{4}, false, nil, 4, ""},
		{"before the encode, and one after it at the same place", []uint64{3}, []uint64{7}, false, nil, 4, "needle 3 is damaged, and its shards do not match each other"},
		{"before the encode, and a shard is missing", []uint64{3}, nil, false, nil, 3, "needle 3 is damaged, and shards [13] cannot be read"},
		{"the id", nil, []uint64{7}, true, nil, 4, ""},
		{"the id, and no parity shard is left", nil, []uint64{7}, true, nil, 0, "needle 7 is damaged, and shards [10 11 12 13] cannot be read"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
				[]string{dir}, []int32{100}, []util.MinFreeSpace{{}}, "",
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

			// 20 needles of 300 KB, in blocks of 1 MB
			vid, collection := needle.VolumeId(43), ""
			v, err := storage.NewVolume(dir, dir, collection, vid, storage.NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			require.NoError(t, err)
			v.Close()
			require.NoError(t, store.MountVolume(vid, &collection))
			data := map[uint64][]byte{}
			for id := uint64(1); id <= 20; id++ {
				data[id] = make([]byte, 300_000)
				rand.New(rand.NewSource(int64(id))).Read(data[id])
				n := &needle.Needle{Id: types.Uint64ToNeedleId(id), Cookie: 0x1234, Data: data[id], Checksum: needle.NewCRC(data[id])}
				_, err = store.WriteVolumeNeedle(vid, n, false, true)
				require.NoError(t, err)
			}
			require.NoError(t, store.UnmountVolume(vid))

			base := storage.VolumeFileName(dir, collection, int(vid))
			damage := func(file string, at int64, length int) {
				f, err := os.OpenFile(file, os.O_RDWR, 0)
				require.NoError(t, err)
				defer f.Close()
				garbage := make([]byte, length)
				rand.Read(garbage)
				_, err = f.WriteAt(garbage, at)
				require.NoError(t, err)
			}
			datFile, err := os.ReadFile(base + ".dat")
			require.NoError(t, err)
			for _, id := range tc.before {
				damage(base+".dat", int64(bytes.Index(datFile, data[id])+1000), 64)
			}
			ecCtx := erasure_coding.NewDefaultECContext(collection, vid)
			_, err = erasure_coding.WriteEcFiles(base, ecCtx)
			require.NoError(t, err)
			require.NoError(t, erasure_coding.WriteSortedFileFromIdx(base, ".ecx"))
			require.NoError(t, os.WriteFile(base+".ecj", nil, 0o644))
			require.NoError(t, volume_info.SaveVolumeInfo(base+".vif", &volume_server_pb.VolumeInfo{
				Version:     uint32(needle.GetCurrentVersion()),
				DatFileSize: int64(len(datFile)),
				EcShardConfig: &volume_server_pb.EcShardConfig{
					DataShards:   erasure_coding.DataShardsCount,
					ParityShards: erasure_coding.ParityShardsCount,
					BlockSize:    ecCtx.BlockSize,
				},
			}))
			require.NoError(t, os.Remove(base+".dat"))
			require.NoError(t, os.Remove(base+".idx"))
			shards := erasure_coding.DataShardsCount + tc.parityShards
			for shardId := range erasure_coding.TotalShardsCount {
				if shardId >= shards {
					require.NoError(t, os.Remove(base+erasure_coding.ToExt(shardId)))
					continue
				}
				require.NoError(t, store.MountEcShards(collection, vid, erasure_coding.ShardId(shardId), ""))
			}
			ecVolume, found := store.FindEcVolume(vid)
			require.True(t, found)
			for _, id := range tc.after {
				_, _, intervals, err := ecVolume.LocateEcShardNeedle(types.Uint64ToNeedleId(id), ecVolume.Version)
				require.NoError(t, err)
				shardId, offset := ecVolume.IntervalToShardIdAndOffset(intervals[0])
				for _, shard := range append([]int{int(shardId)}, tc.alsoIn...) {
					if tc.onlyId {
						damage(base+erasure_coding.ToExt(shard), offset+types.CookieSize, types.NeedleIdSize)
					} else {
						damage(base+erasure_coding.ToExt(shard), offset+1000, 64)
					}
				}
			}

			_, err = vs.VolumeEcShardsToVolume(context.Background(), &volume_server_pb.VolumeEcShardsToVolumeRequest{VolumeId: uint32(vid), Collection: collection})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.NoFileExists(t, base+".dat")
				return
			}
			require.NoError(t, err)

			for shardId := range shards {
				require.NoError(t, store.UnmountEcShards(vid, erasure_coding.ShardId(shardId), 0))
				require.NoError(t, os.Remove(base+erasure_coding.ToExt(shardId)))
			}
			require.NoError(t, os.Remove(base+".ecx"))
			require.NoError(t, store.MountVolume(vid, &collection))
			for id := range data {
				n := &needle.Needle{Id: types.Uint64ToNeedleId(id), Cookie: 0x1234}
				_, err := store.ReadVolumeNeedle(vid, n, nil, nil)
				if len(tc.before) > 0 && id == tc.before[0] {
					require.Error(t, err, "needle %d", id)
					continue
				}
				require.NoError(t, err, "needle %d", id)
				require.True(t, bytes.Equal(data[id], n.Data), "needle %d", id)
			}
		})
	}
}
