package weed_server

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func addEcGenerateTestVolume(t *testing.T, store *storage.Store, vid needle.VolumeId) *storage.Volume {
	t.Helper()
	require.NoError(t, store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	for i := 1; i <= 3; i++ {
		data := []byte(fmt.Sprintf("needle-%d", i))
		_, err := store.WriteVolumeNeedle(vid, &needle.Needle{Id: types.NeedleId(i), Cookie: 7, Data: data, Checksum: needle.NewCRC(data)}, true, false)
		require.NoError(t, err)
	}
	return store.GetVolume(vid)
}

func TestVolumeEcShardsGenerate_PublishesStagedEcx(t *testing.T) {
	store := newVolumeCopyTestStore(t, t.TempDir())
	vs := &VolumeServer{store: store}
	const vid = needle.VolumeId(31)
	v := addEcGenerateTestVolume(t, store, vid)

	_, err := vs.VolumeEcShardsGenerate(context.Background(), &volume_server_pb.VolumeEcShardsGenerateRequest{VolumeId: uint32(vid)})
	require.NoError(t, err)

	fi, err := os.Stat(v.IndexFileName() + ".ecx")
	require.NoError(t, err)
	require.Equal(t, int64(3*types.NeedleMapEntrySize), fi.Size())
	require.NoFileExists(t, v.IndexFileName()+".ecx.tmp")
	for i := 0; i < erasure_coding.TotalShardsCount; i++ {
		require.FileExists(t, v.DataFileName()+erasure_coding.ToExt(i))
	}
}

func TestVolumeEcShardsGenerate_FailedEncodeLeavesNoEcx(t *testing.T) {
	store := newVolumeCopyTestStore(t, t.TempDir())
	vs := &VolumeServer{store: store}
	const vid = needle.VolumeId(32)
	v := addEcGenerateTestVolume(t, store, vid)

	// The .ecx is staged before the shards; losing the .dat makes the shard
	// encode fail after that point.
	require.NoError(t, os.Rename(v.DataFileName()+".dat", v.DataFileName()+".dat.moved"))
	t.Cleanup(func() { os.Rename(v.DataFileName()+".dat.moved", v.DataFileName()+".dat") })

	_, err := vs.VolumeEcShardsGenerate(context.Background(), &volume_server_pb.VolumeEcShardsGenerateRequest{VolumeId: uint32(vid)})
	require.Error(t, err)

	require.NoFileExists(t, v.IndexFileName()+".ecx")
	require.NoFileExists(t, v.IndexFileName()+".ecx.tmp")
	for i := 0; i < erasure_coding.TotalShardsCount; i++ {
		require.NoFileExists(t, v.DataFileName()+erasure_coding.ToExt(i))
	}
}
