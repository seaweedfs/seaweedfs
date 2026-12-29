package weed_server

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func newServerWithAFailingAndAWorkingDisk(t *testing.T) (vs *VolumeServer, store *storage.Store, failing, working string) {
	tempDir := t.TempDir()
	failing, working = filepath.Join(tempDir, "failing"), filepath.Join(tempDir, "working")
	require.NoError(t, os.MkdirAll(failing, 0o755))
	require.NoError(t, os.MkdirAll(working, 0o755))
	store = storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{failing, working}, []int32{100, 100}, []util.MinFreeSpace{{}, {}}, "",
		storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType, types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	st, err := storage.NewState(t.TempDir())
	require.NoError(t, err)
	store.State = st
	return &VolumeServer{store: store}, store, failing, working
}

// The shard of a failing disk is rebuilt and served from another disk of the
// same server, which reads nothing from the failing one.
func TestVolumeEcShardsRebuild_LeavesOutAnUnavailableDisk(t *testing.T) {
	vs, store, failing, working := newServerWithAFailingAndAWorkingDisk(t)

	const collection, vid = "col", needle.VolumeId(42)
	onFailing := erasure_coding.EcShardFileName(collection, failing, int(vid))
	onWorking := erasure_coding.EcShardFileName(collection, working, int(vid))
	dat := make([]byte, 7000)
	_, err := rand.Read(dat)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(onWorking+".dat", dat, 0o644))
	prot, err := erasure_coding.WriteEcFiles(onWorking, nil)
	require.NoError(t, err)
	require.NoError(t, erasure_coding.SaveBitrotSidecar(erasure_coding.BitrotSidecarPath(onWorking, 0), prot))
	for _, base := range []string{onFailing, onWorking} {
		require.NoError(t, os.WriteFile(base+".ecx", make([]byte, 16), 0o644))
	}
	shardName := erasure_coding.ToExt(0)
	original, err := os.ReadFile(onWorking + shardName)
	require.NoError(t, err)
	require.NoError(t, os.Rename(onWorking+shardName, onFailing+shardName))
	require.NoError(t, store.MountEcShards(collection, vid, 0, ""))

	require.NoError(t, os.Rename(failing, failing+".gone"))
	store.Locations[0].CheckDiskSpace(stats.DiskIOProbeConfig{MaxStatFailures: 1})
	require.True(t, store.Locations[0].IsUnavailable())

	resp, err := vs.VolumeEcShardsRebuild(context.Background(), &volume_server_pb.VolumeEcShardsRebuildRequest{
		VolumeId:   uint32(vid),
		Collection: collection,
	})
	require.NoError(t, err)
	require.Equal(t, []uint32{0}, resp.RebuiltShardIds)

	diskId, shard, found := store.FindEcShard(vid, 0)
	require.True(t, found)
	require.Equal(t, uint32(1), diskId, "disk the rebuilt shard is served from")
	buf := make([]byte, shard.Size())
	_, err = shard.ReadAt(buf, 0)
	require.NoError(t, err)
	require.True(t, bytes.Equal(original, buf))

	// The only index is on the failing disk: nothing can be rebuilt, which must
	// not pass for nothing to rebuild.
	require.NoError(t, os.Remove(onWorking+".ecx"))
	_, err = vs.VolumeEcShardsRebuild(context.Background(), &volume_server_pb.VolumeEcShardsRebuildRequest{
		VolumeId:   uint32(vid),
		Collection: collection,
	})
	require.ErrorContains(t, err, failing)

	// nor does the failing disk take a shard when the caller names it
	store.Locations[0], store.Locations[1] = store.Locations[1], store.Locations[0]
	vs.AllowUntrustedRemoteEndpoints = true
	_, err = vs.VolumeEcShardsCopy(context.Background(), &volume_server_pb.VolumeEcShardsCopyRequest{
		VolumeId: uint32(vid), Collection: collection, ShardIds: []uint32{1}, DiskId: 1, SourceDataNode: "127.0.0.1:1.1",
	})
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
}

// A sidecar on a failing disk is not read, so the rebuild cannot tell that the
// volume has none and must not write a new one over it.
func TestVolumeEcShardsRebuild_NoBitrotBackfillPastAnUnavailableDisk(t *testing.T) {
	vs, store, failing, working := newServerWithAFailingAndAWorkingDisk(t)

	const collection, vid = "col", needle.VolumeId(43)
	onFailing := erasure_coding.EcShardFileName(collection, failing, int(vid))
	onWorking := erasure_coding.EcShardFileName(collection, working, int(vid))
	dat := make([]byte, 7000)
	_, err := rand.Read(dat)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(onWorking+".dat", dat, 0o644))
	prot, err := erasure_coding.WriteEcFiles(onWorking, nil)
	require.NoError(t, err)
	require.NoError(t, erasure_coding.SaveBitrotSidecar(erasure_coding.BitrotSidecarPath(onFailing, 0), prot))
	require.NoError(t, os.WriteFile(onWorking+".ecx", make([]byte, 16), 0o644))
	shardName := erasure_coding.ToExt(0)
	require.NoError(t, os.Rename(onWorking+shardName, onFailing+shardName))

	require.NoError(t, os.Rename(failing, failing+".gone"))
	store.Locations[0].CheckDiskSpace(stats.DiskIOProbeConfig{MaxStatFailures: 1})
	require.True(t, store.Locations[0].IsUnavailable())
	require.NoError(t, os.Rename(failing+".gone", failing))

	resp, err := vs.VolumeEcShardsRebuild(context.Background(), &volume_server_pb.VolumeEcShardsRebuildRequest{
		VolumeId:   uint32(vid),
		Collection: collection,
	})
	require.NoError(t, err)
	require.Equal(t, []uint32{0}, resp.RebuiltShardIds)
	require.NoFileExists(t, erasure_coding.BitrotSidecarPath(onWorking, 0))
}

// The rebuild checks its inputs against a sidecar that only the failing disk
// had, as the volume mounted from that disk has it in memory.
func TestVolumeEcShardsRebuild_ChecksAgainstTheSidecarOfAnUnavailableDisk(t *testing.T) {
	vs, store, failing, working := newServerWithAFailingAndAWorkingDisk(t)

	const collection, vid = "col", needle.VolumeId(44)
	onFailing := erasure_coding.EcShardFileName(collection, failing, int(vid))
	onWorking := erasure_coding.EcShardFileName(collection, working, int(vid))
	dat := make([]byte, 7000)
	_, err := rand.Read(dat)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(onWorking+".dat", dat, 0o644))
	prot, err := erasure_coding.WriteEcFiles(onWorking, nil)
	require.NoError(t, err)
	require.NoError(t, erasure_coding.SaveBitrotSidecar(erasure_coding.BitrotSidecarPath(onFailing, 0), prot))
	for _, base := range []string{onFailing, onWorking} {
		require.NoError(t, os.WriteFile(base+".ecx", make([]byte, 16), 0o644))
	}
	var originals [2][]byte
	for i := range originals {
		originals[i], err = os.ReadFile(onWorking + erasure_coding.ToExt(i))
		require.NoError(t, err)
	}
	require.NoError(t, os.Rename(onWorking+erasure_coding.ToExt(0), onFailing+erasure_coding.ToExt(0)))
	require.NoError(t, store.MountEcShards(collection, vid, 0, ""))

	require.NoError(t, os.Rename(failing, failing+".gone"))
	store.Locations[0].CheckDiskSpace(stats.DiskIOProbeConfig{MaxStatFailures: 1})
	require.True(t, store.Locations[0].IsUnavailable())
	// A mount reloads the sidecar of every mounted runtime; the one of the
	// disk that is gone keeps what it had.
	_, err = vs.VolumeEcShardsMount(context.Background(), &volume_server_pb.VolumeEcShardsMountRequest{
		VolumeId: uint32(vid), Collection: collection, ShardIds: []uint32{1},
	})
	require.NoError(t, err)
	rebuild := func() error {
		_, err := vs.VolumeEcShardsRebuild(context.Background(), &volume_server_pb.VolumeEcShardsRebuildRequest{
			VolumeId: uint32(vid), Collection: collection,
		})
		return err
	}
	corrupt := func(shardId int) {
		name := onWorking + erasure_coding.ToExt(shardId)
		shard, err := os.ReadFile(name)
		require.NoError(t, err)
		shard[0] ^= 0xff
		require.NoError(t, os.WriteFile(name, shard, 0o644))
	}

	// More shards disagree with the sidecar than can be corrupt: it is not kept.
	for shardId := 1; shardId <= 5; shardId++ {
		corrupt(shardId)
	}
	require.ErrorContains(t, rebuild(), "suspect")
	require.NoFileExists(t, erasure_coding.BitrotSidecarPath(onWorking, 0))
	for shardId := 2; shardId <= 5; shardId++ {
		corrupt(shardId) // back to what it was
	}

	require.NoError(t, rebuild())
	for i, original := range originals {
		rebuilt, err := os.ReadFile(onWorking + erasure_coding.ToExt(i))
		require.NoError(t, err)
		require.True(t, bytes.Equal(original, rebuilt), "shard %d", i)
	}
	kept, err := erasure_coding.LoadBitrotSidecar(erasure_coding.BitrotSidecarPath(onWorking, 0))
	require.NoError(t, err)
	require.True(t, proto.Equal(prot, kept))
}

// A sidecar that a working disk cannot look at is not read by the rebuild: the
// one in memory takes its place, or nothing does and the rebuild fails.
func TestVolumeEcShardsRebuild_ASidecarThatCannotBeLookedAtIsNotOne(t *testing.T) {
	vs, store, failing, working := newServerWithAFailingAndAWorkingDisk(t)

	const collection, vid = "col", needle.VolumeId(45)
	onFailing := erasure_coding.EcShardFileName(collection, failing, int(vid))
	onWorking := erasure_coding.EcShardFileName(collection, working, int(vid))
	dat := make([]byte, 7000)
	_, err := rand.Read(dat)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(onWorking+".dat", dat, 0o644))
	prot, err := erasure_coding.WriteEcFiles(onWorking, nil)
	require.NoError(t, err)
	require.NoError(t, erasure_coding.SaveBitrotSidecar(erasure_coding.BitrotSidecarPath(onFailing, 0), prot))
	for _, base := range []string{onFailing, onWorking} {
		require.NoError(t, os.WriteFile(base+".ecx", make([]byte, 16), 0o644))
	}
	require.NoError(t, os.Rename(onWorking+erasure_coding.ToExt(0), onFailing+erasure_coding.ToExt(0)))
	require.NoError(t, store.MountEcShards(collection, vid, 0, ""))

	// A link to itself: stat fails with an error other than "not there".
	sidecar := erasure_coding.BitrotSidecarPath(onWorking, 0)
	if err := os.Symlink(sidecar, sidecar); err != nil {
		t.Skipf("symlink: %v", err)
	}
	shard, err := os.ReadFile(onWorking + erasure_coding.ToExt(1))
	require.NoError(t, err)
	shard[0] ^= 0xff
	require.NoError(t, os.WriteFile(onWorking+erasure_coding.ToExt(1), shard, 0o644))
	require.NoError(t, os.Rename(failing, failing+".gone"))
	store.Locations[0].CheckDiskSpace(stats.DiskIOProbeConfig{MaxStatFailures: 1})
	require.True(t, store.Locations[0].IsUnavailable())

	resp, err := vs.VolumeEcShardsRebuild(context.Background(), &volume_server_pb.VolumeEcShardsRebuildRequest{
		VolumeId: uint32(vid), Collection: collection,
	})
	require.NoError(t, err)
	// The corrupt shard is found against the sidecar and regenerated too.
	require.ElementsMatch(t, []uint32{0, 1}, resp.RebuiltShardIds)
}

// A volume whose sidecar was found malformed is not rebuilt unverified because
// the disk that has the sidecar was left out.
func TestVolumeEcShardsRebuild_RefusesTheMalformedSidecarOfAnUnavailableDisk(t *testing.T) {
	vs, store, failing, working := newServerWithAFailingAndAWorkingDisk(t)

	const collection, vid = "col", needle.VolumeId(46)
	onFailing := erasure_coding.EcShardFileName(collection, failing, int(vid))
	onWorking := erasure_coding.EcShardFileName(collection, working, int(vid))
	dat := make([]byte, 7000)
	_, err := rand.Read(dat)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(onWorking+".dat", dat, 0o644))
	_, err = erasure_coding.WriteEcFiles(onWorking, nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(erasure_coding.BitrotSidecarPath(onFailing, 0), []byte("not a sidecar"), 0o644))
	for _, base := range []string{onFailing, onWorking} {
		require.NoError(t, os.WriteFile(base+".ecx", make([]byte, 16), 0o644))
		// with a .vif the volume mounts without the sidecar
		require.NoError(t, volume_info.SaveVolumeInfo(base+".vif", &volume_server_pb.VolumeInfo{
			Version:       uint32(needle.Version3),
			EcShardConfig: &volume_server_pb.EcShardConfig{DataShards: 10, ParityShards: 4},
		}))
	}
	require.NoError(t, os.Rename(onWorking+erasure_coding.ToExt(0), onFailing+erasure_coding.ToExt(0)))
	require.NoError(t, store.MountEcShards(collection, vid, 0, ""))

	require.NoError(t, os.Rename(failing, failing+".gone"))
	store.Locations[0].CheckDiskSpace(stats.DiskIOProbeConfig{MaxStatFailures: 1})
	require.True(t, store.Locations[0].IsUnavailable())
	// A mount reloads the sidecar of every mounted runtime; what the one of the
	// disk that is gone found stays.
	_, err = vs.VolumeEcShardsMount(context.Background(), &volume_server_pb.VolumeEcShardsMountRequest{
		VolumeId: uint32(vid), Collection: collection, ShardIds: []uint32{1},
	})
	require.NoError(t, err)

	request := &volume_server_pb.VolumeEcShardsRebuildRequest{VolumeId: uint32(vid), Collection: collection}
	_, err = vs.VolumeEcShardsRebuild(context.Background(), request)
	require.ErrorContains(t, err, "malformed")
	require.NoFileExists(t, onWorking+erasure_coding.ToExt(0))

	request.UnsafeIgnoreSidecar = true
	_, err = vs.VolumeEcShardsRebuild(context.Background(), request)
	require.NoError(t, err)
}

// A rebuild that wrote a shard and then failed has not repointed the mount; the
// next one finds the shard there and does not rebuild it again.
func TestVolumeEcShardsRebuild_ServesAShardThatAnEarlierRebuildWrote(t *testing.T) {
	vs, store, failing, working := newServerWithAFailingAndAWorkingDisk(t)

	const collection, vid = "col", needle.VolumeId(47)
	onFailing := erasure_coding.EcShardFileName(collection, failing, int(vid))
	onWorking := erasure_coding.EcShardFileName(collection, working, int(vid))
	dat := make([]byte, 7000)
	_, err := rand.Read(dat)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(onWorking+".dat", dat, 0o644))
	_, err = erasure_coding.WriteEcFiles(onWorking, nil)
	require.NoError(t, err)
	for _, base := range []string{onFailing, onWorking} {
		require.NoError(t, os.WriteFile(base+".ecx", make([]byte, 16), 0o644))
	}
	shard, err := os.ReadFile(onWorking + erasure_coding.ToExt(0))
	require.NoError(t, err)
	require.NoError(t, os.Rename(onWorking+erasure_coding.ToExt(0), onFailing+erasure_coding.ToExt(0)))
	require.NoError(t, store.MountEcShards(collection, vid, 0, ""))
	require.NoError(t, os.WriteFile(onWorking+erasure_coding.ToExt(0), shard, 0o644))

	require.NoError(t, os.Rename(failing, failing+".gone"))
	store.Locations[0].CheckDiskSpace(stats.DiskIOProbeConfig{MaxStatFailures: 1})
	require.True(t, store.Locations[0].IsUnavailable())

	resp, err := vs.VolumeEcShardsRebuild(context.Background(), &volume_server_pb.VolumeEcShardsRebuildRequest{
		VolumeId: uint32(vid), Collection: collection,
	})
	require.NoError(t, err)
	require.Empty(t, resp.RebuiltShardIds)
	require.Empty(t, store.Locations[0].MountedEcShardIds(vid))
	require.Equal(t, []erasure_coding.ShardId{0}, store.Locations[1].MountedEcShardIds(vid))
}
