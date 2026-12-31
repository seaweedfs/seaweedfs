package weed_server

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A node-wide scrub reads the volume list without holding anything across the
// scan, so the set is free to change under it: the heartbeat drops a volume
// that reported an I/O error, and a delete or an unmount can land between two
// volumes. Failing the RPC there discards every result gathered so far and
// leaves every later volume unscrubbed, so an id that came from the node's own
// listing is skipped instead.
func TestScrubVolumeSkipsVanishedVolumeAndScrubsTheRest(t *testing.T) {
	present := needle.VolumeId(1)
	vs, _ := newMaintenanceModeServer(t, present, "")

	// Absent first: if the handler still aborted, the present volume behind it
	// would never be scrubbed.
	res, err := vs.scrubVolumes(context.Background(),
		&volume_server_pb.ScrubVolumeRequest{Mode: volume_server_pb.VolumeScrubMode_INDEX},
		[]needle.VolumeId{needle.VolumeId(17), present}, false)
	require.NoError(t, err, "a volume that disappeared from the node's own listing must not fail the scrub")
	assert.Equal(t, uint64(1), res.GetTotalVolumes(), "the volume behind the vanished one must still be scrubbed")
}

// A caller who names a volume that is not here gets told, unchanged.
func TestScrubVolumeFailsOnExplicitlyRequestedMissingVolume(t *testing.T) {
	vs, _ := newMaintenanceModeServer(t, needle.VolumeId(1), "")

	_, err := vs.scrubVolumes(context.Background(),
		&volume_server_pb.ScrubVolumeRequest{Mode: volume_server_pb.VolumeScrubMode_INDEX},
		[]needle.VolumeId{needle.VolumeId(17)}, true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "volume id 17 not found")
}

// A scrub names the needles whose reads fail, so that they can be written again.
func TestScrubVolumeNamesDamagedNeedles(t *testing.T) {
	vid := needle.VolumeId(1)
	vs, _ := newMaintenanceModeServer(t, vid, "")
	v := vs.store.GetVolume(vid)
	var sizes []types.Size
	for id := types.NeedleId(1); id <= 3; id++ {
		n := &needle.Needle{Id: id, Data: []byte("the content of a needle")}
		n.Checksum = needle.NewCRC(n.Data)
		_, err := vs.store.WriteVolumeNeedle(vid, n, true, false)
		require.NoError(t, err)
		sizes = append(sizes, n.Size)
	}
	content, err := os.ReadFile(v.FileName(".dat"))
	require.NoError(t, err)
	at := bytes.Index(content, []byte("the content")) // of needle 1
	_, err = v.DataBackend.WriteAt([]byte("X"), int64(at))
	require.NoError(t, err)

	for mode, want := range map[volume_server_pb.VolumeScrubMode][]string{
		volume_server_pb.VolumeScrubMode_FULL:  {fmt.Sprintf("needle 1 of volume 1, size %d", sizes[0])},
		volume_server_pb.VolumeScrubMode_INDEX: nil,
	} {
		res, err := vs.scrubVolumes(context.Background(), &volume_server_pb.ScrubVolumeRequest{Mode: mode}, []needle.VolumeId{vid}, true)
		require.NoError(t, err)
		var got []string
		for _, n := range res.BrokenNeedles {
			got = append(got, fmt.Sprintf("needle %d of volume %d, size %d", n.NeedleId, n.VolumeId, n.Size))
		}
		assert.Equal(t, want, got, mode)
		assert.EqualValues(t, 3, res.TotalFiles, mode)
	}

	// no needle can be read from such a volume, so this must not look like an intact one
	v.MarkUnavailable("disk failed")
	res, err := vs.scrubVolumes(context.Background(), &volume_server_pb.ScrubVolumeRequest{Mode: volume_server_pb.VolumeScrubMode_FULL}, []needle.VolumeId{vid}, true)
	require.NoError(t, err)
	assert.Empty(t, res.BrokenNeedles)
	assert.EqualValues(t, 0, res.TotalFiles)
	assert.Equal(t, []uint32{1}, res.BrokenVolumeIds)
	assert.Contains(t, strings.Join(res.Details, "; "), "disk failed")
}

// A lookup that fails does not tell whether reads get the damaged record, so this must
// not look like an intact volume either.
func TestScrubVolumeOfAnIndexThatCannotBeRead(t *testing.T) {
	vid := needle.VolumeId(1)
	vs, _ := newMaintenanceModeServer(t, vid, "")
	n := &needle.Needle{Id: 1, Data: []byte("the content of a needle")}
	n.Checksum = needle.NewCRC(n.Data)
	_, err := vs.store.WriteVolumeNeedle(vid, n, true, false)
	require.NoError(t, err)
	content, err := os.ReadFile(vs.store.GetVolume(vid).FileName(".dat"))
	require.NoError(t, err)
	_, err = vs.store.GetVolume(vid).DataBackend.WriteAt([]byte("X"), int64(bytes.Index(content, []byte("the content"))))
	require.NoError(t, err)
	// mounted read-only, it looks needles up in the .sdx
	require.NoError(t, vs.store.MarkVolumeReadonly(vid, false, true))
	require.NoError(t, vs.store.UnmountVolume(vid))
	require.NoError(t, vs.store.MountVolume(vid, nil))

	scrub := func() *volume_server_pb.ScrubVolumeResponse {
		res, err := vs.scrubVolumes(context.Background(), &volume_server_pb.ScrubVolumeRequest{Mode: volume_server_pb.VolumeScrubMode_FULL}, []needle.VolumeId{vid}, true)
		require.NoError(t, err)
		assert.Equal(t, []uint32{1}, res.BrokenVolumeIds)
		return res
	}
	res := scrub()
	assert.Len(t, res.BrokenNeedles, 1)
	assert.EqualValues(t, 1, res.TotalFiles)

	require.NoError(t, os.Truncate(vs.store.GetVolume(vid).FileName(".sdx"), 0))
	res = scrub()
	assert.Empty(t, res.BrokenNeedles)
	assert.EqualValues(t, 0, res.TotalFiles)
	assert.Contains(t, strings.Join(res.Details, "; "), "look up needle")
}

// newEcScrubServer mounts one EC shard (plus the shared index) so FindEcVolume
// resolves, which is all an INDEX-mode scrub needs.
func newEcScrubServer(t *testing.T, vid needle.VolumeId, collection string) *VolumeServer {
	t.Helper()
	dir := t.TempDir()
	store := newTraversalTestStore(dir)
	t.Cleanup(store.Close)

	base := erasure_coding.EcShardFileName(collection, dir, int(vid))
	require.NoError(t, os.WriteFile(base+".ecx", make([]byte, types.NeedleMapEntrySize), 0o644))
	require.NoError(t, os.WriteFile(base+".ecj", nil, 0o644))
	require.NoError(t, os.WriteFile(base+erasure_coding.ToExt(0), []byte("s"), 0o644))
	require.NoError(t, store.MountEcShards(collection, vid, 0, types.HardDriveType.String()))

	return &VolumeServer{store: store}
}

// Same rule for EC volumes, which the heartbeat also expires under a store
// write: delete_expired_ec_volumes destroys a volume whose destroy time has
// passed, and volume_ec_shards_delete unmounts one on demand.
func TestScrubEcVolumeSkipsVanishedVolumeAndScrubsTheRest(t *testing.T) {
	present := needle.VolumeId(77)
	vs := newEcScrubServer(t, present, "ec-scrub")

	res, err := vs.scrubEcVolumes(
		&volume_server_pb.ScrubEcVolumeRequest{Mode: volume_server_pb.VolumeScrubMode_INDEX},
		[]needle.VolumeId{needle.VolumeId(17), present}, false)
	require.NoError(t, err, "an EC volume that disappeared from the node's own listing must not fail the scrub")
	assert.Equal(t, uint64(1), res.GetTotalVolumes(), "the EC volume behind the vanished one must still be scrubbed")
}

func TestScrubEcVolumeFailsOnExplicitlyRequestedMissingVolume(t *testing.T) {
	vs := newEcScrubServer(t, needle.VolumeId(77), "ec-scrub")

	_, err := vs.scrubEcVolumes(
		&volume_server_pb.ScrubEcVolumeRequest{Mode: volume_server_pb.VolumeScrubMode_INDEX},
		[]needle.VolumeId{needle.VolumeId(17)}, true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "EC volume id 17 not found")
}
