package weed_server

import (
	"bytes"
	"context"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// The .ecx makes the shards mountable, and the .vif says how to read them.
func TestVolumeEcShardsGenerate_EcxPublishedAfterVif(t *testing.T) {
	store := newVolumeCopyTestStore(t, t.TempDir())
	vs := &VolumeServer{store: store}
	const vid = needle.VolumeId(34)
	v := addEcGenerateTestVolume(t, store, vid)

	renames, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
	require.NoError(t, err)
	defer syscall.Close(renames)
	_, err = syscall.InotifyAddWatch(renames, filepath.Dir(v.DataFileName()), syscall.IN_MOVED_TO)
	require.NoError(t, err)

	_, err = vs.VolumeEcShardsGenerate(context.Background(), &volume_server_pb.VolumeEcShardsGenerateRequest{VolumeId: uint32(vid)})
	require.NoError(t, err)

	events := make([]byte, 4096)
	n, err := syscall.Read(renames, events)
	require.NoError(t, err)
	vif, ecx := bytes.Index(events[:n], []byte("34.vif\x00")), bytes.Index(events[:n], []byte("34.ecx\x00"))
	require.NotEqual(t, -1, vif)
	require.Less(t, vif, ecx, "the .ecx got its name before the .vif was written")
}
