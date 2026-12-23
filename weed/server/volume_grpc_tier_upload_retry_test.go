package weed_server

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

// A repeated tier-up succeeds only once the .vif rename is durable: the caller
// goes on to copy the .vif to the other replicas.
func TestTierUploadRetryReportsAVifThatIsNotDurable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no directory fsync")
	}
	store := tierUploadForDeletes(t, "001")
	dir := filepath.Dir(store.GetVolume(1).FileName(".vif"))
	retry := func() error {
		return (&VolumeServer{store: store}).VolumeTierMoveDatToRemote(&volume_server_pb.VolumeTierMoveDatToRemoteRequest{
			VolumeId: 1, DestinationBackendName: tierTimestampTestBackendName,
		}, &discardServerStream[volume_server_pb.VolumeTierMoveDatToRemoteResponse]{})
	}

	// Write and search only, so the sync cannot open the directory.
	require.NoError(t, os.Chmod(dir, 0o300))
	t.Cleanup(func() { os.Chmod(dir, 0o755) })
	if d, err := os.Open(dir); err == nil {
		d.Close()
		t.Skip("running as root")
	}
	require.Error(t, retry())

	require.NoError(t, os.Chmod(dir, 0o755))
	require.NoError(t, retry())
}
