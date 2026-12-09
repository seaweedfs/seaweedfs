//go:build !windows

package weed_server

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func TestVolumeEcShardsGenerate_EcxUnpublishedWhileShardsEncode(t *testing.T) {
	store := newVolumeCopyTestStore(t, t.TempDir())
	vs := &VolumeServer{store: store}
	const vid = needle.VolumeId(33)
	v := addEcGenerateTestVolume(t, store, vid)

	// A FIFO in place of the .dat blocks the shard encode when it opens the
	// .dat, which is after the .ecx has been written.
	datPath := v.DataFileName() + ".dat"
	require.NoError(t, os.Rename(datPath, datPath+".moved"))
	require.NoError(t, syscall.Mkfifo(datPath, 0o644))
	unblock := func() {
		if w, err := os.OpenFile(datPath, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			w.Close()
		}
	}
	t.Cleanup(unblock)

	done := make(chan error, 1)
	go func() {
		_, err := vs.VolumeEcShardsGenerate(context.Background(), &volume_server_pb.VolumeEcShardsGenerateRequest{VolumeId: uint32(vid)})
		done <- err
	}()

	require.Eventually(t, func() bool {
		_, err := os.Stat(v.IndexFileName() + ".ecx.tmp")
		return err == nil
	}, 10*time.Second, 10*time.Millisecond)
	require.NoFileExists(t, v.IndexFileName()+".ecx")

	deadline := time.Now().Add(10 * time.Second)
	for {
		w, err := os.OpenFile(datPath, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		if err == nil {
			require.NoError(t, w.Close())
			break
		}
		require.ErrorIs(t, err, syscall.ENXIO)
		select {
		case err := <-done:
			t.Fatalf("encode returned before opening the .dat: %v", err)
		default:
		}
		require.True(t, time.Now().Before(deadline), "encode never opened the .dat")
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("encode did not finish after the .dat was unblocked")
	}
	require.NoFileExists(t, v.IndexFileName()+".ecx.tmp")
}
