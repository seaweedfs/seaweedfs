package weed_server

import (
	"math"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/require"
)

func TestCopyFileReturnsTheDeleteJournalsOfAllDisks(t *testing.T) {
	journal := func(ids ...types.NeedleId) (content []byte) {
		for _, id := range ids {
			record := make([]byte, types.NeedleIdSize)
			types.NeedleIdToBytes(record, id)
			content = append(content, record...)
		}
		return content
	}
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	vs := &VolumeServer{store: newMultiDiskEcScrubStore(t, dirs...)}
	copyJournal := func(stopOffset uint64) []byte {
		server := &fakeCopyFileServer{}
		require.NoError(t, vs.CopyFile(&volume_server_pb.CopyFileRequest{
			VolumeId:                 7,
			Collection:               "c",
			Ext:                      ".ecj",
			CompactionRevision:       math.MaxUint32,
			StopOffset:               stopOffset,
			IsEcVolume:               true,
			IgnoreSourceFileNotFound: true,
		}, server))
		return server.sent
	}
	require.Empty(t, copyJournal(math.MaxInt64))

	write := func(dir string, content []byte) {
		require.NoError(t, os.WriteFile(erasure_coding.EcShardFileName("c", dir, 7)+".ecj", content, 0o644))
	}
	write(dirs[0], append(journal(5, 1), 9, 9, 9)) // a torn record at its end
	write(dirs[1], journal(3, 1))
	require.Equal(t, journal(1, 3, 5), copyJournal(math.MaxInt64))

	write(dirs[2], nil)
	require.Equal(t, journal(1, 3, 5), copyJournal(math.MaxInt64))
	require.Equal(t, journal(1, 3), copyJournal(2*types.NeedleIdSize))

	for _, dir := range dirs {
		require.NoError(t, os.Chtimes(erasure_coding.EcShardFileName("c", dir, 7)+".ecj", time.Unix(0, 0), time.Unix(0, 0)))
	}
	require.Equal(t, journal(1, 3, 5), copyJournal(math.MaxInt64))
}
