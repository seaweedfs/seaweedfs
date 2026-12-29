package erasure_coding

import (
	"fmt"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/require"
)

// Reads of a shard and of an index count as reads of their disk.
func TestEcReadsAreReadsOfTheirDisk(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(dir+"/7.ec00", make([]byte, 16), 0o644))
	require.NoError(t, os.WriteFile(dir+"/7.ecx", make([]byte, types.NeedleMapEntrySize), 0o644))
	shard, err := NewEcVolumeShard("", dir, "", 7, 0)
	require.NoError(t, err)
	defer shard.Close()
	ecx, err := os.Open(dir + "/7.ecx")
	require.NoError(t, err)
	defer ecx.Close()

	ev := &EcVolume{ecxFile: ecx, ecxFileSize: types.NeedleMapEntrySize, ecxActualDir: dir}

	reads := backend.DiskReadsOf(dir)
	for range backend.MaxDiskReads {
		require.NoError(t, reads.Begin())
	}
	done := make(chan error, 2)
	go func() {
		_, err := shard.ReadAt(make([]byte, 16), 0)
		done <- err
	}()
	go func() {
		_, _, err := ev.FindNeedleFromEcx(0)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("a read did not wait for the others of its disk: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	reads.End()
	require.NoError(t, <-done)
	require.NoError(t, <-done)
}

func TestRefusedReadKeepsTheIoErrorsOfAnEcVolume(t *testing.T) {
	ev := &EcVolume{}
	ev.CheckReadWriteError(syscall.EIO)
	ev.CheckReadWriteError(fmt.Errorf("read: %w", backend.ErrDiskHangs))
	_, count, _ := ev.GetIoErrorState()
	require.EqualValues(t, 1, count)
}

// ec.rebuild deletes the shards that a checksum scrub reports as broken.
func TestChecksumScrubDoesNotBlameShardsOfADiskThatHangs(t *testing.T) {
	hangTime := backend.DiskHangTime
	backend.DiskHangTime = 20 * time.Millisecond
	defer func() { backend.DiskHangTime = hangTime }()
	hanging, good := t.TempDir(), t.TempDir()
	writeRandomDat(t, good+"/7", 1024*1024)
	ctx := &ECContext{DataShards: 10, ParityShards: 4}
	prot, err := WriteEcFiles(good+"/7", ctx)
	require.NoError(t, err)
	ev := &EcVolume{VolumeId: 7, ECContext: ctx, bitrot: prot, bitrotStatus: BitrotOn}
	for id := ShardId(0); id < TotalShardsCount; id++ {
		dir, ext := good, ToExt(int(id))
		if id == 0 {
			dir = hanging
			require.NoError(t, os.Rename(good+"/7"+ext, hanging+"/7"+ext))
		}
		shard, err := NewEcVolumeShard("", dir, "", 7, id)
		require.NoError(t, err)
		defer shard.Close()
		ev.Shards = append(ev.Shards, shard)
	}
	reads := backend.DiskReadsOf(hanging)
	for range backend.MaxDiskReads {
		require.NoError(t, reads.Begin())
		defer reads.End()
	}

	_, broken, errs := ev.ChecksumScrub()
	require.Empty(t, broken)
	require.Len(t, errs, 1)
	require.ErrorIs(t, errs[0], backend.ErrDiskHangs)

	corruptOneByte(t, good+"/7"+ToExt(5))
	_, broken, _ = ev.ChecksumScrub()
	require.Len(t, broken, 1)
	require.EqualValues(t, 5, broken[0].ShardId)

	// The other shards still tell that the checksum of a shard is wrong, not the shard.
	shardChecksums(prot, 6).BlockCrc32C[0] ^= 1
	_, broken, _ = ev.ChecksumScrub()
	require.Len(t, broken, 1)
	require.EqualValues(t, 5, broken[0].ShardId)
}
