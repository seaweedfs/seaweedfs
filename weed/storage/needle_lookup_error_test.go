package storage

import (
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// An index that cannot be read does not tell that a file is gone. A read of the file
// answered that it does not exist, a delete that it is done, and a vacuum went on
// without the file.
func TestLookupInAnIndexThatCannotBeRead(t *testing.T) {
	for _, tc := range []struct {
		name      string
		kind      NeedleMapKind
		breakThis func(t *testing.T, v *Volume)
	}{
		{"leveldb", NeedleMapLevelDb, func(t *testing.T, v *Volume) {
			require.NoError(t, v.nm.(*LevelDbNeedleMap).db.Close())
		}},
		{"index file of a read-only volume", NeedleMapInMemory, func(t *testing.T, v *Volume) {
			require.IsType(t, &SortedFileNeedleMap{}, v.nm)
			require.NoError(t, os.Truncate(v.FileName(".sdx"), 0))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			open := func() *Volume {
				v, err := NewVolume(dir, dir, "", 1, tc.kind, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
				require.NoError(t, err)
				return v
			}
			v := open()
			stored := newRandomNeedle(1)
			_, _, _, err := v.writeNeedle2(stored, true, false, false)
			require.NoError(t, err)
			if tc.kind == NeedleMapInMemory {
				require.NoError(t, v.PersistReadOnly(true, false))
				v.Close()
				v = open()
			}
			defer v.Close()

			_, found, err := v.LookupNeedle(2)
			require.NoError(t, err)
			require.False(t, found, "a needle that is not there")
			tc.breakThis(t, v)

			read := func(err error) {
				t.Helper()
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrorNotFound)
			}
			_, err = v.readNeedle(newEmptyNeedle(1), nil, nil)
			read(err)
			_, err = v.ReadNeedleHeader(1, false)
			read(err)
			_, _, err = v.LookupNeedle(1)
			read(err)
			_, err = v.doDeleteRequest(newEmptyNeedle(1))
			require.Error(t, err, "a delete")
			require.Error(t, (&VolumeFileScanner4ReadAll{V: v}).VisitNeedle(stored, int64(super_block.SuperBlockSize), nil, nil), "a scan of all files")

			// The compaction counts what ends it. Another error than one of the disk
			// would end the count of those.
			v.checkReadWriteError(syscall.EIO)
			require.Error(t, (&VolumeFileScanner4Vacuum{v: v}).VisitNeedle(stored, int64(super_block.SuperBlockSize), nil, nil), "a vacuum")
			_, err = v.liveRecordsNotReached(&VolumeFileScanner4Vacuum{v: v})
			require.Error(t, err, "a vacuum of a damaged volume")
			_, failures, _ := v.getIoErrorState()
			require.EqualValues(t, 1, failures)

			if !v.IsReadOnly() {
				datSize, _, err := v.DataBackend.GetStat()
				require.NoError(t, err)
				idxSize := v.nm.IndexFileSize()
				other := newRandomNeedle(1)
				other.Cookie = stored.Cookie + 1
				_, _, _, err = v.writeNeedle2(other, true, false, false)
				require.Error(t, err, "a write with another cookie")
				blob := make([]byte, needle.GetActualSize(stored.Size, v.Version()))
				_, err = v.DataBackend.ReadAt(blob, int64(super_block.SuperBlockSize))
				require.NoError(t, err)
				require.Error(t, v.WriteNeedleBlob(1, blob, stored.Size), "a record of another replica")
				after, _, err := v.DataBackend.GetStat()
				require.NoError(t, err)
				require.Equal(t, datSize, after, "nothing is appended")
				require.Equal(t, idxSize, v.nm.IndexFileSize())
			}
		})
	}
}
