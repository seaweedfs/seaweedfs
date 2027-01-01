package storage

import (
	"os"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/syndtr/goleveldb/leveldb"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// A vacuum has swapped the files when the index database fails. The volume goes on with
// its index in memory, and the next vacuum builds the database again.
func TestVacuumWhoseIndexFailsAfterTheSwap(t *testing.T) {
	for name, breakIndex := range map[string]func(t *testing.T, v *Volume){
		"no database": func(t *testing.T, v *Volume) {
			require.NoError(t, os.RemoveAll(v.FileName(".cpldb")))
		},
		"database in use": func(t *testing.T, v *Volume) {
			if runtime.GOOS == "windows" {
				t.Skip("the files of an open database cannot be renamed")
			}
			db, err := leveldb.OpenFile(v.FileName(".cpldb"), nil)
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() })
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			open := func() *Volume {
				v, err := NewVolume(dir, dir, "", 1, NeedleMapLevelDb, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
				require.NoError(t, err)
				return v
			}
			v := open()
			defer func() { v.Close() }()
			write := func(id uint64) {
				t.Helper()
				_, _, _, err := v.writeNeedle2(newRandomNeedle(id), true, false, false)
				require.NoError(t, err)
			}
			remove := func(id uint64) {
				t.Helper()
				_, err := v.deleteNeedle2(newEmptyNeedle(id), false)
				require.NoError(t, err)
			}
			expect := func(ids ...uint64) {
				t.Helper()
				var found []uint64
				for id := uint64(1); id <= 5; id++ {
					if _, err := v.readNeedle(newEmptyNeedle(id), nil, nil); err == nil {
						found = append(found, id)
					}
				}
				require.Equal(t, ids, found)
				require.False(t, v.IsReadOnly())
			}

			write(1)
			write(2)
			write(3)
			remove(1)
			require.NoError(t, v.CompactByIndex(nil))
			breakIndex(t, v)
			require.NoError(t, v.CommitCompact())

			require.IsType(t, &NeedleMap{}, v.nm)
			require.NoDirExists(t, v.FileName(".ldb"))
			expect(2, 3)
			write(4)
			remove(2)
			expect(3, 4)

			require.NoError(t, v.CompactByIndex(nil))
			require.NoError(t, v.CommitCompact())
			require.IsType(t, &LevelDbNeedleMap{}, v.nm)
			write(5)
			expect(3, 4, 5)
			v.Close()
			v = open()
			expect(3, 4, 5)
		})
	}
}
