package storage

import (
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// failingDisk has the files of a database, and fails every write if err is set.
type failingDisk struct {
	storage.Storage
	err error
}

type failingFile struct {
	storage.Writer
	disk *failingDisk
}

func (d *failingDisk) Create(fd storage.FileDesc) (storage.Writer, error) {
	if d.err != nil {
		return nil, d.err
	}
	w, err := d.Storage.Create(fd)
	return failingFile{w, d}, err
}

func (f failingFile) Write(p []byte) (int, error) {
	if f.disk.err != nil {
		return 0, f.disk.err
	}
	return f.Writer.Write(p)
}

// levelDbVolume is a volume with its index in LevelDB.
type levelDbVolume struct {
	*testing.T
	*Volume
	ldbTimeout int64
}

func newLevelDbVolume(t *testing.T, ldbTimeout int64) *levelDbVolume {
	v := &levelDbVolume{T: t, ldbTimeout: ldbTimeout}
	t.Cleanup(func() { openLevelDb = leveldb.OpenFile })
	require.NoError(t, v.load(t.TempDir()))
	return v
}

func (v *levelDbVolume) load(dir string) (err error) {
	v.Volume, err = NewVolume(dir, dir, "", 1, NeedleMapLevelDb, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, v.ldbTimeout)
	if err == nil {
		v.Cleanup(v.Volume.Close)
	}
	return err
}

func (v *levelDbVolume) reload() {
	v.Helper()
	v.Volume.Close()
	require.NoError(v, v.load(v.dir))
}

// diskFails has every write to a database fail from here on, or none if errno is 0.
func (v *levelDbVolume) diskFails(errno syscall.Errno) {
	v.Helper()
	if errno == 0 {
		openLevelDb = leveldb.OpenFile
		return
	}
	err := &os.PathError{Op: "write", Path: "a file of the database", Err: errno}
	openLevelDb = func(string, *opt.Options) (*leveldb.DB, error) { return nil, err }
	disk := &failingDisk{Storage: storage.NewMemStorage()}
	db, openErr := leveldb.Open(disk, nil)
	require.NoError(v, openErr)
	m := v.nm.(*LevelDbNeedleMap)
	rows := m.db.NewIterator(nil, nil)
	for rows.Next() {
		require.NoError(v, db.Put(rows.Key(), rows.Value(), nil))
	}
	rows.Release()
	m.db.Close()
	m.db, disk.err = db, err
}

func (v *levelDbVolume) write(ids ...uint64) {
	v.Helper()
	for _, id := range ids {
		_, _, _, err := v.writeNeedle2(fixedNeedle(id, "needle "+strconv.FormatUint(id, 10)), true, false, false)
		require.NoError(v, err)
	}
}

func (v *levelDbVolume) remove(id uint64) {
	v.Helper()
	_, err := v.deleteNeedle2(fixedNeedle(id, ""), false)
	require.NoError(v, err)
}

// expect reads needles 1 to 5, and compares the counters with those of a load into memory.
func (v *levelDbVolume) expect(inMemory bool, ids ...uint64) {
	v.Helper()
	m := v.nm.(*LevelDbNeedleMap)
	assert.Equal(v, inMemory, m.inMemory.Load() != nil, "the index is in memory")
	_, err := os.Stat(m.dbFileName)
	assert.Equal(v, inMemory, os.IsNotExist(err), "the database is removed")
	var found []uint64
	for id := uint64(1); id <= 5; id++ {
		n := fixedNeedle(id, "")
		if _, err := v.readNeedle(n, nil, nil); err == nil {
			assert.Equal(v, "needle "+strconv.FormatUint(id, 10), string(n.Data))
			found = append(found, id)
		}
	}
	assert.Equal(v, ids, found)
	assert.False(v, v.IsReadOnly())

	indexFile, err := os.Open(v.FileName(".idx"))
	require.NoError(v, err)
	defer indexFile.Close()
	want, err := LoadCompactNeedleMap(indexFile, v.Version())
	require.NoError(v, err)
	assert.Equal(v, want.FileCount(), m.FileCount())
	assert.Equal(v, want.ContentSize(), m.ContentSize())
	assert.Equal(v, want.DeletedCount(), m.DeletedCount())
	assert.Equal(v, want.DeletedSize(), m.DeletedSize())
	assert.Equal(v, want.MaxFileKey(), m.MaxFileKey())
	assert.Equal(v, want.MaxNeedleEnd(), m.MaxNeedleEnd())
}

// LevelDB fails every write after one that failed. The .idx still takes its rows, so the
// volume goes on, and the next load builds the database again.
func TestLevelDbIndexWithoutRoomGoesOnInMemory(t *testing.T) {
	for _, ldbTimeout := range []int64{0, 10} {
		v := newLevelDbVolume(t, ldbTimeout)
		v.write(1, 2, 3)
		v.remove(2)
		v.expect(false, 1, 3)
		v.diskFails(syscall.ENOSPC)
		v.remove(1)
		v.expect(true, 3)
		v.write(1, 4)
		v.remove(3)
		v.remove(3)
		v.expect(true, 1, 4)
		require.NoError(t, unloadLdb(v.nm.(*LevelDbNeedleMap)))
		v.expect(true, 1, 4)

		v.diskFails(0)
		v.write(5)
		v.expect(true, 1, 4, 5)
		v.reload()
		v.expect(false, 1, 4, 5)
	}
}

func TestLevelDbIndexLoadsInMemoryWithoutRoom(t *testing.T) {
	v := newLevelDbVolume(t, 0)
	v.write(1, 2, 3)
	v.remove(2)
	v.diskFails(syscall.ENOSPC)
	v.reload()
	v.expect(true, 1, 3)
	v.write(4)
	v.remove(1)
	v.expect(true, 3, 4)

	v.diskFails(0)
	v.reload()
	v.expect(false, 3, 4)
}

// Not every read keeps the writes out.
func TestLevelDbIndexIsReadWhileItGoesToMemory(t *testing.T) {
	v := newLevelDbVolume(t, 0)
	v.write(1, 2)
	v.diskFails(syscall.ENOSPC)
	m := v.nm.(*LevelDbNeedleMap)
	var readers, started sync.WaitGroup
	var done atomic.Bool
	defer done.Store(true)
	for range 4 {
		started.Add(1)
		readers.Go(func() {
			read := func() bool {
				element, found, err := m.lookup(1)
				return assert.NoError(t, err) && assert.True(t, found) && assert.False(t, element.Size.IsDeleted())
			}
			goOn := read()
			started.Done()
			for goOn && !done.Load() {
				goOn = read()
			}
		})
	}
	started.Wait()
	v.write(3)
	done.Store(true)
	readers.Wait()
	v.expect(true, 1, 2, 3)
}

// Any other failure of the database is one of the volume.
func TestLevelDbIndexOnABrokenDisk(t *testing.T) {
	v := newLevelDbVolume(t, 0)
	v.write(1)
	v.diskFails(syscall.EIO)
	_, _, _, err := v.writeNeedle2(fixedNeedle(2, "needle 2"), true, false, false)
	assert.ErrorIs(t, err, syscall.EIO)
	nv, found := v.nm.Get(types.Uint64ToNeedleId(1))
	assert.True(t, found)
	assert.False(t, nv.Size.IsDeleted())
	v.Volume.Close()
	assert.ErrorIs(t, v.load(v.dir), syscall.EIO)
}

// A database that was closed while idle needs room to be opened again.
func TestIdleLevelDbIndexGoesToMemoryWithoutRoom(t *testing.T) {
	v := newLevelDbVolume(t, 10)
	v.write(1, 2, 3)
	v.remove(2)
	m := v.nm.(*LevelDbNeedleMap)
	require.NoError(t, unloadLdb(m))
	openLevelDb = func(string, *opt.Options) (*leveldb.DB, error) {
		return nil, &os.PathError{Op: "write", Path: "a file of the database", Err: syscall.ENOSPC}
	}
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			_, found, err := m.lookup(1)
			assert.NoError(t, err)
			assert.True(t, found)
		})
	}
	readers.Wait()
	v.expect(true, 1, 3)
	v.write(4)
	v.remove(1)
	v.expect(true, 3, 4)

	v.diskFails(0)
	v.reload()
	v.expect(false, 3, 4)
}

// A vacuum builds the database of the new index, and opens it when it is done.
func TestVacuumWithoutRoomForTheLevelDbIndex(t *testing.T) {
	for _, ldbTimeout := range []int64{0, 10} {
		v := newLevelDbVolume(t, ldbTimeout)
		v.write(1, 2, 3)
		v.remove(2)
		require.NoError(t, v.CompactByIndex(nil))
		v.write(4)
		v.diskFails(syscall.ENOSPC)
		require.NoError(t, v.CommitCompact())
		v.expect(true, 1, 3, 4)
		v.write(5)
		v.diskFails(0)
		v.reload()
		v.expect(false, 1, 3, 4, 5)
	}
}
