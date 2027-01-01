package storage

import (
	"fmt"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestRowForAFullDiskLeavesTheIndexAsItWas(t *testing.T) {
	full, err := os.OpenFile("/dev/full", os.O_RDWR, 0)
	if err != nil {
		t.Skip("no /dev/full")
	}
	defer full.Close()
	for name, kind := range map[string]NeedleMapKind{"memory": NeedleMapInMemory, "leveldb": NeedleMapLevelDb} {
		t.Run(name, func(t *testing.T) {
			v, _ := newCountingVolumeWithKind(t, kind)
			base := func() *baseNeedleMapper {
				if m, ok := v.nm.(*LevelDbNeedleMap); ok {
					return &m.baseNeedleMapper
				}
				return &v.nm.(*NeedleMap).baseNeedleMapper
			}()
			require.NoError(t, v.nm.Put(1, types.ToOffset(8), 10))
			indexFile, rows := base.indexFile, base.indexFileOffset

			base.indexFile = full
			for _, err := range []error{v.nm.Put(1, types.ToOffset(80), 20), v.nm.Put(2, types.ToOffset(80), 20), v.nm.Delete(1, types.ToOffset(80))} {
				assert.ErrorIs(t, err, errIndexDiskFull)
				assert.ErrorIs(t, err, syscall.ENOSPC)
			}
			base.indexFile = indexFile
			nv, found := v.nm.Get(1)
			assert.True(t, found)
			assert.Equal(t, types.ToOffset(8), nv.Offset)
			assert.Equal(t, types.Size(10), nv.Size)
			_, found = v.nm.Get(2)
			assert.False(t, found)
			assert.Equal(t, rows, base.indexFileOffset)
			assert.Equal(t, 1, v.nm.FileCount())
			assert.Equal(t, 0, v.nm.DeletedCount())
		})
	}
	t.Run("sorted file", func(t *testing.T) {
		v, _ := newCountingVolume(t)
		require.NoError(t, v.nm.Put(1, types.ToOffset(8), 10))
		m, err := NewSortedFileNeedleMap(v.FileName(""), v.nm.(*NeedleMap).indexFile, v.Version())
		require.NoError(t, err)
		defer m.Close()
		name := m.indexFileName
		for _, disk := range []string{full.Name(), name} {
			m.indexFileName = disk
			if err := m.Delete(1, types.ToOffset(80)); disk == name {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, errIndexDiskFull)
			}
			nv, found := m.Get(1)
			assert.True(t, found)
			assert.Equal(t, disk == name, nv.Size.IsDeleted())
		}
	})
}

// fullIndexDisk is the index of a volume on a disk that takes that many rows more.
type fullIndexDisk struct {
	NeedleMapper
	room int
}

func (m *fullIndexDisk) Put(key types.NeedleId, offset types.Offset, size types.Size) error {
	if m.room--; m.room < 0 {
		return errIndexDiskFull
	}
	return m.NeedleMapper.Put(key, offset, size)
}

func (m *fullIndexDisk) Delete(key types.NeedleId, offset types.Offset) error {
	if m.room--; m.room < 0 {
		return errIndexDiskFull
	}
	return m.NeedleMapper.Delete(key, offset)
}

// assertContent reads needles 1, 2, ... of a volume. An empty string stands for one that is not there.
func assertContent(t *testing.T, v *Volume, want ...string) {
	t.Helper()
	for i, data := range want {
		n := fixedNeedle(uint64(i+1), "")
		if _, err := v.readNeedle(n, nil, nil); data == "" {
			assert.Error(t, err, "needle %d", i+1)
		} else if assert.NoError(t, err, "needle %d", i+1) {
			assert.Equal(t, data, string(n.Data), "needle %d", i+1)
		}
	}
}

// lastAppends is what a volume notes of its last append and its last write.
func lastAppends(v *Volume) string {
	return fmt.Sprint(v.lastAppendAtNs, v.lastWriteAppendAtNs, v.lastWriteNeedleKey, v.lastWriteDeleted, v.lastModifiedTsSeconds)
}

// What finds no room in the index fails and leaves nothing behind in the .dat. It works
// once there is room, without a restart.
func TestVolumeGoesOnAfterAFullIndexDisk(t *testing.T) {
	blob := func(t *testing.T, n *needle.Needle) []byte {
		other, _ := newCountingVolume(t)
		offset, _, _, err := other.writeNeedle2(n, true, false, false)
		require.NoError(t, err)
		record, err := needle.ReadNeedleBlob(other.DataBackend, int64(offset), n.Size, other.Version())
		require.NoError(t, err)
		return record
	}
	write := func(id uint64, data string, fsync, isStopping bool) func(*testing.T, *Volume) error {
		return func(_ *testing.T, v *Volume) error {
			_, _, _, err := v.writeNeedle2(fixedNeedle(id, data), true, fsync, isStopping)
			return err
		}
	}
	for _, tt := range []struct {
		name string
		do   func(t *testing.T, v *Volume) error
		want []string
	}{
		{"write", write(3, "new", false, false), []string{"one", "two", "new"}},
		{"durable write", write(3, "new", true, true), []string{"one", "two", "new"}},
		{"durable write in a batch", write(3, "new", true, false), []string{"one", "two", "new"}},
		{"overwrite", write(1, "new", false, false), []string{"new", "two", ""}},
		{"copy from a replica", func(t *testing.T, v *Volume) error {
			n := fixedNeedle(3, "new")
			record := blob(t, n)
			return v.WriteNeedleBlob(n.Id, record, n.Size)
		}, []string{"one", "two", "new"}},
		{"delete", func(_ *testing.T, v *Volume) error {
			_, err := v.deleteNeedle2(fixedNeedle(1, ""), false)
			return err
		}, []string{"", "two", ""}},
		{"durable delete", func(_ *testing.T, v *Volume) error {
			_, err := v.syncDelete(fixedNeedle(1, ""), true)
			return err
		}, []string{"", "two", ""}},
		{"durable delete in a batch", func(_ *testing.T, v *Volume) error {
			_, err := v.deleteNeedle2(fixedNeedle(1, ""), true)
			return err
		}, []string{"", "two", ""}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			v, _ := newCountingVolume(t)
			require.NoError(t, write(1, "one", false, false)(t, v))
			require.NoError(t, write(2, "two", false, false)(t, v))
			size, _, _ := v.DataBackend.GetStat()
			before := lastAppends(v)

			index := v.nm
			v.nm = &fullIndexDisk{NeedleMapper: index}
			assert.ErrorIs(t, tt.do(t, v), errIndexDiskFull)
			v.nm = index
			after, _, _ := v.DataBackend.GetStat()
			assert.Equal(t, size, after, "size of the .dat")
			assert.Equal(t, before, lastAppends(v))
			assertContent(t, v, "one", "two", "")

			assert.NoError(t, tt.do(t, v))
			assertContent(t, v, tt.want...)
			reloaded := reopenCountingVolume(t, v)
			assert.False(t, reloaded.IsReadOnly())
			assertContent(t, reloaded, tt.want...)
		})
	}
}

// In a batch, the requests before the one without room are done, and those after it fail with it.
func TestBatchThatFillsTheIndexDisk(t *testing.T) {
	v, _ := newCountingVolume(t)
	_, _, _, err := v.writeNeedle2(fixedNeedle(1, "one"), true, false, false)
	require.NoError(t, err)
	index := v.nm
	v.nm = &fullIndexDisk{NeedleMapper: index, room: 1}
	send := func() (errs []error) {
		requests := []*needle.AsyncRequest{
			needle.NewAsyncRequest(fixedNeedle(2, "two"), true),
			needle.NewAsyncRequest(fixedNeedle(3, "three"), true),
			needle.NewAsyncRequest(fixedNeedle(1, ""), false),
			needle.NewAsyncRequest(fixedNeedle(4, "four"), true),
		}
		v.processBatch(requests)
		for _, request := range requests {
			_, _, _, err := request.WaitComplete()
			errs = append(errs, err)
		}
		return errs
	}

	errs := send()
	assert.NoError(t, errs[0])
	for _, err := range errs[1:] {
		assert.ErrorIs(t, err, errIndexDiskFull)
	}
	assertContent(t, v, "one", "two", "", "")
	assert.False(t, v.IsReadOnly())

	v.nm = index
	for _, err := range send() {
		assert.NoError(t, err)
	}
	assertContent(t, v, "", "two", "three", "four")
	v = reopenCountingVolume(t, v)
	assert.False(t, v.IsReadOnly())
	assertContent(t, v, "", "two", "three", "four")
}

// A batch leaves the same notes as the requests of it that were done.
func TestLastAppendsOfABatchThatFillsTheIndexDisk(t *testing.T) {
	v, _ := newCountingVolume(t)
	_, _, _, err := v.writeNeedle2(fixedNeedle(1, "one"), true, false, false)
	require.NoError(t, err)
	_, _, _, err = v.writeNeedle2(fixedNeedle(2, "two"), true, false, false)
	require.NoError(t, err)
	v.nm = &fullIndexDisk{NeedleMapper: v.nm, room: 1}
	last := fixedNeedle(2, "")
	v.processBatch([]*needle.AsyncRequest{needle.NewAsyncRequest(last, false), needle.NewAsyncRequest(fixedNeedle(3, "three"), true)})
	assertContent(t, v, "one", "", "")
	assert.Equal(t, last.AppendAtNs, v.lastAppendAtNs)
	assert.True(t, v.lastWriteDeleted)
	assert.Zero(t, v.lastWriteAppendAtNs)
}

// A delete that came before the write was done is answered already. Its tombstone stays, for
// the next load to index it, and the volume stops.
func TestCancelledWriteFillsTheIndexDisk(t *testing.T) {
	v, _ := newCountingVolume(t)
	synced := &syncedSizeBackend{BackendStorageFile: v.DataBackend}
	v.DataBackend = synced
	n := fixedNeedle(1, "one")
	synced.onSync = func() { v.CancelPendingWrites(n.Id, n.Cookie) }
	index := v.nm
	v.nm = &fullIndexDisk{NeedleMapper: index, room: 1}
	_, _, _, err := v.writeNeedle2(n, true, true, true)
	assert.ErrorIs(t, err, errIndexDiskFull)
	v.nm = index
	assert.True(t, v.IsReadOnly())
	v = reopenCountingVolume(t, v)
	got := fixedNeedle(1, "")
	_, err = v.readNeedle(got, nil, nil)
	assert.False(t, err == nil && len(got.Data) > 0, "the deleted needle is back")
}

// The tombstone of a write cancelled in a batch is behind the records of that, and its row
// must not outlive it. So a later request without room does not cut anything off.
func TestBatchWithACancelledWriteFillsTheIndexDisk(t *testing.T) {
	for name, room := range map[string]int{"the tombstone is indexed": 2, "the tombstone is not indexed": 1} {
		t.Run(name, func(t *testing.T) {
			v, _ := newCountingVolume(t)
			synced := &syncedSizeBackend{BackendStorageFile: v.DataBackend}
			v.DataBackend = synced
			cancelled := fixedNeedle(1, "one")
			t.Cleanup(v.TrackPendingWrite(cancelled).Untrack)
			synced.onSync = func() { v.CancelPendingWrites(cancelled.Id, cancelled.Cookie) }
			index := v.nm
			v.nm = &fullIndexDisk{NeedleMapper: index, room: room}
			requests := []*needle.AsyncRequest{needle.NewAsyncRequest(cancelled, true), needle.NewAsyncRequest(fixedNeedle(2, "two"), true)}
			v.processBatch(requests)
			_, _, _, err := requests[0].WaitComplete()
			if room == 2 {
				assert.ErrorIs(t, err, ErrorDeleted)
			} else {
				assert.ErrorIs(t, err, errIndexDiskFull)
			}
			_, _, _, err = requests[1].WaitComplete()
			assert.ErrorIs(t, err, errIndexDiskFull)
			v.nm = index
			assert.True(t, v.IsReadOnly())

			v = reopenCountingVolume(t, v)
			assert.False(t, v.IsReadOnly())
			got := fixedNeedle(1, "")
			_, err = v.readNeedle(got, nil, nil)
			assert.False(t, err == nil && len(got.Data) > 0, "the deleted needle is back")
		})
	}
}

// A record that cannot be cut off again stops the volume.
func TestFullIndexDiskWhenTheRecordStays(t *testing.T) {
	for name, do := range map[string]func(v *Volume) error{
		"write": func(v *Volume) error {
			_, _, _, err := v.writeNeedle2(fixedNeedle(2, "two"), true, false, false)
			return err
		},
		"delete": func(v *Volume) error {
			_, err := v.deleteNeedle2(fixedNeedle(1, ""), false)
			return err
		},
		"copy from a replica": func(v *Volume) error {
			nv, _ := v.nm.Get(1)
			record, err := needle.ReadNeedleBlob(v.DataBackend, nv.Offset.ToActualOffset(), nv.Size, v.Version())
			require.NoError(t, err)
			types.NeedleIdToBytes(record[types.CookieSize:], 2)
			return v.WriteNeedleBlob(2, record, nv.Size)
		},
	} {
		t.Run(name, func(t *testing.T) {
			v, counting := newCountingVolume(t)
			_, _, _, err := v.writeNeedle2(fixedNeedle(1, "one"), true, false, false)
			require.NoError(t, err)
			counting.truncateErr = syscall.EIO
			v.nm = &fullIndexDisk{NeedleMapper: v.nm}
			assert.ErrorIs(t, do(v), errIndexDiskFull)
			assert.Equal(t, 1, counting.truncateCount)
			assert.True(t, v.IsReadOnly())
		})
	}
}

// A delete in a tiered volume has no record, so nothing is cut off.
func TestDeleteInATieredVolumeOnAFullIndexDisk(t *testing.T) {
	v, counting := newCountingVolume(t)
	_, _, _, err := v.writeNeedle2(fixedNeedle(1, "one"), true, false, false)
	require.NoError(t, err)
	v.hasRemoteFile.Store(true)
	v.nm = &fullIndexDisk{NeedleMapper: v.nm}
	_, err = v.deleteNeedle2(fixedNeedle(1, ""), false)
	assert.ErrorIs(t, err, errIndexDiskFull)
	v.hasRemoteFile.Store(false)
	assert.Zero(t, counting.truncateCount)
	assert.False(t, v.IsReadOnly())
}
