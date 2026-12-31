package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
)

type sparseRemote struct {
	backend.BackendStorageFile
	size int64
}

func (r *sparseRemote) GetStat() (int64, time.Time, error) { return r.size, time.Time{}, nil }
func (r *sparseRemote) ReadAt(p []byte, off int64) (int, error) {
	return copy(p, bytes.Repeat([]byte{0}, len(p))), nil
}

// The size does not fit an int of a 32-bit build.
func TestSameEndOfALargeVolume(t *testing.T) {
	dat, err := os.Create(filepath.Join(t.TempDir(), "1.dat"))
	require.NoError(t, err)
	defer dat.Close()
	const size = 3 << 30
	require.NoError(t, dat.Truncate(size))
	require.NoError(t, sameEnd(dat, &sparseRemote{size: size}))
	require.Error(t, sameEnd(dat, &sparseRemote{size: size - 1}))
}

type mappedFile struct{ backend.BackendStorageFile }

// A local volume does not always read its .dat through a DiskFile.
func TestRemoveLeftDatKeepsTheDatOfALocalVolume(t *testing.T) {
	v := &Volume{dir: t.TempDir(), Id: 1}
	dat, err := os.Create(v.FileName(".dat"))
	require.NoError(t, err)
	defer dat.Close()
	_, err = dat.WriteString("the only copy")
	require.NoError(t, err)

	v.DataBackend = &mappedFile{backend.NewDiskFile(dat)}
	require.ErrorContains(t, v.RemoveLeftDat(), "does not read a remote copy")
	require.FileExists(t, v.FileName(".dat"))
	v.DataBackend = nil
	require.ErrorContains(t, v.RemoveLeftDat(), "does not read a remote copy")
	require.FileExists(t, v.FileName(".dat"))
}
