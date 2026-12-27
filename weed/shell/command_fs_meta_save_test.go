package shell

import (
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFsMetaSavePreservesBackupOnFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.meta")
	failure := errors.New("traversal failed")
	save := func(w io.Writer) error {
		_, err := io.WriteString(w, "partial")
		require.NoError(t, err)
		return failure
	}

	require.ErrorIs(t, saveMetaFile(path, save), failure)
	require.NoFileExists(t, path)

	require.NoError(t, os.WriteFile(path, []byte("previous"), 0600))
	require.ErrorIs(t, saveMetaFile(path, save), failure)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "previous", string(data))
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 1)
}

func TestFsMetaSaveReplacesGzipBackup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "copy.meta.gz")
	require.NoError(t, os.WriteFile(path, []byte("previous"), 0600))
	before, err := os.Stat(path)
	require.NoError(t, err)

	require.NoError(t, saveMetaFile(path, func(w io.Writer) error {
		_, err := io.WriteString(w, "new backup")
		return err
	}))

	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	after, err := f.Stat()
	require.NoError(t, err)
	require.Equal(t, before.Mode().Perm(), after.Mode().Perm())
	r, err := gzip.NewReader(f)
	require.NoError(t, err)
	defer r.Close()
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, "new backup", string(data))
}
