package shell

import (
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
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
	require.NoError(t, os.WriteFile(path, []byte("previous"), 0644))
	var before os.FileInfo

	require.NoError(t, saveMetaFile(path, func(w io.Writer) error {
		require.NoError(t, os.Chmod(path, 0600))
		var err error
		before, err = os.Stat(path)
		require.NoError(t, err)
		_, err = io.WriteString(w, "new backup")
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

func TestFsMetaSavePublicationErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.meta")
	t.Run("file close", func(t *testing.T) {
		err := saveMetaFile(path, func(w io.Writer) error {
			return w.(*os.File).Close()
		})
		require.ErrorIs(t, err, os.ErrClosed)
		require.NoFileExists(t, path)
	})

	t.Run("gzip close", func(t *testing.T) {
		name := path + ".gz"
		require.NoError(t, os.WriteFile(name, []byte("previous"), 0600))
		err := saveMetaFile(name, func(w io.Writer) error {
			// The first compressed write will happen during Close.
			reader, writer := io.Pipe()
			require.NoError(t, reader.Close())
			w.(*gzip.Writer).Reset(writer)
			return nil
		})
		require.ErrorIs(t, err, io.ErrClosedPipe)
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		require.Equal(t, "previous", string(data))
	})

	t.Run("rename", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("cannot unlink an open file on Windows")
		}
		require.NoError(t, os.WriteFile(path, []byte("previous"), 0600))
		err := saveMetaFile(path, func(w io.Writer) error {
			return os.Remove(w.(*os.File).Name())
		})
		var linkErr *os.LinkError
		require.ErrorAs(t, err, &linkErr)
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "previous", string(data))
	})
}

func TestFsMetaSaveDoesNotOverwriteConcurrentCreation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "copy.meta")
	err := saveMetaFile(path, func(w io.Writer) error {
		return os.WriteFile(path, []byte("other backup"), 0600)
	})
	require.ErrorIs(t, err, os.ErrExist)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "other backup", string(data))
}

func TestFsMetaSaveRejectsNewHardLink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.meta")
	alias := filepath.Join(dir, "alias")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0600))
	err := saveMetaFile(path, func(w io.Writer) error {
		require.NoError(t, os.Link(path, alias))
		_, err := io.WriteString(w, "new")
		return err
	})
	require.ErrorContains(t, err, "hard link")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "old", string(data))
}
