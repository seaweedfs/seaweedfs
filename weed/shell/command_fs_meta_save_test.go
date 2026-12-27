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

func TestFsMetaSaveGzipCloseFailureKeepsBackup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "copy.meta.gz")
	require.NoError(t, os.WriteFile(path, []byte("previous"), 0600))
	err := saveMetaFile(path, func(w io.Writer) error {
		// The first compressed write will happen during Close.
		reader, writer := io.Pipe()
		require.NoError(t, reader.Close())
		w.(*gzip.Writer).Reset(writer)
		return nil
	})
	require.ErrorIs(t, err, io.ErrClosedPipe)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "previous", string(data))
}

func TestFsMetaSaveWritesBackupInPlace(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.meta")
	alias := filepath.Join(dir, "alias")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0640))
	require.NoError(t, os.Link(path, alias))
	before, err := os.Stat(path)
	require.NoError(t, err)

	require.NoError(t, saveMetaFile(path, func(w io.Writer) error {
		_, err := io.WriteString(w, "new")
		return err
	}))

	after, err := os.Stat(path)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
	require.Equal(t, before.Mode(), after.Mode())
	data, err := os.ReadFile(alias)
	require.NoError(t, err)
	require.Equal(t, "new", string(data))
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 2)
}

func TestFsMetaSaveStagesElsewhereInReadOnlyDir(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write a read-only directory")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "copy.meta")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0600))
	require.NoError(t, os.Chmod(dir, 0500))
	defer os.Chmod(dir, 0700)

	require.NoError(t, saveMetaFile(path, func(w io.Writer) error {
		_, err := io.WriteString(w, "new")
		return err
	}))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "new", string(data))
}
