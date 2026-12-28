//go:build !windows

package fuse

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// The filer renames nothing between buckets, so mv has to be told to copy.
func TestMoveBetweenBuckets(t *testing.T) {
	framework := NewFuseTestFramework(t, DefaultTestConfig())
	defer framework.Cleanup()
	require.NoError(t, framework.Setup(DefaultTestConfig()))
	if framework.externalMount {
		t.Skip("the work directory of an external mount is not below /buckets")
	}

	from := filepath.Join(framework.GetMountPoint(), "buckets", "bucket-from")
	to := filepath.Join(framework.GetMountPoint(), "buckets", "bucket-to")
	require.NoError(t, os.MkdirAll(filepath.Join(from, "dir"), 0o755))
	require.NoError(t, os.MkdirAll(to, 0o755))
	data := bytes.Repeat([]byte("0123456789abcdef"), 1<<18)
	for _, name := range []string{"file", "dir/one", "dir/two"} {
		require.NoError(t, os.WriteFile(filepath.Join(from, name), data, 0o640))
	}

	require.ErrorIs(t, os.Rename(filepath.Join(from, "file"), filepath.Join(to, "file")), syscall.EXDEV)
	for _, name := range []string{"file", "dir"} {
		out, err := exec.Command("mv", filepath.Join(from, name), filepath.Join(to, name)).CombinedOutput()
		require.NoError(t, err, "%s", out)
		_, err = os.Stat(filepath.Join(from, name))
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	for _, name := range []string{"file", "dir/one", "dir/two"} {
		got, err := os.ReadFile(filepath.Join(to, name))
		require.NoError(t, err)
		require.True(t, bytes.Equal(data, got), name)
	}
}
