package command

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestDownloadToFilePreservesACL(t *testing.T) {
	if _, err := exec.LookPath("setfacl"); err != nil {
		t.Skip("setfacl unavailable")
	}
	dir := t.TempDir()
	target := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(target, []byte("original"), 0644))
	if out, err := exec.Command("setfacl", "-m", "u:65534:---", target).CombinedOutput(); err != nil {
		t.Skipf("cannot set a named ACL on test filesystem: %s", out)
	}
	readACL := func() []byte {
		t.Helper()
		buf := make([]byte, 1024)
		n, err := unix.Getxattr(target, "system.posix_acl_access", buf)
		require.NoError(t, err)
		return buf[:n]
	}
	want := readACL()
	require.NoError(t, saveDownload(target, func(f *os.File) error {
		_, err := f.WriteString("download")
		return err
	}))
	require.Equal(t, want, readACL())
	requireDownloads(t, dir, map[string]string{"file": "download"})
}

func TestDownloadToFilePreservesStickyBit(t *testing.T) {
	target := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(target, []byte("original"), 0600))
	mode := os.ModeSticky | 0600
	require.NoError(t, os.Chmod(target, mode))
	require.NoError(t, saveDownload(target, func(f *os.File) error {
		_, err := f.WriteString("download")
		return err
	}))
	info, err := os.Stat(target)
	require.NoError(t, err)
	require.Equal(t, mode, info.Mode())
}

func TestDownloadToFileConcurrentChange(t *testing.T) {
	for _, change := range []string{"replace", "chmod"} {
		t.Run(change, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "file")
			require.NoError(t, os.WriteFile(target, []byte("original"), 0600))

			want := "original"
			err := saveDownload(target, func(f *os.File) error {
				if change == "replace" {
					want = "newer"
					next := filepath.Join(dir, "next")
					require.NoError(t, os.WriteFile(next, []byte(want), 0600))
					require.NoError(t, os.Rename(next, target))
				} else {
					require.NoError(t, os.Chmod(target, 0400))
				}
				_, err := f.WriteString("download")
				return err
			})
			require.ErrorContains(t, err, "changed during download")
			requireDownloads(t, dir, map[string]string{"file": want})
			if change == "chmod" {
				info, err := os.Stat(target)
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0400), info.Mode().Perm())
			}
		})
	}
}
