package command

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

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
	require.NoError(t, saveDownload(dir, "file", "file", func(f *os.File) error {
		_, err := f.WriteString("download")
		return err
	}))
	require.Equal(t, want, readACL())
	requireDownloads(t, dir, map[string]string{"file": "download"})
}

func TestDownloadToFilePreservesStickyBit(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(target, []byte("original"), 0600))
	mode := os.ModeSticky | 0600
	require.NoError(t, os.Chmod(target, mode))
	require.NoError(t, saveDownload(dir, "file", "file", func(f *os.File) error {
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
			err := saveDownload(dir, "file", "file", func(f *os.File) error {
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

func TestDownloadToFileInterrupted(t *testing.T) {
	if dir := os.Getenv("DOWNLOAD_INTERRUPT_DIR"); dir != "" {
		err := saveDownload(dir, "file", "file", func(f *os.File) error {
			if _, err := f.WriteString("partial"); err != nil {
				return err
			}
			syscall.Kill(os.Getpid(), syscall.SIGINT)
			time.Sleep(time.Minute)
			return nil
		})
		t.Fatalf("saveDownload returned %v before the interrupt exited", err)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestDownloadToFileInterrupted$")
	cmd.Env = append(os.Environ(), "DOWNLOAD_INTERRUPT_DIR="+dir)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	requireDownloads(t, dir, nil)
}

func TestRemoveStagedDownloadKeepsFileItCannotRemove(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes files from a read-only directory")
	}
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()
	f, err := createStagedDownload(root, ".download-test", 0600)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	staged := func() bool {
		stagedDownloadsLock.Lock()
		defer stagedDownloadsLock.Unlock()
		_, found := stagedDownloads[f.Name()]
		return found
	}

	require.NoError(t, os.Chmod(dir, 0500))
	removeStagedDownload(f)
	require.NoError(t, os.Chmod(dir, 0700))
	require.True(t, staged(), "the interrupt hook still has to remove it")

	removeStagedDownload(f)
	require.False(t, staged())
	requireDownloads(t, dir, nil)
}
