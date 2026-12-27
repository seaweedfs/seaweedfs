package fuse_dlm

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func (c *dlmTestCluster) isIndexed(t testing.TB, dir, name string) bool {
	conn, err := grpc.NewClient(c.filerGRPCAddress(0), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := filer_pb.LookupEntry(ctx, filer_pb.NewSeaweedFilerClient(conn), &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
	require.NoError(t, err)
	return resp.Entry.GetAttributes().GetIndexed()
}

// openHandle opens a file by its handle, as an NFS server does.
func openHandle(mountPoint string, handle unix.FileHandle, flags int) (*os.File, error) {
	root, err := os.Open(mountPoint)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	fd, err := unix.OpenByHandleAt(int(root.Fd()), handle, flags)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "handle"), nil
}

// The handle of a file that nobody has open leads to it on another host, and
// after the mount that gave it out was killed, whatever its name is by then.
func TestFileHandlesOutliveTheMount(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("only root opens files by their handles")
	}
	c := startTestCluster(t, "-nfsExport", "-filer.path=/shared")
	at := func(m int, name string) string { return filepath.Join(c.mountPoints[m], name) }
	require.NoError(t, os.Mkdir(at(0, "dir"), 0o755))
	for _, name := range []string{"dir/kept", "dir/renamed", "dir/linked", "dir/deleted"} {
		require.NoError(t, os.WriteFile(at(0, name), []byte(name), 0o644))
	}
	require.NoError(t, os.Link(at(0, "dir/linked"), at(0, "second")))
	c.send(t, "PUT", "/shared/dir/uploaded", []byte("dir/uploaded"))
	require.Eventually(t, func() bool { return inodeOf(at(0, "dir/uploaded")) != 0 }, 15*time.Second, 50*time.Millisecond)

	handles := map[string]unix.FileHandle{}
	for _, name := range []string{"dir", "dir/kept", "dir/renamed", "dir/linked", "dir/deleted", "dir/uploaded"} {
		handle, _, err := unix.NameToHandleAt(unix.AT_FDCWD, at(0, name), 0)
		require.NoError(t, err, name)
		handles[name] = handle
		dir, base := filepath.Split("/shared/" + name)
		require.Eventually(t, func() bool { return c.isIndexed(t, filepath.Clean(dir), base) }, 15*time.Second, 50*time.Millisecond, name)
	}
	require.NoError(t, os.Rename(at(0, "dir/renamed"), at(0, "moved")))
	require.NoError(t, os.Remove(at(0, "dir/linked")))
	require.NoError(t, os.Remove(at(0, "dir/deleted")))

	check := func(m int) {
		t.Helper()
		for name, handle := range handles {
			if name == "dir" {
				dir, err := openHandle(c.mountPoints[m], handle, unix.O_RDONLY|unix.O_DIRECTORY)
				require.NoError(t, err, "mount%d: %s\n%s", m, name, c.tailLog("mount0"))
				names, err := dir.Readdirnames(-1)
				require.NoError(t, err)
				require.ElementsMatch(t, []string{"kept", "uploaded"}, names)
				require.NoError(t, dir.Close())
				continue
			}
			file, err := openHandle(c.mountPoints[m], handle, unix.O_RDONLY)
			if name == "dir/deleted" {
				require.ErrorIs(t, err, unix.ESTALE, "mount%d", m)
				continue
			}
			require.NoError(t, err, "mount%d: %s", m, name)
			got, err := io.ReadAll(file)
			require.NoError(t, err)
			require.Equal(t, name, string(got), "mount%d", m)
			require.NoError(t, file.Close())
		}
	}
	check(1)

	require.NoError(t, c.mountCmds[0].Process.Kill())
	_ = c.mountCmds[0].Wait()
	require.NoError(t, exec.Command("umount", "-l", c.mountPoints[0]).Run())
	require.NoError(t, c.startMount(0, ""))
	require.NoError(t, c.waitForMount(c.mountPoints[0], 30*time.Second), c.tailLog("mount0"))
	check(0)
}
