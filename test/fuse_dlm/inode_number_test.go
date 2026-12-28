//go:build linux || darwin

package fuse_dlm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// storedInode is the number the filer has for the file at path, 0 without one.
func (c *dlmTestCluster) storedInode(t testing.TB, path string) uint64 {
	conn, err := grpc.NewClient(c.filerGRPCAddress(0), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir, name := filepath.Split(path)
	resp, err := filer_pb.LookupEntry(ctx, filer_pb.NewSeaweedFilerClient(conn), &filer_pb.LookupDirectoryEntryRequest{Directory: filepath.Clean(dir), Name: name})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return 0
	}
	require.NoError(t, err)
	return resp.Entry.GetAttributes().GetInode()
}

// send is a request to the filer's HTTP port, as other clients make them.
func (c *dlmTestCluster) send(t testing.TB, method, path string, body []byte) {
	req, err := http.NewRequest(method, fmt.Sprintf("http://127.0.0.1:%d%s", c.filerPorts[0], path), bytes.NewReader(body))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	require.Less(t, resp.StatusCode, 300, "%s %s", method, path)
}

func inodeOf(path string) uint64 {
	var st syscall.Stat_t
	if err := syscall.Lstat(path, &st); err != nil {
		return 0
	}
	return st.Ino
}

// sameNumber waits until both mounts show the number the filer has for path.
func (c *dlmTestCluster) sameNumber(t testing.TB, path string) uint64 {
	t.Helper()
	var filer, a, b uint64
	require.Eventually(t, func() bool {
		filer = c.storedInode(t, path)
		a, b = inodeOf(filepath.Join(c.mountPoints[0], path)), inodeOf(filepath.Join(c.mountPoints[1], path))
		return filer != 0 && a == filer && b == filer
	}, 15*time.Second, 100*time.Millisecond, "%s", path)
	return filer
}

// Whoever creates, renames, links or replaces a file, and through either
// mount, both show the number the filer stored.
func TestMountsShowTheStoredInodeNumber(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping FUSE integration test in short mode")
	}
	c := startTestCluster(t)
	for m := range c.mountPoints {
		t.Run(fmt.Sprintf("mount%d", m), func(t *testing.T) {
			dir := fmt.Sprintf("/from%d", m)
			mine := func(name string) string { return filepath.Join(c.mountPoints[m], dir, name) }
			theirs := func(name string) string { return filepath.Join(c.mountPoints[1-m], dir, name) }
			require.NoError(t, os.Mkdir(mine(""), 0o755))
			seen := map[uint64]string{c.sameNumber(t, dir): dir}
			isNew := func(name string) uint64 {
				t.Helper()
				inode := c.sameNumber(t, dir+"/"+name)
				require.NotContains(t, seen, inode, "%s has the number of another file", name)
				seen[inode] = name
				return inode
			}

			require.NoError(t, os.WriteFile(mine("file"), []byte("1"), 0o644))
			file := isNew("file")
			require.NoError(t, os.Mkdir(mine("sub"), 0o755))
			sub := isNew("sub")
			require.NoError(t, os.Symlink("file", mine("symlink")))
			isNew("symlink")

			require.NoError(t, os.WriteFile(theirs("file"), []byte("written by the other mount"), 0o644))
			require.Equal(t, file, c.sameNumber(t, dir+"/file"), "a write changed the number")
			c.send(t, http.MethodPut, dir+"/file", []byte("written over HTTP"))
			require.Equal(t, file, c.sameNumber(t, dir+"/file"), "an overwrite over HTTP changed the number")

			require.NoError(t, os.WriteFile(mine("sub/child"), []byte("1"), 0o644))
			child := isNew("sub/child")
			require.NoError(t, os.Rename(theirs("sub"), theirs("moved")))
			require.Equal(t, sub, c.sameNumber(t, dir+"/moved"), "a rename changed the directory's number")
			require.Equal(t, child, c.sameNumber(t, dir+"/moved/child"), "a rename changed the child's number")

			require.NoError(t, os.Link(mine("file"), mine("name2")))
			require.Equal(t, file, c.sameNumber(t, dir+"/name2"), "a link has another number")
			require.Equal(t, file, c.sameNumber(t, dir+"/file"), "a link changed the number")

			// another file takes one name of the linked file
			require.NoError(t, os.WriteFile(theirs("other"), []byte("other"), 0o644))
			other := isNew("other")
			require.NoError(t, os.Rename(theirs("other"), theirs("name2")))
			require.Equal(t, other, c.sameNumber(t, dir+"/name2"))
			require.Equal(t, file, c.sameNumber(t, dir+"/file"))

			// within one second, where the numbers used to repeat
			c.send(t, http.MethodPut, dir+"/again", []byte("1"))
			again := c.storedInode(t, dir+"/again")
			for range 5 {
				c.send(t, http.MethodDelete, dir+"/again", nil)
				c.send(t, http.MethodPut, dir+"/again", []byte("2"))
				inode := c.storedInode(t, dir+"/again")
				require.NotEqual(t, again, inode, "a file created again has the number of the one before")
				again = inode
			}
			isNew("again")
		})
	}
}

// With the writeback cache a mknod returns before the filer has the node: of
// two mounts that make one name, one wins, and its file is not replaced.
func TestWritebackMknodOnTwoMounts(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping FUSE integration test in short mode")
	}
	c := startTestCluster(t, "-writebackCache")
	const files = 50
	var errs [2][files]error
	var start, wg sync.WaitGroup
	start.Add(1)
	for m := range c.mountPoints {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start.Wait()
			for i := range files {
				errs[m][i] = syscall.Mknod(filepath.Join(c.mountPoints[m], fmt.Sprintf("node%d", i)), syscall.S_IFREG|0o644, 0)
			}
		}()
	}
	start.Done()
	wg.Wait()
	first := make([]uint64, files)
	for i := range files {
		if errors.Is(errs[0][i], syscall.EPERM) && errors.Is(errs[1][i], syscall.EPERM) {
			t.Skip("mknod needs root here")
		}
		require.False(t, errs[0][i] != nil && errs[1][i] != nil, "node%d: %v, %v", i, errs[0][i], errs[1][i])
		require.Eventually(t, func() bool {
			first[i] = c.storedInode(t, fmt.Sprintf("/node%d", i))
			return first[i] != 0
		}, 15*time.Second, 50*time.Millisecond)
	}
	for i := range files {
		require.Equal(t, first[i], c.sameNumber(t, fmt.Sprintf("/node%d", i)), "node%d was replaced", i)
	}
}
