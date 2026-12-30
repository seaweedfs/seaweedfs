package filer_leveldb3

import (
	"bytes"
	"context"
	"embed"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

//go:embed jobs
var jobs embed.FS

const fuseMagic = 0x65735546

type mount struct {
	*process
	c    *cluster
	name string
	dir  string
	args []string
}

// mount has path of all the filers under a directory, in a way that an NFS
// server can export.
func (c *cluster) mount(name, path string, args ...string) *mount {
	if _, err := os.Stat("/dev/fuse"); err != nil || os.Geteuid() != 0 {
		c.t.Skip("needs root and /dev/fuse")
	}
	var filers []string
	for _, n := range c.filers {
		filers = append(filers, n.address)
	}
	m := &mount{c: c, name: name, dir: filepath.Join(c.dir, name)}
	cache := filepath.Join(c.dir, name+".cache")
	require.NoError(c.t, os.MkdirAll(m.dir, 0o755))
	require.NoError(c.t, os.MkdirAll(cache, 0o755))
	m.args = append([]string{"mount", "-filer=" + strings.Join(filers, ","), "-filer.path=" + path, "-dir=" + m.dir, "-cacheDir=" + cache, "-nfsExport"}, args...)
	m.start()
	c.t.Cleanup(func() { _ = exec.Command("umount", "-l", m.dir).Run() })
	return m
}

func (m *mount) start() {
	m.process = m.c.start(m.name, m.args...)
	require.Eventually(m.c.t, func() bool {
		var fs syscall.Statfs_t
		return syscall.Statfs(m.dir, &fs) == nil && fs.Type == fuseMagic
	}, time.Minute, 50*time.Millisecond, "%s: %s", m.name, m.c.logTail(m.name))
}

func run(t *testing.T, args ...string) {
	t.Helper()
	out, err := exec.Command(args[0], args[1:]...).CombinedOutput()
	require.NoError(t, err, "%v: %s", args, out)
}

func (m *mount) export(t *testing.T) {
	t.Helper()
	run(t, "exportfs", "-i", "-o", "rw,sync,no_subtree_check,no_root_squash,fsid=0", "127.0.0.1:"+m.dir)
}

func (m *mount) unexport() {
	_ = exec.Command("exportfs", "-u", "127.0.0.1:"+m.dir).Run()
	_ = exec.Command("exportfs", "-f").Run()
}

// overNFS mounts m a second time, through the NFS server of this host.
func (m *mount) overNFS(t *testing.T, version string) (dir string) {
	t.Helper()
	if _, err := os.Stat("/proc/fs/nfsd/versions"); err != nil {
		t.Skip("no NFS server runs here")
	}
	if exports, _ := os.ReadFile("/var/lib/nfs/etab"); len(exports) > 0 {
		t.Skip("the NFS server of this host is in use")
	}
	kernel, _ := os.ReadFile("/proc/sys/kernel/osrelease")
	t.Logf("NFS %s on Linux %s", version, bytes.TrimSpace(kernel))
	m.export(t)
	t.Cleanup(m.unexport)
	dir = m.dir + ".nfs" + version
	require.NoError(t, os.MkdirAll(dir, 0o755))
	options, path := "vers="+version+",hard", "/" // fsid=0 is the root of version 4
	if version == "3" {
		options, path = options+",nolock", m.dir
	}
	run(t, "mount", "-t", "nfs", "-o", options, "127.0.0.1:"+path, dir)
	t.Cleanup(func() { _ = exec.Command("umount", "-f", "-l", dir).Run() })
	return dir
}

// withoutDelegations has the NFS server of this host give out no delegations.
// Linux 7.0 sets the times of a file anew when one is returned, which git takes
// for a change of the file.
func withoutDelegations(t *testing.T) {
	t.Helper()
	const leases = "/proc/sys/fs/leases-enable"
	was, err := os.ReadFile(leases)
	require.NoError(t, err)
	if string(bytes.TrimSpace(was)) == "0" {
		return
	}
	require.NoError(t, os.WriteFile(leases, []byte("0"), 0o644))
	t.Cleanup(func() {
		if err := os.WriteFile(leases, was, 0o644); err != nil {
			t.Errorf("put %s back to %s: %v", leases, bytes.TrimSpace(was), err)
		}
	})
}

// runJobs runs all jobs side by side in dir, each in a new directory.
func runJobs(t *testing.T, dir string) {
	t.Helper()
	files, err := jobs.ReadDir("jobs")
	require.NoError(t, err)
	type result struct {
		name string
		out  []byte
		err  error
		took time.Duration
	}
	results := make(chan result, len(files))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	for _, file := range files {
		script, err := jobs.ReadFile("jobs/" + file.Name())
		require.NoError(t, err)
		work := filepath.Join(dir, strings.TrimSuffix(file.Name(), ".sh"))
		require.NoError(t, os.Mkdir(work, 0o755))
		go func() {
			began := time.Now()
			cmd := exec.CommandContext(ctx, "bash", "-x", "-s")
			cmd.Dir, cmd.Stdin, cmd.WaitDelay = work, bytes.NewReader(script), 10*time.Second
			out, err := cmd.CombinedOutput()
			results <- result{file.Name(), out, err, time.Since(began)}
		}()
	}
	failed := false
	for range files {
		r := <-results
		if r.err != nil {
			failed = true
			t.Errorf("%s: %v\n%s", r.name, r.err, r.out[max(0, len(r.out)-3000):])
			continue
		}
		t.Logf("%s took %v", r.name, r.took.Round(time.Millisecond))
	}
	if failed {
		t.FailNow()
	}
}

func bucketOnOwner(t *testing.T, store string, filers int) *cluster {
	c := startFilers(t, store, filers)
	require.NoError(t, c.tryPut("/buckets/one/before", []byte("mounted")))
	if filers > 1 {
		c.own("one", c.filers[1])
		c.awaitCopies("one", c.filers[0], c.filers[2])
	}
	return c
}

func TestMountJobs(t *testing.T) {
	for store, filers := range map[string]int{"leveldb3": 3, "leveldb2": 1} {
		t.Run(store, func(t *testing.T) {
			m := bucketOnOwner(t, store, filers).mount("mount", "/buckets/one")
			for _, way := range []string{"direct", "3", "4.2"} {
				t.Run(way, func(t *testing.T) {
					dir := m.dir
					if way != "direct" {
						dir = m.overNFS(t, way)
					}
					if way == "4.2" {
						withoutDelegations(t)
					}
					work := filepath.Join(dir, "work"+way)
					require.NoError(t, os.Mkdir(work, 0o755))
					runJobs(t, work)
				})
			}
		})
	}
}

// The filers stop one after the other, and are killed one after the other.
func TestMountJobsAsFilersGo(t *testing.T) {
	for _, way := range []string{"direct", "4.2"} {
		t.Run(way, func(t *testing.T) {
			c := bucketOnOwner(t, "leveldb3", 3)
			m := c.mount("mount", "/buckets/one")
			dir := m.dir
			if way != "direct" {
				dir = m.overNFS(t, way)
				withoutDelegations(t)
			}
			done := make(chan struct{})
			going := make(chan struct{})
			go func() {
				defer close(going)
				for round := 0; ; round++ {
					n := c.filers[(round+1)%len(c.filers)]
					select {
					case <-done:
						return
					case <-time.After(5 * time.Second):
					}
					signal := os.Signal(syscall.SIGTERM)
					if round%2 == 1 {
						signal = os.Kill
					}
					n.stop(signal)
					t.Logf("%s stopped by %v", n.name, signal)
					select {
					case <-done:
					case <-time.After(3 * time.Second):
					}
					c.startFiler(n)
					for range 300 {
						if len(c.shard("one").UpToDate) == 2 {
							break
						}
						time.Sleep(100 * time.Millisecond)
					}
				}
			}()
			defer func() { close(done); <-going }()
			for round := range 2 {
				work := filepath.Join(dir, fmt.Sprint("work", round))
				require.NoError(t, os.Mkdir(work, 0o755))
				runJobs(t, work)
			}
		})
	}
}

// What an NFS client has open, or has a handle of, is there after the mount
// and the owner of the bucket were restarted.
func TestNFSHandlesOutliveTheMount(t *testing.T) {
	for _, root := range []string{"/buckets/one", "/buckets"} {
		t.Run(root, func(t *testing.T) { testNFSHandlesOutliveTheMount(t, root) })
	}
}

func testNFSHandlesOutliveTheMount(t *testing.T, root string) {
	c := bucketOnOwner(t, "leveldb3", 3)
	m := c.mount("mount", root)
	dir := filepath.Join(m.overNFS(t, "4.2"), strings.TrimPrefix("/buckets/one", root))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "closed"), []byte("nobody has it open"), 0o644))
	closed, err := os.OpenFile(filepath.Join(dir, "closed"), unix.O_PATH, 0) // a handle only
	require.NoError(t, err)
	defer closed.Close()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "file"), []byte("content"), 0o644))
	require.NoError(t, os.Link(filepath.Join(dir, "file"), filepath.Join(dir, "linked")))
	open, err := os.OpenFile(filepath.Join(dir, "file"), os.O_RDWR, 0)
	require.NoError(t, err)
	defer open.Close()
	inode := func(f *os.File) (ino, links uint64) {
		info, err := f.Stat()
		require.NoError(t, err)
		stat := info.Sys().(*syscall.Stat_t)
		return stat.Ino, uint64(stat.Nlink)
	}
	was, links := inode(open)
	require.EqualValues(t, 2, links)

	// the inode must come from the filer again
	require.NoError(t, os.WriteFile("/proc/sys/vm/drop_caches", []byte("2"), 0o200))
	is, _ := inode(open)
	require.Equal(t, was, is)
	require.NoError(t, os.Rename(filepath.Join(dir, "file"), filepath.Join(dir, "renamed")))

	// the server keeps what its clients have open open in the mount
	running, err := os.ReadFile("/proc/fs/nfsd/threads")
	require.NoError(t, err)
	run(t, "rpc.nfsd", "0")
	startServer := sync.OnceFunc(func() { run(t, "rpc.nfsd", "-G", "10", strings.TrimSpace(string(running))) })
	t.Cleanup(startServer)
	m.unexport()
	m.stop(syscall.SIGTERM)
	c.filers[1].stop(os.Kill)
	c.takenOver("one", c.filers[1])
	m.start()
	m.export(t)
	startServer()

	info, err := closed.Stat()
	require.NoError(t, err)
	require.EqualValues(t, len("nobody has it open"), info.Size())
	is, links = inode(open)
	require.Equal(t, was, is)
	require.EqualValues(t, 2, links)
	_, err = open.Seek(0, io.SeekStart)
	require.NoError(t, err)
	content, err := io.ReadAll(open)
	require.NoError(t, err)
	require.Equal(t, "content", string(content))
	_, err = open.WriteAt([]byte("CON"), 0)
	require.NoError(t, err)
	require.NoError(t, open.Sync())
	content, err = os.ReadFile(filepath.Join(dir, "linked"))
	require.NoError(t, err)
	require.Equal(t, "CONtent", string(content))

	require.NoError(t, os.Remove(filepath.Join(dir, "linked")))
	_, links = inode(open)
	require.EqualValues(t, 1, links)
	require.NoError(t, os.Remove(filepath.Join(dir, "renamed")))
	_, err = os.Stat(filepath.Join(dir, "renamed"))
	require.True(t, errors.Is(err, os.ErrNotExist), err)
}

// The times of a file nobody changes stay: an NFS client gives its delegation
// back, and the server closes the file, some time after the last write.
func TestNFSKeepsTheTimesOfFiles(t *testing.T) {
	m := bucketOnOwner(t, "leveldb3", 1).mount("mount", "/buckets/one")
	dir := m.overNFS(t, "4.2")
	times := func(name string) string {
		var stat unix.Stat_t
		require.NoError(t, unix.Stat(name, &stat))
		return fmt.Sprintf("inode %d size %d mtime %d.%09d ctime %d.%09d", stat.Ino, stat.Size, stat.Mtim.Sec, stat.Mtim.Nsec, stat.Ctim.Sec, stat.Ctim.Nsec)
	}
	const files = 20
	was := map[string]string{}
	for i := range files {
		name := filepath.Join(dir, fmt.Sprint("file", i))
		for range 1 + i%2 {
			require.NoError(t, os.WriteFile(name, []byte("content"), 0o644))
		}
		was[name] = times(name)
	}
	changed := 0
	for began := time.Now(); time.Since(began) < 40*time.Second; time.Sleep(time.Second) {
		for i := range files {
			for _, name := range []string{filepath.Join(dir, fmt.Sprint("file", i)), filepath.Join(m.dir, fmt.Sprint("file", i))} {
				if is := times(name); is != was[name] {
					if was[name] != "" {
						changed++
						t.Logf("after %v: %s was %s, is %s", time.Since(began).Round(time.Second), name, was[name], is)
					}
					was[name] = is
				}
			}
		}
	}
	require.Zero(t, changed)
}
