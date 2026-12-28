package filer_sync

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/test/testutil"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const waitTimeout = 20 * time.Second

// cluster is a master, a volume server and a filer in one process.
type cluster struct {
	t      *testing.T
	name   string
	dir    string
	filer  string
	client filer_pb.SeaweedFilerClient
}

func weedBinary(t *testing.T) string {
	if bin := os.Getenv("WEED_BINARY"); bin != "" {
		return bin
	}
	bin, err := filepath.Abs("../../weed/weed")
	if err == nil {
		_, err = os.Stat(bin)
	}
	if err != nil {
		t.Skipf("no weed binary: set WEED_BINARY or run make in weed/: %v", err)
	}
	return bin
}

// startWeed runs weed until the test ends, or stop is called, and prints the end of its log if the test failed.
func startWeed(t *testing.T, name string, args ...string) (stop func()) {
	logPath := filepath.Join(t.TempDir(), name+".log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(weedBinary(t), append([]string{"-v=1"}, args...)...)
	cmd.Dir = t.TempDir()
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stop = sync.OnceFunc(func() {
		cmd.Process.Kill()
		cmd.Wait()
		logFile.Close()
	})
	t.Cleanup(func() {
		stop()
		if t.Failed() {
			content, _ := os.ReadFile(logPath)
			t.Logf("--- %s ---\n%s", name, content[max(0, len(content)-6000):])
		}
	})
	return stop
}

// ports are allocated together, or clusters started side by side get the same.
var ports = sync.OnceValue(func() chan int {
	allocated, err := testutil.AllocateMiniPorts(90)
	if err != nil {
		panic(err)
	}
	free := make(chan int, len(allocated))
	for _, port := range allocated {
		free <- port
	}
	return free
})

// startCluster starts a cluster; store, if any, is the filer.toml it runs with.
func startCluster(t *testing.T, name, dir, store string) *cluster {
	pool := ports()
	ports := []int{<-pool, <-pool, <-pool}
	t.Cleanup(func() { // after weed has stopped
		for _, port := range ports {
			pool <- port
		}
	})
	c := &cluster{t: t, name: name, dir: dir, filer: fmt.Sprintf("127.0.0.1:%d", ports[2])}
	config := t.TempDir()
	if store != "" {
		if err := os.WriteFile(filepath.Join(config, "filer.toml"), []byte(store), 0644); err != nil {
			t.Fatal(err)
		}
	}
	startWeed(t, name, "-config_dir="+config, "server", "-ip=127.0.0.1", "-dir="+dir, "-master.volumeSizeLimitMB=32",
		"-volume.max=100", "-filer", fmt.Sprintf("-master.port=%d", ports[0]), fmt.Sprintf("-volume.port=%d", ports[1]),
		fmt.Sprintf("-filer.port=%d", ports[2]))

	conn, err := grpc.NewClient(pb.ServerAddress(c.filer).ToGrpcAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c.client = filer_pb.NewSeaweedFilerClient(conn)
	c.eventually("takes writes", func() error { return c.put("/ready", "yes") })
	return c
}

// in returns the cluster to use in a subtest.
func (c *cluster) in(t *testing.T) *cluster {
	sub := *c
	sub.t = t
	return &sub
}

func (c *cluster) eventually(what string, check func() error) {
	c.t.Helper()
	var err error
	for deadline := time.Now().Add(waitTimeout); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if err = check(); err == nil {
			return
		}
	}
	c.t.Fatalf("%s: %s: %v", c.name, what, err)
}

func (c *cluster) must(err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatalf("%s: %v", c.name, err)
	}
}

func (c *cluster) put(path, content string) error {
	req, err := http.NewRequest(http.MethodPut, "http://"+c.filer+path, strings.NewReader(content))
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if body, _ := io.ReadAll(resp.Body); resp.StatusCode >= 300 {
		return fmt.Errorf("put %s: %s %s", path, resp.Status, body)
	}
	return nil
}

func (c *cluster) read(path string) (string, error) {
	resp, err := http.Get("http://" + c.filer + path)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("read %s: %s", path, resp.Status)
	}
	return string(body), err
}

func (c *cluster) entry(path string) (*filer_pb.Entry, error) {
	dir, name := util.FullPath(path).DirAndName()
	resp, err := filer_pb.LookupEntry(context.Background(), c.client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return resp.Entry, nil
}

func (c *cluster) update(path string, change func(entry *filer_pb.Entry)) {
	c.t.Helper()
	entry, err := c.entry(path)
	c.must(err)
	change(entry)
	dir, _ := util.FullPath(path).DirAndName()
	_, err = c.client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: dir, Entry: entry})
	c.must(err)
}

// write replaces the content of the file at path, through this name only, as a mount does.
func (c *cluster) write(path, content string) {
	c.t.Helper()
	written := "/unsynced" + path
	c.must(c.put(written, content))
	from, err := c.entry(written)
	c.must(err)
	c.update(path, func(entry *filer_pb.Entry) {
		entry.Chunks, entry.Content = from.Chunks, from.Content
		entry.Attributes.FileSize = uint64(len(content))
		entry.Attributes.Md5 = from.Attributes.Md5
		entry.Attributes.Mtime, entry.Attributes.MtimeNs = time.Now().Unix(), int32(time.Now().Nanosecond())
	})
}

// link gives the file at path another name with the two calls a mount makes.
func (c *cluster) link(path, newPath string, id []byte) {
	c.t.Helper()
	c.update(path, func(entry *filer_pb.Entry) {
		if len(entry.HardLinkId) == 0 {
			entry.HardLinkId, entry.HardLinkCounter = id, 1
		}
		entry.HardLinkCounter++
	})
	entry, err := c.entry(path)
	c.must(err)
	dir, name := util.FullPath(newPath).DirAndName()
	entry.Name = name
	c.must(filer_pb.CreateEntry(context.Background(), c.client, &filer_pb.CreateEntryRequest{Directory: dir, Entry: entry, OExcl: true}))
}

func (c *cluster) remove(path string) {
	c.t.Helper()
	dir, name := util.FullPath(path).DirAndName()
	c.must(filer_pb.DoRemove(context.Background(), c.client, dir, name, true, false, false, false, nil))
}

func (c *cluster) rename(path, newPath string) {
	c.t.Helper()
	oldDir, oldName := util.FullPath(path).DirAndName()
	newDir, newName := util.FullPath(newPath).DirAndName()
	_, err := c.client.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName})
	c.must(err)
}

func (c *cluster) waitGone(path string) {
	c.t.Helper()
	c.eventually(path+" is deleted", func() error {
		if entry, err := c.entry(path); err == nil {
			return fmt.Errorf("still there: %v", entry)
		}
		return nil
	})
}

func (c *cluster) waitContent(content string, paths ...string) {
	c.t.Helper()
	for _, path := range paths {
		c.eventually(path+" has the content written", func() error {
			got, err := c.read(path)
			if err == nil && got != content {
				err = fmt.Errorf("content %q, want %q", got, content)
			}
			return err
		})
	}
}

// waitLinked waits until paths are all the names of one file with this content.
func (c *cluster) waitLinked(content string, paths ...string) (id []byte) {
	c.t.Helper()
	c.waitContent(content, paths...)
	c.eventually(fmt.Sprintf("%v are one file", paths), func() error {
		var first *filer_pb.Entry
		for _, path := range paths {
			entry, err := c.entry(path)
			if err != nil {
				return err
			}
			if first == nil {
				first = entry
			}
			switch {
			case len(entry.HardLinkId) == 0 || !bytes.Equal(entry.HardLinkId, first.HardLinkId):
				return fmt.Errorf("%s has link %x, %s has %x", path, entry.HardLinkId, paths[0], first.HardLinkId)
			case int(entry.HardLinkCounter) != len(paths):
				return fmt.Errorf("%s counts %d names", path, entry.HardLinkCounter)
			case entry.Attributes.Inode == 0 || entry.Attributes.Inode != first.Attributes.Inode:
				return fmt.Errorf("%s is inode %d, %s is %d", path, entry.Attributes.Inode, paths[0], first.Attributes.Inode)
			}
		}
		id = first.HardLinkId
		return nil
	})
	return id
}
