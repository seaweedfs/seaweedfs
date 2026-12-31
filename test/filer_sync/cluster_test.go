package filer_sync

import (
	"bytes"
	"context"
	"errors"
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

// A runner with a slow disk can need more than 10 seconds to grow the volumes of a collection.
const (
	waitTimeout    = time.Minute
	requestTimeout = 30 * time.Second
)

var httpClient = &http.Client{Timeout: requestTimeout}

func requestContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	t.Cleanup(cancel)
	return ctx
}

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

// process is a running weed.
type process struct {
	cmd    *exec.Cmd
	exited chan struct{}
}

func (p *process) stop() {
	p.cmd.Process.Kill()
	<-p.exited
}

// startWeed runs weed until the test ends or stop, and prints the end of its log if the test failed.
func startWeed(t *testing.T, name string, args ...string) *process {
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
	p := &process{cmd: cmd, exited: make(chan struct{})}
	go func() {
		cmd.Wait()
		logFile.Close()
		close(p.exited)
	}()
	t.Cleanup(func() {
		p.stop()
		if t.Failed() {
			content, _ := os.ReadFile(logPath)
			t.Logf("--- %s ---\n%s", name, content[max(0, len(content)-20000):])
		}
	})
	return p
}

var (
	portsLock sync.Mutex
	portsUsed = map[int]bool{}
)

// freePorts returns ports no other cluster of this run has been given.
func freePorts(t *testing.T, count int) (ports []int) {
	portsLock.Lock()
	defer portsLock.Unlock()
	for len(ports) < count {
		allocated, err := testutil.AllocateMiniPorts(count)
		if err != nil {
			t.Fatal(err)
		}
		for _, port := range allocated {
			if !portsUsed[port] && len(ports) < count {
				portsUsed[port] = true
				ports = append(ports, port)
			}
		}
	}
	return ports
}

// startCluster starts a cluster; store, if any, is the filer.toml it runs with.
func startCluster(t *testing.T, name, dir, store string) *cluster {
	config := t.TempDir()
	if store != "" {
		if err := os.WriteFile(filepath.Join(config, "filer.toml"), []byte(store), 0644); err != nil {
			t.Fatal(err)
		}
	}
	c := &cluster{t: t, name: name, dir: dir}
	for attempt := 1; ; attempt++ {
		ports := freePorts(t, 3)
		c.filer = fmt.Sprintf("127.0.0.1:%d", ports[2])
		server := startWeed(t, name, "-config_dir="+config, "server", "-ip=127.0.0.1", "-dir="+dir, "-master.volumeSizeLimitMB=32",
			"-volume.max=100", "-filer", fmt.Sprintf("-master.port=%d", ports[0]), fmt.Sprintf("-volume.port=%d", ports[1]),
			fmt.Sprintf("-filer.port=%d", ports[2]))
		if c.waitReady(server) {
			break
		}
		if attempt == 3 {
			t.Fatalf("%s does not start", name)
		}
		t.Logf("%s exited, another program may have taken a port: starting it on others", name)
	}

	conn, err := grpc.NewClient(pb.ServerAddress(c.filer).ToGrpcAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c.client = filer_pb.NewSeaweedFilerClient(conn)
	return c
}

// waitReady waits until the cluster takes writes; false if its server exited.
func (c *cluster) waitReady(server *process) bool {
	exited := false
	c.eventually("takes writes", func() error {
		select {
		case <-server.exited:
			exited = true
			return nil
		default:
			return c.put("/ready", "yes")
		}
	})
	return !exited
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
	resp, err := httpClient.Do(req)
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
	req, err := http.NewRequestWithContext(requestContext(c.t), http.MethodGet, "http://"+c.filer+path, nil)
	if err != nil {
		return "", err
	}
	resp, err := httpClient.Do(req)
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
	resp, err := filer_pb.LookupEntry(requestContext(c.t), c.client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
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
	_, err = c.client.UpdateEntry(requestContext(c.t), &filer_pb.UpdateEntryRequest{Directory: dir, Entry: entry})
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
	c.must(filer_pb.CreateEntry(requestContext(c.t), c.client, &filer_pb.CreateEntryRequest{Directory: dir, Entry: entry, OExcl: true}))
}

func (c *cluster) remove(path string) {
	c.t.Helper()
	dir, name := util.FullPath(path).DirAndName()
	c.must(filer_pb.DoRemove(requestContext(c.t), c.client, dir, name, true, false, false, false, nil))
}

func (c *cluster) rename(path, newPath string) {
	c.t.Helper()
	oldDir, oldName := util.FullPath(path).DirAndName()
	newDir, newName := util.FullPath(newPath).DirAndName()
	_, err := c.client.AtomicRenameEntry(requestContext(c.t), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName})
	c.must(err)
}

func (c *cluster) waitGone(path string) {
	c.t.Helper()
	c.eventually(path+" is deleted", func() error {
		entry, err := c.entry(path)
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		return fmt.Errorf("still there: %v, %v", entry, err)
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
