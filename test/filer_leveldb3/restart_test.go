package filer_leveldb3

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// clients use the buckets through every filer that is in service, as behind a
// load balancer.
type clients struct {
	c     *cluster
	out   [16]atomic.Bool // filers a deployment has taken out of service
	stop  chan struct{}
	done  sync.WaitGroup
	began time.Time

	mu      sync.Mutex
	written map[string]bool
	failed  map[string][]string
	longest map[string]time.Duration
}

func (c *cluster) startClients(phase string, buckets ...string) *clients {
	l := &clients{c: c, stop: make(chan struct{}), began: time.Now(), written: make(map[string]bool), failed: make(map[string][]string), longest: make(map[string]time.Duration)}
	web := &http.Client{Timeout: 40 * time.Second}
	for _, bucket := range buckets {
		dir := "/buckets/" + bucket + "/" + phase
		l.run("write "+bucket, func(n *filerNode, i int) error {
			path := fmt.Sprintf("%s/%d", dir, i)
			req, err := http.NewRequest(http.MethodPut, "http://"+n.address+path, strings.NewReader(path))
			if err != nil {
				return err
			}
			resp, err := web.Do(req)
			if err != nil {
				return err
			}
			data, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode >= 300 {
				err = fmt.Errorf("%s: %s", resp.Status, data)
			}
			if err == nil {
				l.mu.Lock()
				l.written[path] = true
				l.mu.Unlock()
			}
			return err
		})
		l.run("read "+bucket, func(n *filerNode, i int) error {
			resp, err := web.Get("http://" + n.address + "/buckets/" + bucket + "/before")
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if data, err := io.ReadAll(resp.Body); err != nil || resp.StatusCode != http.StatusOK || string(data) != bucket {
				return fmt.Errorf("%s: %q %v", resp.Status, data, err)
			}
			return nil
		})
		l.run("mkdir "+bucket, func(n *filerNode, i int) error { // needs no volume, so no master
			name := fmt.Sprint("dir", i)
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			return filer_pb.CreateEntry(ctx, filer_pb.NewSeaweedFilerClient(n.conn), &filer_pb.CreateEntryRequest{Directory: dir,
				Entry: &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(0o755 | 1<<31), Mtime: 1, Crtime: 1}}})
		})
	}
	return l
}

func (l *clients) run(what string, do func(n *filerNode, i int) error) {
	l.done.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-l.stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			at := i % len(l.c.filers)
			if l.out[at].Load() {
				continue
			}
			n, start := l.c.filers[at], time.Now()
			err := do(n, i)
			took := time.Since(start)
			l.mu.Lock()
			l.longest[what] = max(l.longest[what], took)
			if err != nil {
				l.failed[what] = append(l.failed[what], fmt.Sprintf("at %v after %v by %s: %v", start.Sub(l.began).Round(time.Millisecond), took.Round(time.Millisecond), n.name, err))
			}
			l.mu.Unlock()
		}
	})
}

func (l *clients) end(t *testing.T) (written []string) {
	t.Helper()
	time.Sleep(2 * time.Second)
	close(l.stop)
	l.done.Wait()
	for _, what := range slices.Sorted(maps.Keys(l.longest)) {
		failed := l.failed[what]
		t.Logf("%-14s longest %v, %d failed", what, l.longest[what].Round(time.Millisecond), len(failed))
		if len(failed) > 0 {
			t.Errorf("%s: %s\n... %s", what, failed[0], failed[len(failed)-1])
		}
	}
	return slices.Sorted(maps.Keys(l.written))
}

func (l *clients) restartFiler(i int) {
	n := l.c.filers[i]
	l.out[i].Store(true)
	n.stop(syscall.SIGTERM)
	time.Sleep(time.Second)
	l.c.startFiler(n)
	l.out[i].Store(false)
}

func (l *clients) restartMaster(i int) {
	n := l.c.masters[i]
	wasLeader := l.c.leader() == n
	start := time.Now()
	n.stop(syscall.SIGTERM)
	stopped := time.Since(start)
	time.Sleep(time.Second)
	l.c.startMaster(n)
	require.Eventually(l.c.t, func() bool { return l.c.leader() != nil }, time.Minute, 20*time.Millisecond)
	l.c.t.Logf("%s (leader %v) stopped in %v, a leader after %v", n.name, wasLeader, stopped.Round(time.Millisecond), time.Since(start).Round(time.Millisecond))
	time.Sleep(3 * time.Second) // the next pod waits until this one is ready
}

func TestMastersRestartInTurn(t *testing.T) {
	testRestartsInTurn(t, func(l *clients) {
		for i := range l.c.masters {
			l.restartMaster(len(l.c.masters) - 1 - i)
		}
	})
}

func TestFilersOfAGroupRestartInTurn(t *testing.T) {
	testRestartsInTurn(t, func(l *clients) {
		for i := range l.c.filers {
			l.restartFiler(len(l.c.filers) - 1 - i)
		}
	})
}

// The next server stops while clients still turn to the new leader.
func TestMastersAndFilersRestartInTurn(t *testing.T) {
	testRestartsInTurn(t, func(l *clients) {
		for i, n := range l.c.masters {
			n.stop(syscall.SIGTERM)
			l.c.startMaster(n)
			l.restartFiler(i)
		}
	})
}

// Servers of a cluster with a filer group are restarted one at a time, with the
// timeouts a deployment has. Clients notice nothing, and each bucket is back at
// its owner afterwards.
func testRestartsInTurn(t *testing.T, restart func(l *clients)) {
	c := startServers(t, "leveldb3", 3, 3, "east", "east", "east")
	c.group = "east"
	buckets := []string{"one", "two", "free"} // the last one has no owner
	for _, bucket := range buckets {
		require.NoError(t, c.tryPut("/buckets/"+bucket+"/before", []byte(bucket)))
	}
	c.own("one", c.filers[0])
	c.own("two", c.filers[2])
	settled := func() {
		c.awaitOwner("one", c.filers[0])
		c.awaitOwner("two", c.filers[2])
		c.awaitCopies("one", c.filers[1], c.filers[2])
		c.awaitCopies("two", c.filers[0], c.filers[1])
	}
	settled()
	for _, n := range c.filers {
		require.Eventually(t, func() bool { _, err := c.only(n).lookup("/buckets/free/before"); return err == nil }, 20*time.Second, 50*time.Millisecond)
	}

	l := c.startClients("during", buckets...)
	time.Sleep(time.Second)
	restart(l)
	written := l.end(t)
	settled()
	require.NotEmpty(t, written)
	for _, n := range c.filers {
		one := c.only(n)
		for _, bucket := range buckets {
			dir := "/buckets/" + bucket + "/during"
			missing := func() (missing []string) {
				has := one.list(t, dir)
				for _, path := range written {
					if name, found := strings.CutPrefix(path, dir+"/"); found && has[name] == nil {
						missing = append(missing, path)
					}
				}
				return missing
			}
			require.Eventually(t, func() bool { return len(missing()) == 0 }, 20*time.Second, 200*time.Millisecond, "%s lacks files of %s", n.name, bucket)
		}
		for _, path := range written {
			require.Equal(t, path, one.read(t, path), n.name)
		}
	}
}
