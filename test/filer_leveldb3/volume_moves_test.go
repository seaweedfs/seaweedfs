package filer_leveldb3

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

var bucketOwners = regexp.MustCompile(`(?m)^(?:> )*one owner:(\S+)`)

func TestVolumesMoveAsOwnersChange(t *testing.T) {
	testVolumesMoveAsOwnersChange(t, func(c *cluster) (string, []string) {
		return c.weed, []string{"-config_dir=" + filepath.Join(c.dir, "config"), "volume"}
	})
}

// The first volume server is a Go one, so volumes and shards move between the two as well.
func TestVolumesOfRustServersMoveAsOwnersChange(t *testing.T) {
	binary, err := framework.FindOrBuildRustBinary()
	require.NoError(t, err)
	testVolumesMoveAsOwnersChange(t, func(c *cluster) (string, []string) {
		return binary, []string{"-securityFile=" + filepath.Join(c.dir, "config", "security.toml"), "-preStopSeconds=0"}
	})
}

// volumesOf returns the servers of each volume of the bucket, and of those that are erasure coded.
func (c *cluster) volumesOf(bucket string) (whole, coded map[uint32][]string) {
	whole, coded = make(map[uint32][]string), make(map[uint32][]string)
	c.askMaster(func(client master_pb.SeaweedClient) error {
		resp, err := client.VolumeList(context.Background(), &master_pb.VolumeListRequest{})
		for _, dc := range resp.GetTopologyInfo().GetDataCenterInfos() {
			for _, rack := range dc.RackInfos {
				for _, node := range rack.DataNodeInfos {
					for _, disk := range node.DiskInfos {
						for _, v := range disk.VolumeInfos {
							if v.Collection == bucket {
								whole[v.Id] = append(whole[v.Id], node.Id)
							}
						}
						for _, v := range disk.EcShardInfos {
							if v.Collection == bucket {
								coded[v.Id] = append(coded[v.Id], node.Id)
							}
						}
					}
				}
			}
		}
		return err
	})
	return whole, coded
}

// The volumes of a bucket move to other servers, become erasure coded and whole
// again, while the bucket goes from filer to filer and is read and written.
func testVolumesMoveAsOwnersChange(t *testing.T, volumeServer func(c *cluster) (binary string, args []string)) {
	c := startFilers(t, "leveldb3", 3)
	var servers []string
	binary, args := volumeServer(c)
	for i, port := range c.spare {
		name := fmt.Sprint("volume", i)
		dir := filepath.Join(c.dir, name)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		c.startBinary(name, binary, append(slices.Clone(args), "-ip=127.0.0.1", "-ip.bind=127.0.0.1", "-port="+strconv.Itoa(port),
			"-dir="+dir, "-max=100", "-master="+c.master, "-volume.allowUntrustedRemoteEndpoints")...)
		servers = append(servers, fmt.Sprint("127.0.0.1:", port))
	}
	require.Eventually(t, func() (all bool) {
		c.askMaster(func(client master_pb.SeaweedClient) error {
			resp, err := client.VolumeList(context.Background(), &master_pb.VolumeListRequest{})
			nodes := 0
			for _, dc := range resp.GetTopologyInfo().GetDataCenterInfos() {
				for _, rack := range dc.RackInfos {
					nodes += len(rack.DataNodeInfos)
				}
			}
			all = nodes == 5
			return err
		})
		return all
	}, time.Minute, 100*time.Millisecond, "volume servers")

	kept := make(map[string]string)
	for i := range 40 {
		path := fmt.Sprintf("/buckets/one/kept/%d", i)
		kept[path] = string(content(byte(i), 1+i*i*4000)) // from one byte to more than a chunk
		require.NoError(t, c.tryPut(path, []byte(kept[path])))
	}
	require.NoError(t, c.tryPut("/buckets/one/before", []byte("one")))
	c.own("one", c.filers[0])
	c.awaitCopies("one", c.filers[1], c.filers[2])
	holding := make(map[uint32]bool) // ec.encode skips a volume without files, and ec.decode drops it
	for path := range kept {
		entry, err := c.lookup(path)
		require.NoError(t, err)
		for _, chunk := range entry.Chunks {
			id, err := strconv.ParseUint(strings.Split(chunk.GetFileIdString(), ",")[0], 10, 32)
			require.NoError(t, err)
			holding[uint32(id)] = true
		}
	}
	require.NotEmpty(t, holding)

	// A write that another filer forwards as the bucket moves may be answered with 503.
	c.retries = true
	l := c.startClients("during", "one")
	paths := slices.Sorted(maps.Keys(kept))
	l.run("read kept", func(n *filerNode, i int) error {
		path := paths[i*7%len(paths)]
		return l.expect(n, path, kept[path])
	})
	rewritten := make(map[string]string)
	l.run("rewrite", func(n *filerNode, i int) error {
		path := fmt.Sprintf("/buckets/one/rewritten/%d", i%5)
		data := strings.Repeat(fmt.Sprint(i, " "), 5000)
		_, err := l.send(n, http.MethodPut, path, data)
		if err == nil {
			rewritten[path] = data
		}
		return err
	})
	l.run("delete", func(n *filerNode, i int) error {
		path := fmt.Sprintf("/buckets/one/deleted/%d", i)
		if _, err := l.send(n, http.MethodPut, path, path); err != nil {
			return err
		}
		_, err := l.send(n, http.MethodDelete, path, "")
		return err
	})

	var moves atomic.Int32
	stop, stopped := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { <-stopped }) // before the cluster stops
	go func() {
		defer close(stopped)
		show := "s3.bucket.filer -bucket=one"
		for i := 1; ; i++ {
			select {
			case <-stop:
				return
			case <-t.Context().Done():
				return
			case <-time.After(time.Second):
			}
			target := c.filers[i%3]
			out := c.shell(show + "\n" + show + " -filer=" + target.address + "\n" + show)
			owners := bucketOwners.FindAllStringSubmatch(out, -1)
			if len(owners) < 2 || owners[len(owners)-1][1] != target.address {
				t.Logf("to %s: %s", target.name, out)
			} else if owners[0][1] != target.address {
				moves.Add(1)
			}
		}
	}()

	for round := range 2 {
		start := time.Now()
		whole, _ := c.volumesOf("one")
		targets, commands := make(map[uint32]string), "lock\n"
		for i, id := range slices.Sorted(maps.Keys(whole)) {
			if len(targets) == 2 {
				break
			}
			target := servers[(i+round)%len(servers)]
			if target == whole[id][0] {
				target = servers[(i+round+1)%len(servers)]
			}
			targets[id] = target
			commands += fmt.Sprintf("volume.move -volumeId=%d -source=%s -target=%s\n", id, whole[id][0], target)
		}
		require.NotEmpty(t, targets)
		out := c.shell(commands + "unlock")
		require.Eventually(t, func() bool {
			whole, _ = c.volumesOf("one")
			for id, target := range targets {
				if !slices.Equal(whole[id], []string{target}) {
					return false
				}
			}
			return true
		}, 20*time.Second, 200*time.Millisecond, "%s", out)
		t.Logf("round %d: %d volumes moved in %v", round, len(targets), time.Since(start).Round(time.Millisecond))

		start = time.Now()
		var ids []string
		for id := range whole {
			ids = append(ids, fmt.Sprint(id))
		}
		out = c.shell("lock\nec.encode -collection=one -volumeIds=" + strings.Join(ids, ",") + "\nec.balance -collection=one -apply\nunlock")
		require.Eventually(t, func() bool {
			left, coded := c.volumesOf("one")
			for id := range holding {
				if len(left[id]) > 0 || len(coded[id]) < 4 {
					return false
				}
			}
			return true
		}, 20*time.Second, 200*time.Millisecond, "%s", out)
		t.Logf("round %d: %d volumes erasure coded in %v", round, len(ids), time.Since(start).Round(time.Millisecond))
		for path, data := range kept {
			require.NoError(t, l.expect(c.pick(), path, data))
		}

		start = time.Now()
		out = c.shell("lock\nec.decode -collection=one -checkMinFreeSpace=false\nunlock")
		require.Eventually(t, func() bool {
			left, coded := c.volumesOf("one")
			for id := range holding {
				if len(left[id]) != 1 {
					return false
				}
			}
			return len(coded) == 0
		}, 20*time.Second, 200*time.Millisecond, "%s", out)
		t.Logf("round %d: whole again in %v", round, time.Since(start).Round(time.Millisecond))
	}
	require.NotZero(t, moves.Load(), "moves of the bucket along with its volumes")
	require.Eventually(t, func() bool { return moves.Load() >= 6 }, time.Minute, 100*time.Millisecond, "moves of the bucket")
	close(stop)
	<-stopped
	written := l.end(t)
	t.Logf("the bucket moved %d times, %d files written, %d writes sent again", moves.Load(), len(written), len(l.again))
	for _, again := range l.again {
		t.Log(again)
	}

	for _, path := range written {
		kept[path] = path
	}
	maps.Copy(kept, rewritten)
	for _, n := range c.filers {
		one := c.only(n)
		require.Eventually(t, func() bool {
			return len(one.list(t, "/buckets/one/deleted")) == 0
		}, 20*time.Second, 200*time.Millisecond, "%s has deleted files", n.name)
		for path, data := range kept {
			require.NoError(t, l.expect(n, path, data), n.name)
		}
	}
}
