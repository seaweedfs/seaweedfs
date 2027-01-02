package filer_leveldb3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func (c *cluster) askMaster(ask func(client master_pb.SeaweedClient) error) {
	c.t.Helper()
	var leader *masterNode
	require.Eventually(c.t, func() bool { leader = c.leader(); return leader != nil }, time.Minute, 50*time.Millisecond, "no master leads")
	conn, err := grpc.NewClient(pb.ServerAddress(leader.address).ToGrpcAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(c.t, err)
	defer conn.Close()
	require.NoError(c.t, ask(master_pb.NewSeaweedClient(conn)))
}

// own makes n the owner of a bucket, by force if it has one.
func (c *cluster) own(bucket string, n *filerNode) {
	for _, filer := range c.filers {
		require.Eventually(c.t, func() bool {
			_, err := c.only(filer).lookup("/buckets/" + bucket)
			return err == nil
		}, 30*time.Second, 50*time.Millisecond, "%s has no %s", filer.name, bucket)
	}
	var copies []string
	for _, other := range c.filers {
		if other != n {
			copies = append(copies, other.address)
		}
	}
	var before string
	c.askMaster(func(client master_pb.SeaweedClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		for {
			known, err := client.LookupBucketShard(ctx, &master_pb.LookupBucketShardRequest{FilerGroup: c.group, Buckets: []string{bucket}})
			if err != nil {
				return err
			}
			shard := &master_pb.BucketShard{Bucket: bucket, Owner: n.address, Copies: copies}
			before = ""
			if len(known.Shards) > 0 {
				shard.Version, before = known.Shards[0].Version, known.Shards[0].Owner
			}
			resp, err := client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{FilerGroup: c.group, Shard: shard, Filer: before, Force: before != ""})
			if err != nil || !resp.Conflict {
				return err
			}
			c.t.Logf("the shard of %s has changed, look it up again", bucket)
		}
	})
	require.Eventually(c.t, func() bool { return !c.shard(bucket).Starting }, 20*time.Second, 50*time.Millisecond, "%s has not started %s", n.name, bucket)
	if before != "" {
		time.Sleep(3 * time.Second) // the former owner finds out
	}
}

func (c *cluster) shell(command string, flags ...string) string {
	cmd := exec.CommandContext(c.t.Context(), c.weed, append([]string{"shell", "-master=" + c.master}, flags...)...)
	cmd.Dir, cmd.Stdin = c.dir, strings.NewReader(command+"\n")
	out, _ := cmd.CombinedOutput() // has the error of the command as well
	return string(out)
}

// A bucket gets an owner and then moves to each other filer, all while every
// filer is written to. No request fails and no file is missing anywhere.
func TestBucketMovesUnderWrites(t *testing.T) {
	c := startFilers(t, "leveldb3", 4)
	require.NoError(t, c.tryPut("/buckets/one/before", []byte("no owner")))
	for _, n := range c.filers {
		require.Eventually(t, func() bool { _, err := c.only(n).lookup("/buckets/one/before"); return err == nil }, 20*time.Second, 50*time.Millisecond)
	}
	// an upload that does not end keeps the bucket as it is
	upload := make(chan error, 1)
	go func() { upload <- slowPut(c.filers[1], "/buckets/one/slow", 3*time.Second) }()
	time.Sleep(time.Second)
	require.Contains(t, c.shell("s3.bucket.filer -bucket=one -filer="+c.filers[0].address), "still has no owner")
	require.NoError(t, <-upload)
	require.Equal(t, string(slowContent), c.only(c.filers[1]).read(t, "/buckets/one/slow"))

	stop, writing := make(chan struct{}), make(chan int)
	for w, n := range c.filers {
		go func() {
			one, count := c.only(n), 0
			defer func() { writing <- count }()
			for ; ; count++ {
				select {
				case <-stop:
					return
				default:
				}
				path := fmt.Sprintf("/buckets/one/writes/%d.%d", w, count)
				began := time.Now()
				if err := one.tryPut(path, []byte(path)); err != nil {
					t.Errorf("write to %s after %v: %v", n.name, time.Since(began), err)
					return
				}
				if took := time.Since(began); took > time.Second {
					t.Logf("write to %s took %v", n.name, took)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}
	time.Sleep(time.Second)
	for i, n := range c.filers {
		began := time.Now()
		out := c.shell("s3.bucket.filer -bucket=one -filer=" + n.address)
		t.Logf("to %s in %v", n.name, time.Since(began))
		shard := c.shard("one")
		require.True(t, pb.ServerAddress(n.address).Equals(pb.ServerAddress(shard.Owner)), "%s", out)
		require.Len(t, shard.Copies, 2, "%s", out)
		if i > 0 {
			former := pb.ServerAddress(c.filers[i-1].address)
			require.True(t, slices.ContainsFunc(shard.Copies, func(f string) bool { return former.Equals(pb.ServerAddress(f)) }), "%s", out)
		}
		time.Sleep(500 * time.Millisecond)
	}
	require.Contains(t, c.shell("s3.bucket.filer"), "one owner:"+c.filers[3].address)
	close(stop)
	written := 0
	for range c.filers {
		written += <-writing
	}
	require.False(t, t.Failed())
	for _, n := range c.filers {
		one := c.only(n)
		found := one.list(t, "/buckets/one/writes")
		require.Len(t, found, written, n.name)
		for name := range found {
			require.Equal(t, "/buckets/one/writes/"+name, one.read(t, "/buckets/one/writes/"+name), n.name)
		}
	}
}

func TestOperationsOnBucketOwners(t *testing.T) {
	c := startFilers(t, "leveldb3", 3)
	testOperations(t, c, func() {
		c.own("one", c.filers[1])
		c.own("two", c.filers[2])
	})

	synced, err := c.lookup("/buckets/one/moved")
	require.NoError(t, err)
	synced = &filer_pb.Entry{Attributes: synced.Attributes, HardLinkId: filer.NewHardLinkId(), HardLinkCounter: 1}
	synced.Attributes.FileMode = 0o644
	require.NoError(t, c.addName(synced, "/buckets/one/synced"), "filer.sync creates the first name of a linked file")
	synced.HardLinkCounter++
	require.NoError(t, c.addName(synced, "/buckets/one/synced2"))

	c.own("one", c.filers[2])
	require.NoError(t, c.tryPut("/buckets/one/after", []byte("move")))
	for _, n := range c.filers {
		one := c.only(n)
		require.Len(t, one.list(t, "/buckets/one/moved/sub1"), 100, n.name)
		require.Equal(t, "move", one.read(t, "/buckets/one/after"), n.name)
	}
}

func (c *cluster) shard(bucket string) *master_pb.BucketShard {
	var shards []*master_pb.BucketShard
	c.askMaster(func(client master_pb.SeaweedClient) error {
		resp, err := client.LookupBucketShard(context.Background(), &master_pb.LookupBucketShardRequest{FilerGroup: c.group, Buckets: []string{bucket}})
		shards = resp.GetShards()
		return err
	})
	require.Len(c.t, shards, 1)
	return shards[0]
}

func (c *cluster) awaitCopies(bucket string, upToDate ...*filerNode) {
	c.t.Helper()
	require.Eventually(c.t, func() bool {
		names := c.shard(bucket).UpToDate
		for _, n := range upToDate {
			if !slices.Contains(names, n.address) {
				return false
			}
		}
		return len(names) == len(upToDate)
	}, time.Minute, 100*time.Millisecond, "up-to-date copies of %s", bucket)
}

// takenOver returns the filer that has become the owner after the last one died.
func (c *cluster) takenOver(bucket string, from *filerNode) (owner *filerNode) {
	c.t.Helper()
	require.Eventually(c.t, func() bool {
		name := c.shard(bucket).Owner
		for _, n := range c.filers {
			if n != from && n.address == name {
				owner = n
			}
		}
		return owner != nil
	}, 40*time.Second, 100*time.Millisecond, "nobody takes over %s", bucket)
	return owner
}

func (c *cluster) awaitOwner(bucket string, n *filerNode) {
	c.t.Helper()
	require.Eventually(c.t, func() bool { return c.shard(bucket).Owner == n.address }, time.Minute, 100*time.Millisecond, "%s gets %s back", n.name, bucket)
}

// The owner dies in one way or another, a copy goes on by itself, and nothing
// that was written gets lost.
func TestCopiesTakeOver(t *testing.T) {
	ctx := context.Background()
	c := startFilers(t, "leveldb3", 3)
	require.NoError(t, c.tryPut("/buckets/one/before", []byte("owner")))
	owner := c.filers[0]
	c.own("one", owner)
	c.awaitCopies("one", c.filers[1], c.filers[2])

	_, err := c.s3.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("one"), Key: aws.String("object"), Body: strings.NewReader("s3")})
	require.NoError(t, err)
	const perRound = 200
	rounds := []string{"killed", "killed with a copy", "stopped for a while"}
	for round, how := range rounds {
		dir := fmt.Sprintf("/buckets/one/round%d", round)
		for i := range perRound {
			require.NoError(t, c.tryPut(fmt.Sprintf("%s/%d", dir, i), []byte(fmt.Sprint(i))))
		}
		require.NoError(t, c.tryPut(dir+"/gone", []byte("gone")))
		require.NoError(t, c.remove(dir+"/gone"))
		time.Sleep(time.Second) // the last changes are on their way

		died, dead := time.Now(), []*filerNode{owner}
		switch how {
		case "killed with a copy":
			dead = append(dead, c.filers[1])
			fallthrough
		case "killed":
			for _, n := range dead {
				n.stop(os.Kill)
			}
		case "stopped for a while":
			require.NoError(t, owner.cmd.Process.Signal(syscall.SIGSTOP))
		}
		next := c.takenOver("one", owner)
		left := c.only(next)
		require.Eventually(t, func() bool { return left.tryPut(dir+"/after", []byte("new owner")) == nil }, 20*time.Second, 100*time.Millisecond)
		t.Logf("%s: %s goes on after %v", how, next.name, time.Since(died))
		require.Equal(t, owner.address, c.shard("one").Home)
		if how == "stopped for a while" {
			require.NoError(t, owner.cmd.Process.Signal(syscall.SIGCONT))
			require.Equal(t, "new owner", c.only(owner).read(t, dir+"/after"))
			require.NoError(t, c.only(owner).tryPut(dir+"/after", []byte("new owner")))
		} else {
			for _, n := range dead {
				c.startFiler(n)
			}
		}
		c.awaitOwner("one", owner)
		c.awaitCopies("one", c.filers[1], c.filers[2])
	}
	for _, n := range c.filers {
		one := c.only(n)
		require.Equal(t, "owner", one.read(t, "/buckets/one/before"), n.name)
		require.Equal(t, "s3", one.read(t, "/buckets/one/object"), n.name)
		for round := range rounds {
			dir := fmt.Sprintf("/buckets/one/round%d", round)
			for i := range perRound {
				require.Equal(t, fmt.Sprint(i), one.read(t, fmt.Sprintf("%s/%d", dir, i)), n.name)
			}
			require.Equal(t, "new owner", one.read(t, dir+"/after"), n.name)
			require.Len(t, one.list(t, dir), perRound+1, n.name)
		}
	}
}

var slowContent = content(7, 300_000)

func slowPut(n *filerNode, path string, wait time.Duration) error {
	body, from := io.Pipe()
	go func() {
		for part := range slices.Chunk(slowContent, 50_000) {
			from.Write(part)
			time.Sleep(wait)
		}
		from.Close()
	}()
	req, err := http.NewRequest(http.MethodPut, "http://"+n.address+path, body)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		answer, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s at %s: %s %s", path, n.name, resp.Status, answer)
	}
	return nil
}

// Every filer is restarted in turn while others are written to. The bucket goes
// on without a failed request, and is back at its owner afterwards.
func TestFilersRestartInTurn(t *testing.T) {
	c := startFilers(t, "leveldb3", 3)
	require.NoError(t, c.tryPut("/buckets/one/before", []byte("owner")))
	c.own("one", c.filers[0])
	c.awaitCopies("one", c.filers[1], c.filers[2])

	written := 0
	for round, n := range c.filers {
		stop, writing := make(chan struct{}), make(chan int)
		for w := range c.filers {
			if w == round {
				continue
			}
			go func() {
				one, count := c.only(c.filers[w]), 0
				defer func() { writing <- count }()
				for ; ; count++ {
					select {
					case <-stop:
						return
					default:
					}
					path := fmt.Sprintf("/buckets/one/round%d/%d.%d", round, w, count)
					began := time.Now()
					if err := one.tryPut(path, []byte(path)); err != nil {
						t.Errorf("%s stops, write to %s after %v: %v", n.name, c.filers[w].name, time.Since(began), err)
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			}()
		}
		// uploads that began before end after the bucket has gone
		uploads := make(chan error, 2)
		for _, to := range []*filerNode{n, c.filers[(round+1)%3]} {
			go func() { uploads <- slowPut(to, fmt.Sprintf("/buckets/one/slow%d.%s", round, to.name), time.Second) }()
		}
		time.Sleep(time.Second)
		n.stop(os.Interrupt)
		for range 2 {
			require.NoError(t, <-uploads)
		}
		if round == 0 {
			shard := c.shard("one")
			require.NotEqual(t, n.address, shard.Owner)
			require.Equal(t, n.address, shard.Home)
		}
		time.Sleep(time.Second)
		c.startFiler(n)
		require.Eventually(t, func() bool { return c.shard("one").Owner == c.filers[0].address }, time.Minute, 100*time.Millisecond)
		time.Sleep(time.Second)
		close(stop)
		counts := map[bool]int{}
		for range 2 {
			count := <-writing
			counts[count > 0]++
			written += count
		}
		require.Equal(t, 2, counts[true])
		c.awaitCopies("one", c.filers[1], c.filers[2])
	}
	require.False(t, t.Failed())
	for _, n := range c.filers {
		one, found := c.only(n), 0
		for round := range c.filers {
			for _, to := range []*filerNode{c.filers[round], c.filers[(round+1)%3]} {
				require.Equal(t, string(slowContent), one.read(t, fmt.Sprintf("/buckets/one/slow%d.%s", round, to.name)), n.name)
			}
		}
		for round := range c.filers {
			dir := fmt.Sprintf("/buckets/one/round%d", round)
			for name := range one.list(t, dir) {
				require.Equal(t, dir+"/"+name, one.read(t, dir+"/"+name), n.name)
				found++
			}
		}
		require.Equal(t, written, found, n.name)
	}
	for _, n := range c.filers {
		log, err := os.ReadFile(filepath.Join(c.dir, n.name+".log"))
		require.NoError(t, err)
		require.NotContains(t, string(log), "sent the events of", "no owner died")
	}
}

// The master gives owners to buckets that are used, once it is told to, and
// takes them back only from a bucket that is deleted.
func TestMasterAssignsOwners(t *testing.T) {
	ctx := context.Background()
	c := startFilers(t, "leveldb3", 3)
	const buckets = 6
	name := func(i int) string { return fmt.Sprintf("auto%d", i) }
	for i := range buckets {
		_, err := c.s3.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(name(i))})
		require.NoError(t, err)
	}
	require.Empty(t, c.shell("s3.bucket.filer"))
	c.shell("s3.bucket.filer -assign=auto\ns3.bucket.filer -bucket=" + name(0) + " -assign=never")
	require.Contains(t, c.shell("s3.bucket.filer"), "assign by default: auto\nassign "+name(0)+": never")

	stop, writing := make(chan struct{}), make(chan int)
	go func() {
		count := 0
		defer func() { writing <- count }()
		for ; ; count++ {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			path := fmt.Sprintf("/buckets/%s/%d", name(count%buckets), count)
			// inline, as each bucket would take volumes of its own
			_, err := filer_pb.NewSeaweedFilerClient(c.filers[count/buckets%3].conn).CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/buckets/" + name(count%buckets),
				Entry: &filer_pb.Entry{Name: fmt.Sprint(count), Content: []byte(path), Attributes: &filer_pb.FuseAttributes{FileMode: 0o644}}})
			if err != nil {
				t.Errorf("write %s: %v", path, err)
				return
			}
			if _, err := http.Get("http://" + c.filers[0].address + "/buckets/no-such-bucket/x"); err != nil {
				t.Errorf("read: %v", err)
				return
			}
		}
	}()
	owned := func() map[string]int {
		owners := make(map[string]int)
		for _, line := range strings.Split(c.shell("s3.bucket.filer"), "\n") {
			if bucket, rest, found := strings.Cut(line, " owner:"); found && !strings.Contains(rest, "starting") {
				require.NotEqual(t, name(0), bucket)
				require.NotEqual(t, "no-such-bucket", bucket)
				require.NotEqual(t, ".system", bucket)
				owners[strings.Fields(rest)[0]]++
			}
		}
		return owners
	}
	sum := func(owners map[string]int) (all int) {
		for _, n := range owners {
			all += n
		}
		return all
	}
	require.Eventually(t, func() bool { return sum(owned()) == buckets-1 }, 2*time.Minute, time.Second)
	require.Len(t, owned(), 3, "every filer has some")
	time.Sleep(time.Second)
	close(stop)
	written := <-writing
	require.False(t, t.Failed())
	for _, n := range c.filers {
		for count := range written {
			path := fmt.Sprintf("/buckets/%s/%d", name(count%buckets), count)
			require.Eventually(t, func() bool { _, err := c.only(n).lookup(path); return err == nil }, 5*time.Second, 20*time.Millisecond, "%s at %s", path, n.name)
		}
	}

	require.NoError(t, c.remove("/buckets/"+name(1)))
	require.Eventually(t, func() bool { return !strings.Contains(c.shell("s3.bucket.filer"), name(1)) }, 100*time.Second, time.Second)
	require.Equal(t, buckets-2, sum(owned()))
}

// Two groups have a bucket of the same name, from before names were unique, and
// owners of their own.
func TestBucketOwnersOfFilerGroups(t *testing.T) {
	c := startFilers(t, "leveldb3", 4, "east", "east", "west", "west")
	groups := []string{"east", "west"}
	filers := map[string][]*filerNode{"east": c.filers[:2], "west": c.filers[2:]}
	for _, group := range groups {
		require.Eventually(t, func() bool {
			if c.only(filers[group][0]).tryPut("/buckets/one/name", []byte(group)) == nil {
				return true
			}
			c.shell("lock\ns3.bucket.names -release=one -apply\nunlock")
			return false
		}, time.Minute, time.Millisecond, "a filer may claim the name in between")
	}
	own := func(group string, n *filerNode) string {
		return c.shell("s3.bucket.filer -bucket=one -filer="+n.address, "-filerGroup="+group)
	}
	require.Contains(t, own("east", c.filers[2]), "no filers of group")
	for _, group := range groups {
		out := own(group, filers[group][0])
		require.Contains(t, out, "one owner:"+filers[group][0].address)
		require.Contains(t, out, "copy:"+filers[group][1].address)
	}
	list := func(group string) string { return c.shell("s3.bucket.filer", "-filerGroup="+group) }
	for _, group := range groups {
		require.Eventually(t, func() bool { return strings.Contains(list(group), "(up to date)") }, 30*time.Second, 200*time.Millisecond)
	}

	filers["east"][0].stop(os.Kill)
	require.Eventually(t, func() bool { return strings.Contains(list("east"), "one owner:"+filers["east"][1].address) }, 40*time.Second, 200*time.Millisecond)
	require.Contains(t, list("west"), "one owner:"+filers["west"][0].address)
	require.Equal(t, "east", c.only(filers["east"][1]).read(t, "/buckets/one/name"))
	for _, n := range filers["west"] {
		require.NoError(t, c.only(n).tryPut("/buckets/one/more", []byte("west")))
		require.Equal(t, "west", c.only(n).read(t, "/buckets/one/name"))
	}
}

func (c *cluster) chunkOf(path string) string {
	c.t.Helper()
	entry, err := c.lookup(path)
	require.NoError(c.t, err)
	require.Len(c.t, entry.Chunks, 1)
	return entry.Chunks[0].GetFileIdString()
}

func (c *cluster) hasChunk(fileId string) bool {
	c.t.Helper()
	resp, err := http.Get("http://" + c.master + "/" + fileId) // sent on to the volume server
	require.NoError(c.t, err)
	resp.Body.Close()
	require.Contains(c.t, []int{http.StatusOK, http.StatusNotFound}, resp.StatusCode)
	return resp.StatusCode == http.StatusOK
}

// The owner dies with changes that no copy has, and the next one can still read
// all that it lists.
func TestCopyThatTakesOverHasTheChunks(t *testing.T) {
	c := startFilers(t, "leveldb3", 3)
	owner, next, third := c.filers[0], c.filers[1], c.filers[2]
	first := c.only(owner)
	names := []string{"replaced", "deleted", "known"}
	for _, name := range names {
		require.NoError(t, first.tryPut("/buckets/one/"+name, []byte("old "+name)))
	}
	c.own("one", owner)
	c.awaitCopies("one", next, third)
	known := first.chunkOf("/buckets/one/known")
	require.NoError(t, first.tryPut("/buckets/one/known", []byte("new known")))
	require.Eventually(t, func() bool { return !c.hasChunk(known) }, 20*time.Second, 100*time.Millisecond, "every copy knows")

	time.Sleep(time.Second)
	for _, n := range []*filerNode{next, third} {
		n.stop(os.Kill)
	}
	replaced, deleted := first.chunkOf("/buckets/one/replaced"), first.chunkOf("/buckets/one/deleted")
	// or else the owner waits until the master knows that they are gone
	require.NoError(t, first.tryPut("/buckets/one/replaced?filerCopies=0", []byte("lost")))
	_, err := first.send(http.MethodDelete, "/buckets/one/deleted?filerCopies=0", nil)
	require.NoError(t, err)
	time.Sleep(4 * time.Second)
	owner.stop(os.Kill)
	require.Len(t, c.shard("one").UpToDate, 2)
	for _, n := range []*filerNode{next, third} {
		c.startFiler(n)
	}
	next = c.takenOver("one", owner)
	left := c.only(next)
	require.Eventually(t, func() bool { return left.tryPut("/buckets/one/after", []byte("new owner")) == nil }, 20*time.Second, 100*time.Millisecond)
	require.True(t, c.hasChunk(replaced) && c.hasChunk(deleted), "the new owner lists them")
	require.Equal(t, "old replaced", left.read(t, "/buckets/one/replaced"))
	require.Equal(t, "old deleted", left.read(t, "/buckets/one/deleted"))
	require.Equal(t, "new known", left.read(t, "/buckets/one/known"))

	c.startFiler(owner)
	c.awaitOwner("one", owner)
	c.awaitCopies("one", c.filers[1], c.filers[2])
	time.Sleep(3 * time.Second)
	require.True(t, c.hasChunk(replaced) && c.hasChunk(deleted), "the former owner has nothing to delete any more")
	require.NoError(t, left.tryPut("/buckets/one/replaced", []byte("again")))
	require.NoError(t, left.remove("/buckets/one/deleted"))
	require.Eventually(t, func() bool { return !c.hasChunk(replaced) && !c.hasChunk(deleted) }, 20*time.Second, 100*time.Millisecond)
	for _, n := range c.filers {
		require.Equal(t, "again", c.only(n).read(t, "/buckets/one/replaced"), n.name)
	}
}

func TestS3OperationsOnBucketOwners(t *testing.T) {
	c := startFilers(t, "leveldb3", 3)
	testS3Operations(t, c, func() { c.own("objects", c.filers[1]) })
}

// A client that was named the owner needs the filer it dialed no more.
func TestClientsGoToTheOwner(t *testing.T) {
	c := startFilers(t, "leveldb3", 3)
	ctx, creds := context.Background(), grpc.WithTransportCredentials(insecure.NewCredentials())
	_, err := c.s3.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("one")})
	require.NoError(t, err)
	c.own("one", c.filers[1])
	call := func() error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return pb.WithGrpcClient(ctx, false, 0, func(conn *grpc.ClientConn) error {
			client := filer_pb.NewSeaweedFilerClient(conn)
			if err := filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{Directory: "/buckets/one", Entry: &filer_pb.Entry{
				Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}}); err != nil {
				return err
			}
			if _, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/one", Name: "f"}); err != nil {
				return err
			}
			names := 0
			err := filer_pb.SeaweedList(ctx, client, "/buckets/one", "", func(*filer_pb.Entry, bool) error { names++; return nil }, "", false, 10)
			require.Equal(t, 1, names)
			return err
		}, c.filers[0].grpc, false, creds)
	}
	require.NoError(t, call())
	time.Sleep(time.Second)

	dialed := c.filers[0].cmd.Process
	require.NoError(t, dialed.Signal(syscall.SIGSTOP))
	err = call()
	require.NoError(t, dialed.Signal(syscall.SIGCONT))
	require.NoError(t, err)

	c.own("one", c.filers[2])
	require.NoError(t, call())
	time.Sleep(time.Second)
	c.filers[1].stop(syscall.SIGTERM)
	require.Eventually(t, func() bool { return call() == nil }, 10*time.Second, 100*time.Millisecond)
}

// hear returns the names that a subscriber of n knows of in dir.
func (c *cluster) hear(n *filerNode, dir string) *sync.Map {
	ctx, cancel := context.WithCancel(context.Background())
	c.t.Cleanup(cancel)
	clientId := int32(c.next.Add(1))
	stream, err := filer_pb.NewSeaweedFilerClient(n.conn).SubscribeMetadata(ctx, &filer_pb.SubscribeMetadataRequest{
		ClientName: "test", PathPrefix: dir + "/", SinceNs: time.Now().UnixNano(), ClientId: clientId, ClientEpoch: 1})
	require.NoError(c.t, err)
	names := &sync.Map{}
	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				return
			}
			for _, event := range append([]*filer_pb.SubscribeMetadataResponse{resp}, resp.Events...) {
				if old := event.GetEventNotification().GetOldEntry(); old != nil && event.Directory == dir {
					names.Delete(old.Name)
				}
				if entry := event.GetEventNotification().GetNewEntry(); entry != nil && filer_pb.MetadataEventTargetDirectory(event) == dir {
					names.Store(entry.Name, true)
				}
			}
		}
	}()
	return names
}

// The owner is killed while it is written to. Every change it has answered is
// at the filer that goes on.
func TestOwnerIsKilledAsItAnswers(t *testing.T) {
	c := startFilers(t, "leveldb3", 3)
	require.NoError(t, c.tryPut("/buckets/one/before", []byte("owner")))
	owner := c.filers[0]
	c.own("one", owner)
	for round := range 3 {
		c.awaitOwner("one", owner)
		c.awaitCopies("one", c.filers[1], c.filers[2])
		dir := fmt.Sprintf("/buckets/one/round%d", round)
		ctx, cancel := context.WithCancel(context.Background())
		heard := []*sync.Map{c.hear(c.filers[1], dir), c.hear(c.filers[2], dir)}
		var writing sync.WaitGroup
		answered := make([][]string, 48)
		for w := range answered {
			writing.Add(1)
			go func() {
				defer writing.Done()
				// also through another filer, which sends it to the owner
				client := filer_pb.NewSeaweedFilerClient(c.filers[w%2].conn)
				for i := 0; ctx.Err() == nil; i++ {
					name := fmt.Sprintf("%d.%d", w, i)
					if w%8 == 7 {
						if c.only(owner).tryPut(dir+"/"+name, []byte(name)) != nil {
							return
						}
						answered[w] = append(answered[w], name)
						continue
					}
					resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{Name: name, Content: []byte(name), Attributes: &filer_pb.FuseAttributes{FileMode: 0o644}}})
					if err != nil || resp.Error != "" {
						return
					}
					if w%8 == 6 {
						if _, err = client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: dir, OldName: name, NewDirectory: dir, NewName: "renamed" + name}); err != nil {
							return // it may be under either name
						}
						name = "renamed" + name
					}
					answered[w] = append(answered[w], name)
				}
			}()
		}
		time.Sleep(time.Second)
		owner.stop(os.Kill)
		cancel()
		writing.Wait()
		require.Empty(t, c.shard("one").TakenFrom, "it was handed over")
		next, all := c.takenOver("one", owner), slices.Concat(answered...)
		require.Equal(t, owner.address, c.shard("one").TakenFrom)
		var lost []string
		require.Eventually(t, func() bool {
			lost = nil
			there := map[string]bool{}
			err := filer_pb.SeaweedList(context.Background(), c.only(next).client, dir, "", func(entry *filer_pb.Entry, _ bool) error {
				there[entry.Name] = true
				return nil
			}, "", false, 100000)
			for _, name := range all {
				if !there[name] {
					lost = append(lost, name)
				}
			}
			return err == nil && len(there) > 0 // it may not know yet that it is the owner
		}, 20*time.Second, 100*time.Millisecond)
		t.Logf("round %d: %d answered, %d lost at %s", round, len(all), len(lost), next.name)
		require.Greater(t, len(all), 100)
		require.Empty(t, lost)
		there := slices.Sorted(maps.Keys(c.only(next).list(t, dir)))
		for k, names := range heard {
			var toldOf []string
			if !assert.Eventually(t, func() bool {
				toldOf = nil
				names.Range(func(name, _ any) bool { toldOf = append(toldOf, name.(string)); return true })
				slices.Sort(toldOf)
				return slices.Equal(there, toldOf)
			}, 20*time.Second, 200*time.Millisecond) {
				missing := slices.DeleteFunc(slices.Clone(there), func(name string) bool { return slices.Contains(toldOf, name) })
				extra := slices.DeleteFunc(toldOf, func(name string) bool { return slices.Contains(there, name) })
				t.Fatalf("subscriber of %s does not know of %d of %d files, like %v, and knows of %d that are not there, like %v",
					c.filers[k+1].name, len(missing), len(there), missing[:min(3, len(missing))], len(extra), extra[:min(3, len(extra))])
			}
		}
		t.Logf("round %d: subscribers know of all %d files", round, len(there))
		c.startFiler(owner)
	}

	c.awaitOwner("one", owner)
	c.awaitCopies("one", c.filers[1], c.filers[2])
	one := c.only(owner)
	position := func(n *filerNode) uint64 {
		resp, err := filer_pb.NewSeaweedFilerClient(n.conn).LookupBucketLogs(context.Background(), &filer_pb.LookupBucketLogsRequest{Buckets: []string{"one"}})
		require.NoError(t, err)
		return resp.Last["one"].GetPosition()
	}
	for i, option := range []string{"0", "1", "2"} {
		path := "/buckets/one/copies" + option
		require.NoError(t, one.tryPut(path+"?filerCopies="+option, []byte(option)))
		copied := []uint64{position(c.filers[1]), position(c.filers[2])}
		written := position(owner)
		behind := slices.DeleteFunc(copied, func(p uint64) bool { return p >= written })
		require.LessOrEqual(t, len(behind), 2-i)
	}
	require.ErrorContains(t, one.tryPut("/buckets/one/bad?filerCopies=some", nil), "400")
	require.Contains(t, strings.ReplaceAll(c.shell("fs.configure -locationPrefix=/buckets/one/tmp/ -filerCopies=0"), " ", ""), `"filerCopies":0`)
	for _, n := range c.filers[1:] {
		n.stop(os.Kill)
	}
	began := time.Now()
	require.NoError(t, one.tryPut("/buckets/one/alone", []byte("x")))
	t.Logf("without copies after %v", time.Since(began))
	require.Less(t, time.Since(began), 8*time.Second)
	began = time.Now()
	require.NoError(t, one.tryPut("/buckets/one/alone2", []byte("x")))
	require.Less(t, time.Since(began), 500*time.Millisecond, "the master knows by now")
}

// An owner that a power cut took the last changes from, or the disk, is back
// before a copy may take over.
func TestOwnerComesBackWithLess(t *testing.T) {
	c := startFilers(t, "leveldb3", 3)
	owner := c.filers[0]
	store, saved := filepath.Join(c.dir, owner.name+".store"), filepath.Join(c.dir, "saved")
	require.NoError(t, c.tryPut("/buckets/one/before", []byte("before")))
	c.own("one", owner)
	c.awaitCopies("one", c.filers[1], c.filers[2])
	for _, lost := range []string{"changes", "disk"} {
		owner.stop(os.Kill)
		require.NoError(t, os.RemoveAll(saved))
		if lost == "changes" {
			require.NoError(t, os.CopyFS(saved, os.DirFS(store)))
		} else {
			require.NoError(t, os.Mkdir(saved, 0o755))
		}
		c.startFiler(owner)
		one := c.only(owner)
		for i := range 100 {
			require.NoError(t, one.tryPut(fmt.Sprintf("/buckets/one/%s/%d", lost, i), []byte(lost)))
		}
		require.NoError(t, one.tryPut("/buckets/one/before", []byte("without "+lost)))

		owner.stop(os.Kill)
		require.NoError(t, os.RemoveAll(store))
		require.NoError(t, os.Rename(saved, store))
		began := time.Now()
		c.startFiler(owner)
		require.Equal(t, "without "+lost, one.read(t, "/buckets/one/before"))
		t.Logf("lost its %s: read after %v, owner %s, was %s", lost, time.Since(began), c.shard("one").Owner, owner.address)
		require.NoError(t, one.tryPut("/buckets/one/"+lost+"/after", []byte(lost)))
		c.awaitOwner("one", owner)
		c.awaitCopies("one", c.filers[1], c.filers[2])
		for _, n := range c.filers {
			require.Len(t, c.only(n).list(t, "/buckets/one/"+lost), 101, n.name)
			require.Equal(t, "without "+lost, c.only(n).read(t, "/buckets/one/before"), n.name)
		}
	}
}

// The owner dies and stays away. What clients ask another filer for meanwhile
// is answered once a copy has taken over, though they ask only once.
func TestRequestsWaitForTheNextOwner(t *testing.T) {
	c := startFilers(t, "leveldb3", 3)
	owner := c.filers[0]
	one := c.only(owner) // the others hear of a change later while a bucket has no owner
	for _, name := range []string{"read", "renamed", "linked", "removed", "deleted"} {
		require.NoError(t, one.tryPut("/buckets/one/d/"+name, []byte(name)))
	}
	require.NoError(t, one.tryPut("/buckets/two/f", []byte("two")))
	require.NoError(t, one.link("/buckets/one/d/read", "/buckets/one/d/also read"))
	linked, err := one.lookup("/buckets/one/d/read")
	require.NoError(t, err)
	require.NotEmpty(t, linked.HardLinkId)
	c.own("one", owner)
	c.own("two", c.filers[1])
	c.awaitCopies("one", c.filers[1], c.filers[2])
	other := c.only(c.filers[1])
	owner.stop(os.Kill)
	time.Sleep(200 * time.Millisecond) // what was on its way gets an error

	const d = "/buckets/one/d/"
	requests := map[string]func() error{
		"lookup": func() error { _, err := other.lookup(d + "read"); return err },
		"list": func() error {
			return filer_pb.SeaweedList(context.Background(), other.client, "/buckets/one/d", "", func(*filer_pb.Entry, bool) error { return nil }, "", false, 100)
		},
		"create": func() error {
			return other.addName(&filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileMode: 0o644}}, d+"created")
		},
		"rename": func() error { return other.rename(d+"renamed", d+"new name") },
		"link":   func() error { return other.link(d+"linked", d+"second name") },
		"remove": func() error { return other.remove(d + "removed") },
		"GET":    func() error { _, err := other.send(http.MethodGet, d+"read", nil); return err },
		"PUT":    func() error { return other.tryPut(d+"put", bytes.Repeat([]byte("put"), 100_000)) },
		"DELETE": func() error { _, err := other.send(http.MethodDelete, d+"deleted", nil); return err },
		"copy to another bucket": func() error {
			_, err := other.send(http.MethodPost, "/buckets/two/copied?cp.from="+d+"read", nil)
			return err
		},
		"TUS": func() error {
			_, err := other.send(http.MethodPost, "/.tus"+d+"tus", []byte("tus"), "Tus-Resumable", "1.0.0", "Upload-Length", "3", "Content-Type", "application/offset+octet-stream")
			return err
		},
		"link record": func() error {
			resp, err := other.client.KvGet(context.Background(), &filer_pb.KvGetRequest{Key: linked.HardLinkId})
			if err == nil && len(resp.Value) == 0 {
				err = fmt.Errorf("no record: %s", resp.Error)
			}
			return err
		},
	}
	var asking sync.WaitGroup
	for name, request := range requests {
		asking.Go(func() {
			began := time.Now()
			assert.NoError(t, request(), "%s after %v", name, time.Since(began))
		})
	}
	asking.Wait()
	c.takenOver("one", owner)
	var names []string
	for name := range other.list(t, "/buckets/one/d") {
		names = append(names, name)
	}
	require.ElementsMatch(t, []string{"read", "also read", "new name", "linked", "second name", "created", "put", "tus"}, names)
	require.Equal(t, "read", other.read(t, "/buckets/two/copied"))
	require.Equal(t, "tus", other.read(t, d+"tus"))
	require.Equal(t, strings.Repeat("put", 100_000), other.read(t, d+"put"))
}
