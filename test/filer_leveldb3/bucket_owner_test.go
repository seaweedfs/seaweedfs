package filer_leveldb3

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func (c *cluster) askMaster(ask func(client master_pb.SeaweedClient) error) {
	conn, err := grpc.NewClient(pb.ServerAddress(c.master).ToGrpcAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(c.t, err)
	defer conn.Close()
	require.NoError(c.t, ask(master_pb.NewSeaweedClient(conn)))
}

// own makes n the owner of a bucket that is not written to, once every filer
// has it and none
// can still take it for one without an owner.
func (c *cluster) own(bucket string, n *filerNode) {
	for _, filer := range c.filers {
		require.Eventually(c.t, func() bool {
			_, err := c.only(filer).lookup("/buckets/" + bucket)
			return err == nil
		}, 30*time.Second, 50*time.Millisecond, "%s has no %s", filer.name, bucket)
	}
	var known *master_pb.LookupBucketShardResponse
	c.askMaster(func(client master_pb.SeaweedClient) (err error) {
		known, err = client.LookupBucketShard(context.Background(), &master_pb.LookupBucketShardRequest{Buckets: []string{bucket}})
		return err
	})
	shard, before := &master_pb.BucketShard{Bucket: bucket, Owner: n.address}, ""
	if len(known.Shards) > 0 {
		shard.Version, before = known.Shards[0].Version, known.Shards[0].Owner
	}
	for _, other := range c.filers {
		if other != n {
			shard.Copies = append(shard.Copies, other.address)
		}
	}
	c.askMaster(func(client master_pb.SeaweedClient) error {
		resp, err := client.UpdateBucketShard(context.Background(), &master_pb.UpdateBucketShardRequest{Shard: shard, Filer: before, Force: before != ""})
		if err == nil && resp.Conflict {
			err = fmt.Errorf("the shard of %s has changed", bucket)
		}
		return err
	})
	time.Sleep(3 * time.Second)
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
		resp, err := client.LookupBucketShard(context.Background(), &master_pb.LookupBucketShardRequest{Buckets: []string{bucket}})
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

// takeOver makes n the owner instead of one that has stopped, once its lease
// has run out. The master refuses a copy that is not up to date.
func (c *cluster) takeOver(bucket string, n *filerNode) {
	c.t.Helper()
	require.Eventually(c.t, func() bool {
		shard := c.shard(bucket)
		next := &master_pb.BucketShard{Bucket: bucket, Version: shard.Version, Owner: n.address, Copies: []string{shard.Owner}}
		for _, copied := range shard.Copies {
			if copied != n.address {
				next.Copies = append(next.Copies, copied)
			}
		}
		stored := false
		c.askMaster(func(client master_pb.SeaweedClient) error {
			resp, err := client.UpdateBucketShard(context.Background(), &master_pb.UpdateBucketShardRequest{Shard: next, Filer: n.address})
			stored = err == nil && !resp.Conflict
			return nil
		})
		return stored
	}, 30*time.Second, 200*time.Millisecond, "%s takes over %s", n.name, bucket)
}

// The bucket goes from filer to filer as each owner is killed, and nothing that
// was written gets lost.
func TestCopiesTakeOver(t *testing.T) {
	ctx := context.Background()
	c := startFilers(t, "leveldb3", 3)
	require.NoError(t, c.tryPut("/buckets/one/before", []byte("owner")))
	c.own("one", c.filers[0])
	c.awaitCopies("one", c.filers[1], c.filers[2])

	_, err := c.s3.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("one"), Key: aws.String("object"), Body: strings.NewReader("s3")})
	require.NoError(t, err)
	written := 0
	for round, owner := range c.filers {
		dir := fmt.Sprintf("/buckets/one/round%d", round)
		for range 200 {
			require.NoError(t, c.tryPut(fmt.Sprintf("%s/%d", dir, written), []byte(fmt.Sprint(written))))
			written++
		}
		require.NoError(t, c.tryPut(dir+"/gone", []byte("gone")))
		require.NoError(t, c.remove(dir+"/gone"))
		next := c.filers[(round+1)%len(c.filers)]
		c.awaitCopies("one", next, c.filers[(round+2)%len(c.filers)])
		time.Sleep(time.Second) // the last changes are on their way

		owner.stop(os.Kill)
		c.takeOver("one", next)
		left := c.only(next)
		require.Eventually(t, func() bool { return left.tryPut(dir+"/after", []byte("new owner")) == nil }, 20*time.Second, 100*time.Millisecond)
		c.startFiler(owner)
		c.awaitCopies("one", owner, c.filers[(round+2)%len(c.filers)])
	}
	for _, n := range c.filers {
		one := c.only(n)
		require.Equal(t, "owner", one.read(t, "/buckets/one/before"), n.name)
		require.Equal(t, "s3", one.read(t, "/buckets/one/object"), n.name)
		for i := range written {
			require.Equal(t, fmt.Sprint(i), one.read(t, fmt.Sprintf("/buckets/one/round%d/%d", i/200, i)), n.name)
		}
		for round := range c.filers {
			require.Len(t, one.list(t, fmt.Sprintf("/buckets/one/round%d", round)), 201, n.name)
		}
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
