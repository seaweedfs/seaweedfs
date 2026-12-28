package filer_leveldb3

import (
	"context"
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
	conn, err := grpc.NewClient(pb.ServerAddress(c.master).ToGrpcAddress(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(c.t, err)
	defer conn.Close()
	client := master_pb.NewSeaweedClient(conn)
	known, err := client.LookupBucketShard(context.Background(), &master_pb.LookupBucketShardRequest{Buckets: []string{bucket}})
	require.NoError(c.t, err)
	shard, before := &master_pb.BucketShard{Bucket: bucket, Owner: n.address}, ""
	if len(known.Shards) > 0 {
		shard.Version, before = known.Shards[0].Version, known.Shards[0].Owner
	}
	for _, other := range c.filers {
		if other != n {
			shard.Copies = append(shard.Copies, other.address)
		}
	}
	resp, err := client.UpdateBucketShard(context.Background(), &master_pb.UpdateBucketShardRequest{Shard: shard, Filer: before, Force: before != ""})
	require.NoError(c.t, err)
	require.False(c.t, resp.Conflict)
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
