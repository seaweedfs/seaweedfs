package weed_server

import (
	"context"
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// Any filer finds a file by its number, wherever its bucket is, and a copy that
// takes a bucket over goes on doing so.
func TestInodeIndexOfBucketsWithOwners(t *testing.T) {
	master := &shardMaster{leaseMs: 10_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var filers []*FilerServer
	for i := range 3 {
		fs := newShardTestFilerOn(t, address, newLevelDB3Store(t))
		fs.option.Host = pb.ServerAddress(strings.Replace(string(fs.option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
		filer.CountLinksForTesting(fs.filer)
		filers = append(filers, fs)
	}
	owner, copied, stranger := filers[0], filers[1], filers[2]
	create := func(fs *FilerServer, p string, inode uint64, indexed bool) {
		t.Helper()
		dir, name := path.Split(p)
		attributes := raceFileAttributes()
		attributes.Inode, attributes.Indexed, attributes.IndexedFromRoot = inode, indexed, indexed
		isDir := path.Clean(dir) == "/buckets"
		if isDir {
			attributes.FileMode |= 1 << 31
		}
		require.NoError(t, fs.filer.CreateEntry(ctx, filer.FromPbEntry(path.Clean(dir), &filer_pb.Entry{Name: name, IsDirectory: isDir, Attributes: attributes}), nil, false, false, nil, true, 255))
	}
	client := func(fs *FilerServer, do func(client filer_pb.SeaweedFilerClient) error) error {
		return pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, do)
	}
	find := func(fs *FilerServer, inode uint64, dir string) (found string, err error) {
		err = client(fs, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.LookupInode(ctx, &filer_pb.LookupInodeRequest{Inode: inode, Under: dir})
			if err == nil {
				found = path.Join(resp.Directory, resp.Entry.Name)
			}
			return err
		})
		return found, err
	}
	everywhere := func(inode uint64, p string, dirs ...string) {
		t.Helper()
		for i, fs := range filers {
			for _, dir := range append(dirs, "/", "/buckets") {
				found, err := find(fs, inode, dir)
				if p == "" {
					require.Equal(t, codes.NotFound, status.Code(err), "filer %d below %s: %v", i, dir, err)
					continue
				}
				require.NoError(t, err, "filer %d below %s", i, dir)
				require.Equal(t, p, found, "filer %d below %s", i, dir)
			}
		}
	}

	for _, fs := range []*FilerServer{owner, stranger} { // the copy hears of it later
		create(fs, "/buckets/b", 10, false)
	}
	create(owner, "/buckets/b/before", 11, true)
	master.move(owner.option.Host, copied.option.Host)
	for _, fs := range filers {
		create(fs, "/buckets/free", 20, true)
		create(fs, "/buckets/free/f", 21, true)
		fs.startBucketLease(fs.masterCtx)
		go fs.followBucketOwners(fs.masterCtx)
		go fs.keepBucketCopies(fs.masterCtx)
	}
	require.Eventually(t, func() bool { return master.isUpToDate(copied) }, 20*time.Second, 20*time.Millisecond)

	create(owner, "/buckets/b/f", 12, true)
	create(owner, "/buckets/b/old", 13, false)
	require.NoError(t, client(stranger, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.IndexInodes(ctx, &filer_pb.IndexInodesRequest{FromRoot: true, Items: []*filer_pb.IndexInodesRequest_Item{
			{Directory: "/buckets/b", Name: "old", Inode: 13}, {Directory: "/buckets/free", Name: "f", Inode: 21}, {Directory: "/", Name: "buckets", Inode: 1},
		}})
		return err
	}))
	everywhere(12, "/buckets/b/f", "/buckets/b")
	everywhere(13, "/buckets/b/old", "/buckets/b")
	everywhere(11, "/buckets/b/before", "/buckets/b")
	everywhere(20, "/buckets/free")
	everywhere(21, "/buckets/free/f", "/buckets/free")
	everywhere(99, "", "/buckets/b", "/buckets/free")

	create(copied, "/buckets/b", 10, false)
	hasPointer := func(fs *FilerServer, inode uint64) bool {
		bucket, err := fs.filer.BucketOfInode(ctx, inode)
		require.NoError(t, err)
		return bucket == "/buckets/b"
	}
	for _, inode := range []uint64{11, 12, 13} {
		require.Eventually(t, func() bool { return hasPointer(copied, inode) }, 10*time.Second, 20*time.Millisecond, "%d", inode)
		require.False(t, hasPointer(stranger, inode))
	}
	require.NoError(t, client(stranger, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/buckets/b", Name: "f"})
		return err
	}))
	require.Eventually(t, func() bool { return !hasPointer(copied, 12) }, 10*time.Second, 20*time.Millisecond)
	everywhere(12, "", "/buckets/b")

	master.move(copied.option.Host, owner.option.Host)
	for _, fs := range filers {
		require.NoError(t, fs.renewBucketLease(ctx))
	}
	everywhere(11, "/buckets/b/before", "/buckets/b")
	everywhere(13, "/buckets/b/old", "/buckets/b")

	// no answer of the owner is no proof that the file is gone
	master.move("127.0.0.1:9.1", owner.option.Host)
	require.NoError(t, stranger.renewBucketLease(ctx))
	_, err := find(stranger, 13, "/")
	require.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
}
