package weed_server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var requireBucketWrites = []string{"create", "exclusive create", "transaction"}

func (c *twoFilers) writeFile(ctx context.Context, how string, p util.FullPath) error {
	dir, name := p.DirAndName()
	entry := &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}
	return pb.WithFilerClient(false, 0, c.addrA, c.dial, func(client filer_pb.SeaweedFilerClient) error {
		if how != "transaction" {
			return filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{Directory: dir, Entry: entry, OExcl: how == "exclusive create"})
		}
		resp, err := client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
			LockKey:   string(p),
			RouteKey:  entryRouteKey(p),
			Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_PUT, Directory: dir, Entry: entry}},
		})
		if err != nil || resp.Error == "" {
			return err
		}
		return fmt.Errorf("%s: %w", resp.Error, filer_pb.FilerErrorToSentinel(resp.ErrorCode))
	})
}

// The refusal holds on the write owner that the write is forwarded to, and
// leaves nothing in the store.
func TestRequiredBucketIsMissing(t *testing.T) {
	required := filer_pb.WithBucketRequired(context.Background())
	for _, how := range requireBucketWrites {
		t.Run(how, func(t *testing.T) {
			c := newTwoFilers(t)
			setRing(c.fsA, 0, []pb.ServerAddress{c.addrB})
			setRing(c.fsB, 0, []pb.ServerAddress{c.addrB})
			if err := c.store.InsertEntry(context.Background(), newDirectoryEntry("/test-buckets/here", 2)); err != nil {
				t.Fatal(err)
			}

			if err := c.writeFile(required, how, "/test-buckets/gone/dir/k"); !errors.Is(err, filer_pb.ErrBucketDeleted) {
				t.Fatalf("write into a missing bucket: %v", err)
			}
			for _, p := range []string{"/test-buckets/gone", "/test-buckets/gone/dir", "/test-buckets/gone/dir/k"} {
				if raceTestHas(c.store, p) {
					t.Errorf("the refused write stored %s", p)
				}
			}
			for _, p := range []util.FullPath{"/test-buckets/here/dir/k", "/test-buckets/.system/k", "/etc/k"} {
				if err := c.writeFile(required, how, p); err != nil {
					t.Errorf("write %s: %v", p, err)
				}
			}
			if err := c.writeFile(context.Background(), how, "/test-buckets/gone/k"); err != nil || !raceTestHas(c.store, "/test-buckets/gone") {
				t.Errorf("other callers still get a missing bucket made: %v", err)
			}
		})
	}
}

// The write does not wait for one lookup after the other.
func TestRequiredBucketIsLookedUpBesideTheEntry(t *testing.T) {
	for _, how := range requireBucketWrites {
		t.Run(how, func(t *testing.T) {
			c := newTwoFilers(t)
			setRing(c.fsA, 0, []pb.ServerAddress{c.addrA})
			if err := c.store.InsertEntry(context.Background(), newDirectoryEntry("/test-buckets/b", 2)); err != nil {
				t.Fatal(err)
			}
			bucketRead := make(chan struct{})
			var once sync.Once
			c.store.afterFind = func(p util.FullPath) {
				switch p {
				case "/test-buckets/b":
					once.Do(func() { close(bucketRead) })
				case "/test-buckets/b/k":
					select {
					case <-bucketRead:
					case <-time.After(5 * time.Second):
						t.Error("the bucket is looked up only after the entry")
					}
				}
			}
			if err := c.writeFile(filer_pb.WithBucketRequired(context.Background()), how, "/test-buckets/b/k"); err != nil {
				t.Error(err)
			}
		})
	}
}

// The path locks do not keep out a filer that shares the store. What was stored
// by then stays: that filer may have put a new bucket and object there since.
func TestRequiredBucketIsDeletedByAnotherFiler(t *testing.T) {
	for _, how := range requireBucketWrites {
		t.Run(how, func(t *testing.T) {
			c := newTwoFilers(t)
			setRing(c.fsA, 0, []pb.ServerAddress{c.addrA})
			if err := c.store.InsertEntry(context.Background(), newDirectoryEntry("/test-buckets/b", 2)); err != nil {
				t.Fatal(err)
			}
			c.store.afterOp = func(op string, p util.FullPath) {
				if p == "/test-buckets/b/dir/k" {
					c.store.mu.Lock()
					delete(c.store.entries, "/test-buckets/b")
					c.store.mu.Unlock()
				}
			}
			if err := c.writeFile(filer_pb.WithBucketRequired(context.Background()), how, "/test-buckets/b/dir/k"); err == nil || errors.Is(err, filer_pb.ErrBucketDeleted) {
				t.Errorf("the write was answered with %v, which says that nothing was stored", err)
			}
			for p, want := range map[string]bool{"/test-buckets/b": false, "/test-buckets/b/dir": false, "/test-buckets/b/dir/k": true} {
				if raceTestHas(c.store, p) != want {
					t.Errorf("%s in the store: %v, want %v", p, !want, want)
				}
			}
		})
	}
}

func (c *twoFilers) renameFile(ctx context.Context, from, to util.FullPath) error {
	oldDir, oldName := from.DirAndName()
	newDir, newName := to.DirAndName()
	return pb.WithFilerClient(false, 0, c.addrA, c.dial, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName})
		return err
	})
}

// A bucket made again under the name of a deleted one is another bucket, also for a
// write over an entry that it has.
func TestWriteForAnEarlierBucketOfTheName(t *testing.T) {
	for _, how := range append([]string{"rename"}, requireBucketWrites...) {
		t.Run(how, func(t *testing.T) {
			c := newTwoFilers(t)
			setRing(c.fsA, 0, []pb.ServerAddress{c.addrB})
			setRing(c.fsB, 0, []pb.ServerAddress{c.addrB})
			ctx := context.Background()
			require.NoError(t, c.store.InsertEntry(ctx, newDirectoryEntry("/test-buckets/b", 7)))
			unnumbered := newDirectoryEntry("/test-buckets/old", 0)
			require.NoError(t, c.store.InsertEntry(ctx, unnumbered))

			write := func(inode uint64, p util.FullPath) error {
				ctx := filer_pb.WithBucketInode(filer_pb.WithBucketRequired(ctx), inode)
				if how != "rename" {
					return c.writeFile(ctx, how, p)
				}
				if err := c.writeFile(context.Background(), "create", "/test-buckets/b/source"); err != nil {
					return err
				}
				return c.renameFile(ctx, "/test-buckets/b/source", p)
			}
			for _, inode := range []uint64{6, math.MaxUint64} {
				if err := write(inode, "/test-buckets/b/dir/k"); err == nil || !strings.Contains(err.Error(), filer_pb.ErrBucketDeleted.Error()) {
					t.Fatalf("write for bucket %d: %v", inode, err)
				}
			}
			for _, p := range []string{"/test-buckets/b/dir", "/test-buckets/b/dir/k"} {
				require.False(t, raceTestHas(c.store, p), "the refused write stored %s", p)
			}
			require.NoError(t, write(7, "/test-buckets/b/dir/k"))
			if how != "rename" {
				require.NoError(t, write(unnumbered.ShownInode(), "/test-buckets/old/k"))
				require.NoError(t, write(6, "/test-buckets/.system/k"))
				require.NoError(t, write(6, "/etc/k"))
			}
			if how == "exclusive create" {
				return
			}
			stored, err := c.store.FindEntry(ctx, "/test-buckets/b/dir/k")
			require.NoError(t, err)
			require.Error(t, write(6, "/test-buckets/b/dir/k"))
			after, err := c.store.FindEntry(ctx, "/test-buckets/b/dir/k")
			require.NoError(t, err)
			require.Equal(t, stored.Attr, after.Attr, "the refused write changed the entry")
			require.NoError(t, write(7, "/test-buckets/b/dir/k"))
		})
	}
}

// A filer with its own store may have yet to replay a bucket just made.
func TestRequiredBucketIsWithItsOwner(t *testing.T) {
	for _, how := range requireBucketWrites {
		t.Run(how, func(t *testing.T) {
			c := newTwoFilers(t)
			storeA := newRenameTestStore()
			c.fsA.filer.Store = filer.NewFilerStoreWrapper(storeA)
			ring := []pb.ServerAddress{c.addrA, c.addrB}
			setRing(c.fsA, 0, ring)
			setRing(c.fsB, 0, ring)
			aloneAggregator(t, c.fsA).TrackPeerForTesting(c.addrB)

			var bucket, object util.FullPath
			for i := 0; bucket == "" || c.fsA.writeOwner(entryRouteKey(bucket)) != c.addrB || c.fsA.writeOwner(entryRouteKey(object)) != ""; i++ {
				bucket = util.FullPath(fmt.Sprintf("/test-buckets/new-%d", i))
				object = bucket.Child("k")
			}
			required := filer_pb.WithBucketRequired(context.Background())
			if err := c.writeFile(required, how, object); !errors.Is(err, filer_pb.ErrBucketDeleted) {
				t.Errorf("write into a bucket that no filer has: %v", err)
			}
			if err := c.store.InsertEntry(context.Background(), newDirectoryEntry(string(bucket), 2)); err != nil {
				t.Fatal(err)
			}
			if err := c.writeFile(required, how, object); err != nil || !raceTestHas(storeA, string(object)) {
				t.Errorf("write into a bucket that its owner has: %v", err)
			}

			// A bucket of before is still here.
			ctx := context.Background()
			require.NoError(t, c.store.InsertEntry(ctx, newDirectoryEntry(string(bucket), 8)))
			require.NoError(t, storeA.InsertEntry(ctx, newDirectoryEntry(string(bucket), 7)))
			object = bucket.Child("k")
			require.NoError(t, storeA.DeleteEntry(ctx, object))
			if err := c.writeFile(filer_pb.WithBucketInode(required, 9), how, object); !errors.Is(err, filer_pb.ErrBucketDeleted) {
				t.Errorf("write for a bucket that no filer has: %v", err)
			}
			if err := c.writeFile(filer_pb.WithBucketInode(required, 8), how, object); err != nil {
				t.Errorf("write for the bucket of its owner: %v", err)
			}
		})
	}
}

// The caller deletes the chunks it sent. It does not know the manifest that the
// filer folded them into.
func TestRequiredBucketIsMissingForAFoldedFile(t *testing.T) {
	fs, volume := newReuseManifestServer(t, newRenameTestStore())
	fs.filer.DirBucketsPath = "/test-buckets"
	required := metadata.NewIncomingContext(context.Background(), metadata.Pairs(filer_pb.RequireBucketKey, "true"))
	resp, err := fs.CreateEntry(required, &filer_pb.CreateEntryRequest{
		Directory: "/test-buckets/gone", Entry: walEntry(filer.SmallChunkManifestBatch + 10),
	})
	require.NoError(t, err)
	require.Equal(t, filer_pb.FilerError_BUCKET_DELETED, resp.ErrorCode)
	require.Equal(t, 1, volume.uploadCount())
	var queued []string
	fs.filer.FileIdDeletionQueue.Consume(func(fileIds []string) { queued = append(queued, fileIds...) })
	require.Len(t, queued, 1, "only the folded manifest is deleted")
	for _, chunk := range walChunkIds(walChunks(filer.SmallChunkManifestBatch + 10)) {
		require.NotEqual(t, chunk, filer.ChunkIdentity(queued[0]))
	}
}
