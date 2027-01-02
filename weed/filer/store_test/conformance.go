package store_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// TestFilerStoreConformance checks a store against the behavior the filer
// relies on: entries in and out of buckets, listings, key-value records,
// transactions and, when the store offers them, bucket tables and scans.
func TestFilerStoreConformance(t *testing.T, store filer.FilerStore) {
	ctx := context.Background()
	now := time.Now()
	dir := func(p string) *filer.Entry {
		return &filer.Entry{FullPath: util.FullPath(p), Attr: filer.Attr{Mode: os.ModeDir | 0755, Mtime: now, Crtime: now}}
	}
	file := func(p string, size uint64) *filer.Entry {
		return &filer.Entry{FullPath: util.FullPath(p), Attr: filer.Attr{Mode: 0644, Mtime: now, Crtime: now, FileSize: size}}
	}
	insert := func(t *testing.T, entries ...*filer.Entry) {
		t.Helper()
		for _, e := range entries {
			require.NoError(t, store.InsertEntry(ctx, e), "insert %s", e.FullPath)
		}
	}
	list := func(t *testing.T, d, start string, inclusive bool, limit int64, prefix string) []string {
		t.Helper()
		var names []string
		_, err := store.ListDirectoryPrefixedEntries(ctx, util.FullPath(d), start, inclusive, limit, prefix, func(e *filer.Entry) (bool, error) {
			names = append(names, e.Name())
			return true, nil
		})
		require.NoError(t, err, "list %s", d)
		return names
	}
	notFound := func(t *testing.T, p string) {
		t.Helper()
		_, err := store.FindEntry(ctx, util.FullPath(p))
		require.ErrorIs(t, err, filer_pb.ErrNotFound, "find %s", p)
	}

	if bucketAware, ok := store.(filer.BucketAware); ok {
		bucketAware.OnBucketCreation("bkt1")
		bucketAware.OnBucketCreation("bkt2")
	}
	insert(t, dir("/buckets"), dir("/buckets/bkt1"), dir("/buckets/bkt2"), dir("/buckets/bkt1/a"), dir("/buckets/bkt1/a/b"),
		file("/buckets/bkt1/top.txt", 1), file("/buckets/bkt1/a/x.txt", 2), file("/buckets/bkt1/a/b/y.txt", 3),
		file("/buckets/bkt2/top.txt", 4), dir("/buckets/bkt2/sub"), file("/buckets/bkt2/sub/deep.txt", 7),
		dir("/topics"), file("/topics/t.log", 5), file("/root.txt", 6), dir("/buckets/bkt1/order"))
	orderNames := []string{"B", "a", "a ", " ", "a_b", "a%b", "aXb", "a!b", "z", "~", "é", "日本"}
	for _, n := range orderNames {
		insert(t, file("/buckets/bkt1/order/"+n, 1))
	}

	t.Run("find and update", func(t *testing.T) {
		e, err := store.FindEntry(ctx, "/buckets/bkt1/a/x.txt")
		require.NoError(t, err)
		require.Equal(t, uint64(2), e.FileSize)
		e.FileSize = 20
		require.NoError(t, store.UpdateEntry(ctx, e))
		e, err = store.FindEntry(ctx, "/buckets/bkt1/a/x.txt")
		require.NoError(t, err)
		require.Equal(t, uint64(20), e.FileSize)
		insert(t, file("/buckets/bkt1/a/x.txt", 2))
		e, err = store.FindEntry(ctx, "/buckets/bkt1/a/x.txt")
		require.NoError(t, err)
		require.Equal(t, uint64(2), e.FileSize, "insert over an entry replaces it")
		e, err = store.FindEntry(ctx, "/buckets/bkt2/top.txt")
		require.NoError(t, err)
		require.Equal(t, uint64(4), e.FileSize, "same name in another bucket")
		e, err = store.FindEntry(ctx, "/buckets/bkt1")
		require.NoError(t, err)
		require.True(t, e.IsDirectory())
		notFound(t, "/buckets/bkt1/missing")
		require.NoError(t, store.UpdateEntry(filer.WithUpdateOnly(ctx), e), "the value that it has")

		// Another filer deletes the entry between the lookup and the update.
		for _, p := range []string{"/buckets/bkt1/a/gone.txt", "/topics/gone.txt"} {
			insert(t, file(p, 3))
			require.NoError(t, store.DeleteEntry(ctx, util.FullPath(p)))
			err := store.UpdateEntry(filer.WithUpdateOnly(ctx), file(p, 4))
			d, name := util.FullPath(p).DirAndName()
			if names := list(t, d, "", false, 100, "gone"); errors.Is(err, filer_pb.ErrNotFound) {
				require.Empty(t, names)
			} else { // a store that puts a value by its key
				require.NoError(t, err)
				require.Equal(t, []string{name}, names)
			}
			require.NoError(t, store.DeleteEntry(ctx, util.FullPath(p)))
		}
	})

	t.Run("list", func(t *testing.T) {
		require.Equal(t, []string{"a", "order", "top.txt"}, list(t, "/buckets/bkt1", "", false, 100, ""))
		require.Equal(t, []string{"x.txt"}, list(t, "/buckets/bkt1/a", "", false, 100, "x"))
		require.Equal(t, []string{"bkt1", "bkt2"}, list(t, "/buckets", "", false, 100, ""))
		require.Equal(t, []string{"buckets", "root.txt", "topics"}, list(t, "/", "", false, 100, ""))

		sorted := append([]string(nil), orderNames...)
		sort.Strings(sorted)
		require.Equal(t, sorted, list(t, "/buckets/bkt1/order", "", false, 100, ""), "byte order")
		require.Equal(t, []string{"a_b"}, list(t, "/buckets/bkt1/order", "", false, 100, "a_"), "_ is literal")
		require.Equal(t, []string{"a%b"}, list(t, "/buckets/bkt1/order", "", false, 100, "a%"), "% is literal")
		require.Equal(t, []string{"a!b"}, list(t, "/buckets/bkt1/order", "", false, 100, "a!"), "! is literal")
		// A store may hand over one look-ahead entry beyond the limit.
		first := func(names []string) string {
			t.Helper()
			require.NotEmpty(t, names)
			require.LessOrEqual(t, len(names), 2)
			return names[0]
		}
		require.Equal(t, "a%b", first(list(t, "/buckets/bkt1/order", "a!b", false, 1, "a")))
		require.Equal(t, "a%b", first(list(t, "/buckets/bkt1/order", "a%b", true, 1, "a")))
		require.Equal(t, []string{"aXb", "a_b"}, list(t, "/buckets/bkt1/order", "a%b", false, 100, "a"))
		require.Empty(t, list(t, "/buckets/bkt1/missing", "", false, 100, ""))

		var counted int
		last, err := store.ListDirectoryEntries(ctx, "/buckets/bkt1/order", "", false, 100, func(*filer.Entry) (bool, error) {
			counted++
			return counted < 3, nil
		})
		require.NoError(t, err)
		require.Equal(t, 3, counted)
		require.Equal(t, sorted[2], last)
	})

	t.Run("key-value", func(t *testing.T) {
		keys := [][]byte{[]byte("short"), []byte("hardlink-00000001"), []byte("/looks/like/a/path"), {0xfc, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, '/', 'x'}, {0}}
		for i, k := range keys {
			require.NoError(t, store.KvPut(ctx, k, []byte(fmt.Sprintf("v%d", i))))
		}
		require.NoError(t, store.KvPut(ctx, keys[1], []byte("v1b")))
		for i, k := range keys {
			v, err := store.KvGet(ctx, k)
			require.NoError(t, err)
			want := fmt.Sprintf("v%d", i)
			if i == 1 {
				want = "v1b"
			}
			require.Equal(t, want, string(v), "key %q", k)
		}
		values, err := store.KvBatchGet(ctx, append(keys, []byte("missing")))
		require.NoError(t, err)
		require.Len(t, values, len(keys))
		require.Equal(t, "v1b", string(values[string(keys[1])]))
		require.Equal(t, "v3", string(values[string(keys[3])]))
		require.NoError(t, store.KvDelete(ctx, keys[0]))
		_, err = store.KvGet(ctx, keys[0])
		require.True(t, errors.Is(err, filer.ErrKvNotFound), "deleted key: %v", err)
		require.Equal(t, []string{"buckets", "root.txt", "topics"}, list(t, "/", "", false, 100, ""), "key-value records are not entries")
	})

	t.Run("transaction", func(t *testing.T) {
		begin := func() context.Context {
			txCtx, err := store.BeginTransaction(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { store.RollbackTransaction(txCtx) })
			return txCtx
		}
		txCtx := begin()
		require.NoError(t, store.InsertEntry(txCtx, file("/buckets/bkt1/rolledback", 1)))
		require.NoError(t, store.RollbackTransaction(txCtx))
		notFound(t, "/buckets/bkt1/rolledback")

		txCtx = begin()
		require.NoError(t, store.InsertEntry(txCtx, file("/buckets/bkt1/committed", 1)))
		require.NoError(t, store.KvPut(txCtx, []byte("tx-key"), []byte("tx-value")))
		require.NoError(t, store.CommitTransaction(txCtx))
		_, err := store.FindEntry(ctx, "/buckets/bkt1/committed")
		require.NoError(t, err)
		v, err := store.KvGet(ctx, []byte("tx-key"))
		require.NoError(t, err)
		require.Equal(t, "tx-value", string(v))
		require.NoError(t, store.DeleteEntry(ctx, "/buckets/bkt1/committed"))
		notFound(t, "/buckets/bkt1/committed")
	})

	if scanner, ok := store.(filer.EntryScanner); ok {
		t.Run("scan", func(t *testing.T) {
			inOrder, _ := store.(filer.InOrderScanner)
			scan := func(root string) map[string]bool {
				var mu sync.Mutex // the store may read several directories at once
				seen, twice, early := map[string]bool{}, []string{}, map[string]string{}
				require.NoError(t, scanner.ScanEntries(ctx, util.FullPath(root), func(_ context.Context, e *filer.Entry) error {
					mu.Lock()
					defer mu.Unlock()
					path := string(e.FullPath)
					if seen[path] {
						twice = append(twice, path)
					}
					seen[path] = true
					if child, found := early[path]; found && inOrder != nil && inOrder.ScansInOrder() {
						return fmt.Errorf("%s came after %s", path, child)
					}
					dir, _ := e.FullPath.DirAndName()
					if !seen[dir] {
						early[dir] = path
					}
					return nil
				}))
				require.Empty(t, twice, "seen twice")
				return seen
			}
			all := scan("/")
			for _, p := range []string{"/buckets", "/buckets/bkt1", "/buckets/bkt1/a/b/y.txt", "/buckets/bkt2/top.txt", "/topics/t.log", "/root.txt", "/buckets/bkt1/order/日本"} {
				require.True(t, all[p], "scan / misses %s", p)
			}
			for p := range all {
				require.Equal(t, byte('/'), p[0], "scan / returned %q", p)
			}
			bkt1 := scan("/buckets/bkt1/a")
			require.Equal(t, map[string]bool{"/buckets/bkt1/a": true, "/buckets/bkt1/a/x.txt": true, "/buckets/bkt1/a/b": true, "/buckets/bkt1/a/b/y.txt": true}, bkt1)
		})
	}

	if lister, ok := store.(filer.RecursiveLister); ok {
		t.Run("recursive listing", func(t *testing.T) {
			listAll := func(t *testing.T, d, start, prefix string, limit int64) ([]string, error) {
				t.Helper()
				var paths []string
				for {
					n := 0
					last, err := lister.ListRecursivePrefixedEntries(ctx, util.FullPath(d), util.FullPath(start), prefix, limit, func(e *filer.Entry) (bool, error) {
						paths = append(paths, string(e.FullPath))
						n++
						return true, nil
					})
					if err != nil || int64(n) < limit {
						return paths, err
					}
					start = string(last)
				}
			}
			root := "/buckets/bkt1/rec"
			if _, err := listAll(t, root, "", "", 10); errors.Is(err, filer.ErrUnsupportedRecursiveListing) {
				t.Skip(err)
			}
			insert(t, dir(root), dir(root+"/a"), dir(root+"/a/y"), dir(root+"/a-b"), dir(root+"/日本"),
				file(root+"/a+b", 1), file(root+"/a/x", 1), file(root+"/a/y/z", 1), file(root+"/a-b/x", 1),
				file(root+"/a0", 1), file(root+"/日本/x", 1), file(root+"/%_!", 1), file("/buckets/bkt1/rec0", 1))
			rel := func(names ...string) []string {
				for i, n := range names {
					names[i] = root + "/" + n
				}
				return names
			}
			all := rel("%_!", "a", "a+b", "a-b", "a-b/x", "a/x", "a/y", "a/y/z", "a0", "日本", "日本/x")
			for _, limit := range []int64{1000, 3, 1} {
				got, err := listAll(t, root, "", "", limit)
				require.NoError(t, err)
				require.Equal(t, all, got, "limit %d", limit)
			}
			got, err := listAll(t, root, "", "a/", 1000)
			require.NoError(t, err)
			require.Equal(t, rel("a/x", "a/y", "a/y/z"), got)
			got, err = listAll(t, root, "", "a", 2)
			require.NoError(t, err)
			require.Equal(t, rel("a", "a+b", "a-b", "a-b/x", "a/x", "a/y", "a/y/z", "a0"), got)
			got, err = listAll(t, root, "", "%_", 1000)
			require.NoError(t, err)
			require.Equal(t, rel("%_!"), got, "% and _ are literal")
			got, err = listAll(t, root, root+"/a-b/x", "", 1000)
			require.NoError(t, err)
			require.Equal(t, rel("a/x", "a/y", "a/y/z", "a0", "日本", "日本/x"), got)
			got, err = listAll(t, root+"/a", "", "", 1000)
			require.NoError(t, err)
			require.Equal(t, rel("a/x", "a/y", "a/y/z"), got)
			got, err = listAll(t, root, "/buckets/aaa/z", "", 1000)
			require.NoError(t, err)
			require.Equal(t, all, got, "a start path before the subtree")
			got, err = listAll(t, root, "/buckets/bkt2/a", "", 1000)
			require.NoError(t, err)
			require.Empty(t, got, "a start path past the subtree")
			got, err = listAll(t, "/topics", "", "", 1000)
			require.NoError(t, err)
			require.Equal(t, []string{"/topics/t.log"}, got)

			if bucketAware, ok := store.(filer.BucketAware); ok && bucketAware.CanDropWholeBucket() {
				for _, d := range []string{"/", "/buckets"} {
					_, err := listAll(t, d, "", "", 10)
					require.ErrorIs(t, err, filer.ErrUnsupportedRecursiveListing, "%s spans the bucket tables", d)
				}
			}
		})
	}

	t.Run("list without chunks", func(t *testing.T) { TestListingLeavesOutChunks(t, store, "/chunks") })

	t.Run("delete folder children", func(t *testing.T) {
		require.NoError(t, store.DeleteFolderChildren(ctx, "/buckets/bkt1/order"))
		require.Empty(t, list(t, "/buckets/bkt1/order", "", false, 100, ""))
		_, err := store.FindEntry(ctx, "/buckets/bkt1/a/x.txt")
		require.NoError(t, err, "a sibling directory keeps its children")
		_, err = store.FindEntry(ctx, "/buckets/bkt1/order")
		require.NoError(t, err, "the folder itself stays")
	})

	if bucketAware, ok := store.(filer.BucketAware); ok && bucketAware.CanDropWholeBucket() {
		t.Run("drop bucket", func(t *testing.T) {
			require.NoError(t, store.DeleteFolderChildren(ctx, "/buckets/bkt2"))
			for _, p := range []string{"/buckets/bkt2/top.txt", "/buckets/bkt2/sub", "/buckets/bkt2/sub/deep.txt"} {
				notFound(t, p)
			}
			_, err := store.FindEntry(ctx, "/buckets/bkt1/top.txt")
			require.NoError(t, err)
			bucketAware.OnBucketDeletion("bkt2")
		})
	}
}

// TestListingLeavesOutChunks checks that a listing hands over the chunks of a
// file unless it asked for the size they give, or for an ETag the file stores,
// in their place. A lookup under the context of such a listing reads them all
// the same: the filer reads an expired entry again that way to delete it. dir
// has to be empty.
func TestListingLeavesOutChunks(t *testing.T, store filer.FilerStore, dir util.FullPath) {
	ctx := context.Background()
	chunks := []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 5}, {FileId: "3,02637037d6", Offset: 5, Size: 4}}
	require.NoError(t, store.InsertEntry(ctx, &filer.Entry{FullPath: dir.Child("file"), Attr: filer.Attr{Mode: 0644}, Chunks: chunks}))
	require.NoError(t, store.InsertEntry(ctx, &filer.Entry{FullPath: dir.Child("object"), Attr: filer.Attr{Mode: 0644}, Chunks: chunks,
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("e2fc714c4727ee9395f324cd2e7f331f-2")}}))
	for _, tc := range []struct {
		name    string
		listCtx context.Context
		chunks  map[string]int
	}{
		{"whole entries", ctx, map[string]int{"file": 2, "object": 2}},
		{"no chunks", filer_pb.WithChunksOmitted(ctx), map[string]int{"file": 0, "object": 0}},
		{"chunks as ETag", filer_pb.WithChunksAsEtag(ctx), map[string]int{"file": 2, "object": 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listed := map[string]int{}
			_, err := store.ListDirectoryEntries(tc.listCtx, dir, "", false, 10, func(e *filer.Entry) (bool, error) {
				require.Equal(t, uint64(9), e.FileSize, e.Name())
				listed[e.Name()] = len(e.GetChunks())
				return true, nil
			})
			require.NoError(t, err)
			require.Equal(t, tc.chunks, listed)
			for name := range listed {
				e, err := store.FindEntry(tc.listCtx, dir.Child(name))
				require.NoError(t, err)
				require.Len(t, e.GetChunks(), 2, "lookup of %s", name)
			}
		})
	}
}
