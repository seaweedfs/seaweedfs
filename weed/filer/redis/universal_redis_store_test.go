package redis

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func newTestStore(t *testing.T) (*UniversalRedisStore, util.FullPath) {
	t.Helper()

	if os.Getenv("RUN_REDIS_TESTS") != "1" {
		t.Skip("redis tests are disabled. Start a redis-server and set RUN_REDIS_TESTS=1 to enable, REDIS_ADDR defaults to 127.0.0.1:6379.")
	}

	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}

	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close redis client: %v", err)
		}
	})
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("connect to redis at %s: %v", addr, err)
	}

	store := &UniversalRedisStore{Client: client}

	dir := util.FullPath(fmt.Sprintf("/redis_test_%d", time.Now().UnixNano()))
	t.Cleanup(func() {
		if err := store.DeleteFolderChildren(ctx, dir); err != nil {
			t.Errorf("cleanup %s children: %v", dir, err)
		}
		if err := store.DeleteEntry(ctx, dir); err != nil {
			t.Errorf("cleanup %s: %v", dir, err)
		}
	})

	return store, dir
}

func insertTestEntry(t *testing.T, store *UniversalRedisStore, path util.FullPath) {
	t.Helper()

	now := time.Now()
	if err := store.InsertEntry(context.Background(), &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644},
	}); err != nil {
		t.Fatalf("InsertEntry %s: %v", path, err)
	}
}

func listNames(t *testing.T, store *UniversalRedisStore, dir util.FullPath) []string {
	t.Helper()

	names := []string{}
	if _, err := store.ListDirectoryEntries(context.Background(), dir, "", true, 100, func(entry *filer.Entry) (bool, error) {
		_, name := entry.DirAndName()
		names = append(names, name)
		return true, nil
	}); err != nil {
		t.Fatalf("ListDirectoryEntries %s: %v", dir, err)
	}
	return names
}

func indexMembers(t *testing.T, store *UniversalRedisStore, dir util.FullPath) []string {
	t.Helper()

	members, err := store.Client.SMembers(context.Background(), genDirectoryListKey(string(dir))).Result()
	if err != nil {
		t.Fatalf("read directory index of %s: %v", dir, err)
	}
	slices.Sort(members)
	return members
}

func TestListDirectoryEntriesRemovesOrphanedIndexMembers(t *testing.T) {
	store, dir := newTestStore(t)

	insertTestEntry(t, store, dir.Child("alive"))
	insertTestEntry(t, store, dir.Child("orphan"))

	if err := store.Client.Del(context.Background(), string(dir.Child("orphan"))).Err(); err != nil {
		t.Fatalf("drop value key: %v", err)
	}

	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "alive" {
		t.Fatalf("listed %v, want [alive]", names)
	}

	if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "alive" {
		t.Fatalf("directory index holds %v, want [alive]", members)
	}
}

// Orphaned members do not shorten the page: the listing reads on past them
// until it has handed over limit entries.
func TestListDirectoryEntriesFillsThePagePastOrphanedMembers(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()

	var want []string
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("f%02d", i)
		insertTestEntry(t, store, dir.Child(name))
		if i == 1 || i == 2 {
			if err := store.Client.Del(ctx, string(dir.Child(name))).Err(); err != nil {
				t.Fatalf("drop value key: %v", err)
			}
			continue
		}
		want = append(want, name)
	}

	var names []string
	lastFileName, err := store.ListDirectoryEntries(ctx, dir, "", false, 5, func(entry *filer.Entry) (bool, error) {
		names = append(names, entry.Name())
		return true, nil
	})
	if err != nil {
		t.Fatalf("ListDirectoryEntries %s: %v", dir, err)
	}
	if fmt.Sprint(names) != fmt.Sprint(want[:5]) || lastFileName != want[4] {
		t.Fatalf("listed %v up to %q, want %v up to %q", names, lastFileName, want[:5], want[4])
	}
}

func TestRemoveOrphanedDirectoryListMemberKeepsRecreatedEntry(t *testing.T) {
	store, dir := newTestStore(t)

	insertTestEntry(t, store, dir.Child("recreated"))

	store.removeOrphanedDirectoryListMember(context.Background(), dir, "recreated")

	if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "recreated" {
		t.Fatalf("directory index holds %v, want [recreated]", members)
	}

	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "recreated" {
		t.Fatalf("listed %v, want [recreated]", names)
	}
}

func TestRemoveOrphanedDirectoryListMemberKeepsDirectoryWithChildren(t *testing.T) {
	store, dir := newTestStore(t)

	sub := dir.Child("sub")
	insertTestEntry(t, store, sub)
	insertTestEntry(t, store, sub.Child("kid"))
	defer func() {
		if err := store.DeleteFolderChildren(context.Background(), sub); err != nil {
			t.Errorf("cleanup %s children: %v", sub, err)
		}
	}()

	// evict the directory's own value while its child index is live
	if err := store.Client.Del(context.Background(), string(sub)).Err(); err != nil {
		t.Fatalf("drop value key: %v", err)
	}

	if names := listNames(t, store, dir); len(names) != 0 {
		t.Fatalf("listed %v, want none", names)
	}

	if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "sub" {
		t.Fatalf("directory index holds %v, want [sub]", members)
	}

	if exists, err := store.Client.Exists(context.Background(), string(sub.Child("kid"))).Result(); err != nil || exists != 1 {
		t.Fatalf("child value key exists=%d err=%v, want it kept", exists, err)
	}
}

func TestDeleteFolderChildrenRemovesTheListing(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()

	insertTestEntry(t, store, dir.Child("obj"))

	// The directory entry going away must not take the listing with it; nothing
	// else records that the child is under this directory.
	if err := store.DeleteEntry(ctx, dir); err != nil {
		t.Fatalf("DeleteEntry %s: %v", dir, err)
	}
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "obj" {
		t.Errorf("child should still be listed after the directory entry is deleted, got %v", names)
	}

	// Deleting the children takes the listing with them, rather than leaving it behind.
	if err := store.DeleteFolderChildren(ctx, dir); err != nil {
		t.Fatalf("DeleteFolderChildren %s: %v", dir, err)
	}
	if n, err := store.Client.Exists(ctx, genDirectoryListKey(string(dir))).Result(); err != nil {
		t.Fatalf("exists %s: %v", dir, err)
	} else if n != 0 {
		t.Errorf("listing key should be removed with the children, still present")
	}
}

// What OverwritesAtOnce declares: an InsertEntry over an existing entry
// replaces the stored entry together with its expiry, and leaves the name
// listed once.
func TestInsertEntryOverAnExistingEntryReplacesIt(t *testing.T) {
	store, dir := newTestStore(t)
	if !store.OverwritesAtOnce() {
		t.Fatal("OverwritesAtOnce = false")
	}
	ctx := context.Background()
	path := dir.Child("replaced")
	now := time.Now()
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644, TtlSec: 3600},
	}); err != nil {
		t.Fatalf("InsertEntry %s: %v", path, err)
	}

	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0600, Inode: 4242},
	}); err != nil {
		t.Fatalf("InsertEntry over %s: %v", path, err)
	}

	got, err := store.FindEntry(ctx, path)
	if err != nil || got.Attr.Inode != 4242 || got.Attr.TtlSec != 0 {
		t.Fatalf("FindEntry = %+v, %v; want the second entry", got, err)
	}
	if ttl, err := store.Client.TTL(ctx, string(path)).Result(); err != nil || ttl != -1 {
		t.Fatalf("TTL of the stored entry = %v, %v; want none left from the first entry", ttl, err)
	}
	if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "replaced" {
		t.Fatalf("directory index holds %v, want [replaced]", members)
	}
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "replaced" {
		t.Fatalf("listed %v, want [replaced]", names)
	}
}

// A listing removes the entries it finds expired, so it has to judge them as
// the filer does. An overwrite keeps an S3 object's Crtime and moves its mtime,
// which its TTL counts from, and a directory never expires.
func TestListDirectoryEntriesExpiresAnEntryAsTheFilerDoes(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	old, recent := time.Now().Add(-2*time.Hour), time.Now().Add(-time.Minute)
	s3Object := map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
	for _, entry := range []*filer.Entry{
		{FullPath: dir.Child("expired-file"), Attr: filer.Attr{Crtime: old, Mtime: old, Mode: 0644, TtlSec: 3600}},
		{FullPath: dir.Child("expired-object"), Attr: filer.Attr{Crtime: old, Mtime: old, Mode: 0644, TtlSec: 3600}, Extended: s3Object},
		{FullPath: dir.Child("overwritten-object"), Attr: filer.Attr{Crtime: old, Mtime: recent, Mode: 0644, TtlSec: 3600}, Extended: s3Object},
		{FullPath: dir.Child("subdir"), Attr: filer.Attr{Crtime: old, Mtime: old, Mode: os.ModeDir | 0755, TtlSec: 3600}},
	} {
		if err := store.InsertEntry(ctx, entry); err != nil {
			t.Fatalf("InsertEntry %s: %v", entry.FullPath, err)
		}
	}

	names := listNames(t, store, dir)
	if len(names) != 2 || names[0] != "overwritten-object" || names[1] != "subdir" {
		t.Fatalf("listed %v, want [overwritten-object subdir]", names)
	}
	for name, kept := range map[string]bool{"expired-file": false, "expired-object": false, "overwritten-object": true, "subdir": true} {
		_, err := store.FindEntry(ctx, dir.Child(name))
		if kept && err != nil {
			t.Fatalf("%s is gone after the listing: %v", name, err)
		}
		if !kept && err != filer_pb.ErrNotFound {
			t.Fatalf("%s after the listing: %v, want it removed", name, err)
		}
	}
}
