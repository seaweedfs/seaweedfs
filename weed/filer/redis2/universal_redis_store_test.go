package redis2

import (
	"context"
	"crypto/fips140"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func newTestStore(t *testing.T, keyPrefix string) (*UniversalRedis2Store, util.FullPath) {
	t.Helper()

	if os.Getenv("RUN_REDIS_TESTS") != "1" {
		t.Skip("redis2 tests are disabled. Start a redis-server and set RUN_REDIS_TESTS=1 to enable, REDIS_ADDR defaults to 127.0.0.1:6379.")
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

	store := &UniversalRedis2Store{Client: client, keyPrefix: keyPrefix}

	dir := util.FullPath(fmt.Sprintf("/redis2_test_%d", time.Now().UnixNano()))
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

func insertTestEntry(t *testing.T, store *UniversalRedis2Store, path util.FullPath, ttlSec int32) {
	t.Helper()

	now := time.Now()
	if err := store.InsertEntry(context.Background(), &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644, TtlSec: ttlSec},
	}); err != nil {
		t.Fatalf("InsertEntry %s: %v", path, err)
	}
}

func listNames(t *testing.T, store *UniversalRedis2Store, dir util.FullPath) []string {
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

func indexMembers(t *testing.T, store *UniversalRedis2Store, dir util.FullPath) []string {
	t.Helper()

	members, err := store.Client.ZRangeByLex(context.Background(), store.getKey(genDirectoryListKey(string(dir))), &redis.ZRangeBy{Min: "-", Max: "+"}).Result()
	if err != nil {
		t.Fatalf("read directory index of %s: %v", dir, err)
	}
	return members
}

func TestListingLeavesOutChunks(t *testing.T) {
	store, dir := newTestStore(t, "")
	store_test.TestListingLeavesOutChunks(t, &Redis2Store{UniversalRedis2Store: UniversalRedis2Store{Client: store.Client}}, dir)
}

func TestListDirectoryEntriesRemovesOrphanedIndexMembers(t *testing.T) {
	for _, keyPrefix := range []string{"", "sw:"} {
		t.Run("keyPrefix="+keyPrefix, func(t *testing.T) {
			store, dir := newTestStore(t, keyPrefix)

			insertTestEntry(t, store, dir.Child("alive"), 0)
			insertTestEntry(t, store, dir.Child("orphan"), 0)

			if err := store.Client.Del(context.Background(), store.getKey(string(dir.Child("orphan")))).Err(); err != nil {
				t.Fatalf("drop value key: %v", err)
			}

			if names := listNames(t, store, dir); len(names) != 1 || names[0] != "alive" {
				t.Fatalf("listed %v, want [alive]", names)
			}

			if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "alive" {
				t.Fatalf("directory index holds %v, want [alive]", members)
			}
		})
	}
}

func TestRemoveOrphanedDirectoryListMemberKeepsRecreatedEntry(t *testing.T) {
	for _, keyPrefix := range []string{"", "sw:"} {
		t.Run("keyPrefix="+keyPrefix, func(t *testing.T) {
			store, dir := newTestStore(t, keyPrefix)

			path := dir.Child("recreated")
			insertTestEntry(t, store, path, 0)

			store.removeOrphanedDirectoryListMember(context.Background(), dir, "recreated")

			if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "recreated" {
				t.Fatalf("directory index holds %v, want [recreated]", members)
			}

			if names := listNames(t, store, dir); len(names) != 1 || names[0] != "recreated" {
				t.Fatalf("listed %v, want [recreated]", names)
			}
		})
	}
}

func TestRemoveOrphanedDirectoryListMemberKeepsDirectoryWithChildren(t *testing.T) {
	for _, keyPrefix := range []string{"", "sw:"} {
		t.Run("keyPrefix="+keyPrefix, func(t *testing.T) {
			store, dir := newTestStore(t, keyPrefix)

			sub := dir.Child("sub")
			insertTestEntry(t, store, sub, 0)
			insertTestEntry(t, store, sub.Child("kid"), 0)
			defer func() {
				if err := store.DeleteFolderChildren(context.Background(), sub); err != nil {
					t.Errorf("cleanup %s children: %v", sub, err)
				}
			}()

			// evict the directory's own value while its child index is live
			if err := store.Client.Del(context.Background(), store.getKey(string(sub))).Err(); err != nil {
				t.Fatalf("drop value key: %v", err)
			}

			if names := listNames(t, store, dir); len(names) != 0 {
				t.Fatalf("listed %v, want none", names)
			}

			if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "sub" {
				t.Fatalf("directory index holds %v, want [sub]", members)
			}

			if exists, err := store.Client.Exists(context.Background(), store.getKey(string(sub.Child("kid")))).Result(); err != nil || exists != 1 {
				t.Fatalf("child value key exists=%d err=%v, want it kept", exists, err)
			}
		})
	}
}

func TestRemoveOrphanedDirectoryListMemberSkipsSuperLargeDirectory(t *testing.T) {
	store, dir := newTestStore(t, "")
	store.loadSuperLargeDirectories([]string{string(dir)})

	// a member left from before the directory became super large
	if err := store.Client.ZAdd(context.Background(), store.getKey(genDirectoryListKey(string(dir))), redis.Z{Score: 0, Member: "legacy"}).Err(); err != nil {
		t.Fatalf("plant legacy member: %v", err)
	}

	store.removeOrphanedDirectoryListMember(context.Background(), dir, "legacy")

	if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "legacy" {
		t.Fatalf("directory index holds %v, want [legacy] untouched", members)
	}
}

func requireValueKey(t *testing.T, store *UniversalRedis2Store, path util.FullPath) {
	t.Helper()

	if exists, err := store.Client.Exists(context.Background(), store.getKey(string(path))).Result(); err != nil || exists != 1 {
		t.Fatalf("value key %s exists=%d err=%v, want it present", path, exists, err)
	}
}

func TestListDirectoryEntriesRemovesIndexMembersExpiredByRedis(t *testing.T) {
	store, dir := newTestStore(t, "")

	insertTestEntry(t, store, dir.Child("ttl"), 1)
	requireValueKey(t, store, dir.Child("ttl"))

	deadline := time.Now().Add(5 * time.Second)
	for {
		exists, err := store.Client.Exists(context.Background(), store.getKey(string(dir.Child("ttl")))).Result()
		if err != nil {
			t.Fatalf("check value key: %v", err)
		}
		if exists == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("redis did not expire the value key, the logical expiry path is not being bypassed")
		}
		time.Sleep(50 * time.Millisecond)
	}

	if names := listNames(t, store, dir); len(names) != 0 {
		t.Fatalf("listed %v, want none", names)
	}

	if members := indexMembers(t, store, dir); len(members) != 0 {
		t.Fatalf("directory index holds %v, want none", members)
	}
}

// A lookup finds nothing once redis has expired a value, and so cannot reach
// the member it left in the directory list; RemoveExpiredLeftover does.
func TestRemoveExpiredLeftoverRemovesTheMemberRedisLeft(t *testing.T) {
	for _, keyPrefix := range []string{"", "sw:"} {
		t.Run("keyPrefix="+keyPrefix, func(t *testing.T) {
			store, dir := newTestStore(t, keyPrefix)
			ctx := context.Background()

			insertTestEntry(t, store, dir.Child("expired"), 1)
			insertTestEntry(t, store, dir.Child("live"), 0)
			deadline := time.Now().Add(5 * time.Second)
			for {
				exists, err := store.Client.Exists(ctx, store.getKey(string(dir.Child("expired")))).Result()
				if err != nil {
					t.Fatalf("check value key: %v", err)
				}
				if exists == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("redis did not expire the value key")
				}
				time.Sleep(50 * time.Millisecond)
			}

			if _, err := store.FindEntry(ctx, dir.Child("expired")); err != filer_pb.ErrNotFound {
				t.Fatalf("FindEntry = %v, want not found", err)
			}
			if members := indexMembers(t, store, dir); len(members) != 2 {
				t.Fatalf("directory index holds %v after the lookup, want the expired member left in it", members)
			}

			for _, name := range []string{"live", "never-written"} {
				if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child(name)); err != nil || removed {
					t.Fatalf("RemoveExpiredLeftover %s = %v, %v, want nothing removed", name, removed, err)
				}
			}
			if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child("expired")); err != nil || !removed {
				t.Fatalf("RemoveExpiredLeftover = %v, %v, want the member removed", removed, err)
			}
			if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "live" {
				t.Fatalf("directory index holds %v, want only the live entry", members)
			}
			if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child("expired")); err != nil || removed {
				t.Fatalf("second RemoveExpiredLeftover = %v, %v, want nothing left to remove", removed, err)
			}
		})
	}
}

// logically expired (Crtime + TtlSec long past) while the physical key survives,
// because the redis TTL re-arms from the SET time
func insertLogicallyExpiredTestEntry(t *testing.T, store *UniversalRedis2Store, path util.FullPath) {
	t.Helper()

	created := time.Now().Add(-time.Hour)
	if err := store.InsertEntry(context.Background(), &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: created, Mtime: created, Mode: 0644, TtlSec: 60},
	}); err != nil {
		t.Fatalf("InsertEntry %s: %v", path, err)
	}
}

func TestListDirectoryEntriesDeletesLogicallyExpiredEntries(t *testing.T) {
	for _, keyPrefix := range []string{"", "sw:"} {
		t.Run("keyPrefix="+keyPrefix, func(t *testing.T) {
			store, dir := newTestStore(t, keyPrefix)

			insertLogicallyExpiredTestEntry(t, store, dir.Child("stale"))
			requireValueKey(t, store, dir.Child("stale"))

			if names := listNames(t, store, dir); len(names) != 0 {
				t.Fatalf("listed %v, want none", names)
			}

			if exists, err := store.Client.Exists(context.Background(), store.getKey(string(dir.Child("stale")))).Result(); err != nil || exists != 0 {
				t.Fatalf("value key exists=%d err=%v, want it deleted", exists, err)
			}

			if members := indexMembers(t, store, dir); len(members) != 0 {
				t.Fatalf("directory index holds %v, want none", members)
			}
		})
	}
}

func TestListDirectoryEntriesSkipsMissingAndExpiredMembersInOrder(t *testing.T) {
	for _, keyPrefix := range []string{"", "sw:"} {
		t.Run("keyPrefix="+keyPrefix, func(t *testing.T) {
			store, dir := newTestStore(t, keyPrefix)

			insertTestEntry(t, store, dir.Child("a"), 0)
			insertTestEntry(t, store, dir.Child("b"), 0)
			insertLogicallyExpiredTestEntry(t, store, dir.Child("c"))
			insertTestEntry(t, store, dir.Child("d"), 0)

			if err := store.Client.Del(context.Background(), store.getKey(string(dir.Child("b")))).Err(); err != nil {
				t.Fatalf("drop value key: %v", err)
			}

			if names := listNames(t, store, dir); fmt.Sprint(names) != "[a d]" {
				t.Fatalf("listed %v, want [a d]", names)
			}

			if members := indexMembers(t, store, dir); fmt.Sprint(members) != "[a d]" {
				t.Fatalf("directory index holds %v, want [a d]", members)
			}
		})
	}
}

func TestListDirectoryEntriesAcrossFetchBatches(t *testing.T) {
	store, dir := newTestStore(t, "")

	var want []string
	for i := 0; i < listFetchBatchSize+2; i++ {
		name := fmt.Sprintf("f%04d", i)
		insertTestEntry(t, store, dir.Child(name), 0)
		if i != listFetchBatchSize {
			want = append(want, name)
		}
	}

	// the first member of the second batch
	missing := dir.Child(fmt.Sprintf("f%04d", listFetchBatchSize))
	if err := store.Client.Del(context.Background(), store.getKey(string(missing))).Err(); err != nil {
		t.Fatalf("drop value key: %v", err)
	}

	var names []string
	if _, err := store.ListDirectoryEntries(context.Background(), dir, "", true, 1000, func(entry *filer.Entry) (bool, error) {
		names = append(names, entry.Name())
		return true, nil
	}); err != nil {
		t.Fatalf("ListDirectoryEntries %s: %v", dir, err)
	}
	if fmt.Sprint(names) != fmt.Sprint(want) {
		t.Fatalf("listed %v, want %v", names, want)
	}

	if members := indexMembers(t, store, dir); fmt.Sprint(members) != fmt.Sprint(want) {
		t.Fatalf("directory index holds %v, want %v", members, want)
	}
}

// Members dropped as missing or expired do not shorten the page: the listing
// reads on past them until it has handed over limit entries.
func TestListDirectoryEntriesFillsThePagePastDroppedMembers(t *testing.T) {
	store, dir := newTestStore(t, "")
	ctx := context.Background()

	var want []string
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("f%02d", i)
		switch {
		case i == 1:
			insertLogicallyExpiredTestEntry(t, store, dir.Child(name))
		case i == 2 || i == 3:
			insertTestEntry(t, store, dir.Child(name), 0)
			if err := store.Client.Del(ctx, store.getKey(string(dir.Child(name)))).Err(); err != nil {
				t.Fatalf("drop value key: %v", err)
			}
		default:
			insertTestEntry(t, store, dir.Child(name), 0)
			want = append(want, name)
		}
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

func TestListDirectoryEntriesStopsAtUnreadableMember(t *testing.T) {
	store, dir := newTestStore(t, "")
	ctx := context.Background()

	insertTestEntry(t, store, dir.Child("a"), 0)
	insertTestEntry(t, store, dir.Child("b"), 0)
	insertTestEntry(t, store, dir.Child("c"), 0)

	// a value of the wrong type makes its GET fail with something other than redis.Nil
	key := store.getKey(string(dir.Child("b")))
	if err := store.Client.Del(ctx, key).Err(); err != nil {
		t.Fatalf("drop value key: %v", err)
	}
	if err := store.Client.HSet(ctx, key, "f", "v").Err(); err != nil {
		t.Fatalf("plant hash: %v", err)
	}

	var names []string
	lastFileName, err := store.ListDirectoryEntries(ctx, dir, "", true, 100, func(entry *filer.Entry) (bool, error) {
		names = append(names, entry.Name())
		return true, nil
	})
	if err == nil {
		t.Fatal("ListDirectoryEntries returned no error for an unreadable member")
	}
	if fmt.Sprint(names) != "[a]" || lastFileName != "b" {
		t.Fatalf("listed %v up to %q, want [a] up to \"b\"", names, lastFileName)
	}
}

func TestDeleteEntryIf(t *testing.T) {
	store, dir := newTestStore(t, "")
	store_test.TestDeleteEntryIf(t, store, dir)
}

// TestScriptDigests checks that each pinned digest runScript sends with EVALSHA
// is the SHA-1 of the script it falls back to with EVAL. It hashes outside FIPS
// enforcement so it also runs under GODEBUG=fips140=only.
func TestScriptDigests(t *testing.T) {
	for _, s := range []struct{ name, src, sha1Hex string }{
		{"deleteIfUnchangedScript", deleteIfUnchangedScript, deleteIfUnchangedScriptSHA1},
	} {
		var sum [sha1.Size]byte
		fips140.WithoutEnforcement(func() { sum = sha1.Sum([]byte(s.src)) })
		if got := hex.EncodeToString(sum[:]); got != s.sha1Hex {
			t.Errorf("%s digest is %s, want %s", s.name, s.sha1Hex, got)
		}
	}
}

func TestDeleteIfUnchangedScriptOnlyDeletesSameBytes(t *testing.T) {
	store, dir := newTestStore(t, "")

	key := store.getKey(string(dir.Child("guarded")))
	if err := store.Client.Set(context.Background(), key, "v1", 0).Err(); err != nil {
		t.Fatalf("set: %v", err)
	}

	if deleted, err := runScript(context.Background(), store.Client, deleteIfUnchangedScript, deleteIfUnchangedScriptSHA1, []string{key}, []byte("v2")).Int(); err != nil || deleted != 0 {
		t.Fatalf("deleted=%d err=%v, want no delete on changed bytes", deleted, err)
	}

	if deleted, err := runScript(context.Background(), store.Client, deleteIfUnchangedScript, deleteIfUnchangedScriptSHA1, []string{key}, []byte("v1")).Int(); err != nil || deleted != 1 {
		t.Fatalf("deleted=%d err=%v, want delete on matching bytes", deleted, err)
	}

	if exists, err := store.Client.Exists(context.Background(), key).Result(); err != nil || exists != 0 {
		t.Fatalf("exists=%d err=%v, want key gone", exists, err)
	}

	if deleted, err := runScript(context.Background(), store.Client, deleteIfUnchangedScript, deleteIfUnchangedScriptSHA1, []string{key}, []byte("v1")).Int(); err != nil || deleted != -1 {
		t.Fatalf("deleted=%d err=%v, want -1 on a missing key", deleted, err)
	}
}

func TestDeleteEntryKeepsChildListing(t *testing.T) {
	store, dir := newTestStore(t, "")
	ctx := context.Background()

	insertTestEntry(t, store, dir.Child("obj"), 0)

	// The listing is the only record that the child sits under this directory, so
	// removing the directory entry must leave it alone. An entry that arrived after
	// the caller judged the directory empty would otherwise become unreachable.
	if err := store.DeleteEntry(ctx, dir); err != nil {
		t.Fatalf("DeleteEntry %s: %v", dir, err)
	}
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "obj" {
		t.Errorf("child should still be listed after the directory entry is deleted, got %v", names)
	}

	// DeleteFolderChildren owns that cleanup, and takes the listing with it
	if err := store.DeleteFolderChildren(ctx, dir); err != nil {
		t.Fatalf("DeleteFolderChildren %s: %v", dir, err)
	}
	if names := listNames(t, store, dir); len(names) != 0 {
		t.Errorf("listing should be empty once the children are deleted, got %v", names)
	}
	if n, err := store.Client.Exists(ctx, store.getKey(genDirectoryListKey(string(dir)))).Result(); err != nil {
		t.Fatalf("exists %s: %v", dir, err)
	} else if n != 0 {
		t.Errorf("listing key should be removed with the children, still present")
	}
}

// What OverwritesAtOnce declares: an InsertEntry over an existing entry
// replaces the stored entry together with its expiry, and leaves the name
// listed once.
func TestInsertEntryOverAnExistingEntryReplacesIt(t *testing.T) {
	for _, keyPrefix := range []string{"", "sw:"} {
		t.Run("keyPrefix="+keyPrefix, func(t *testing.T) {
			store, dir := newTestStore(t, keyPrefix)
			if !store.OverwritesAtOnce() {
				t.Fatal("OverwritesAtOnce = false")
			}
			ctx := context.Background()
			path := dir.Child("replaced")
			insertTestEntry(t, store, path, 3600)

			now := time.Now()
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
			if ttl, err := store.Client.TTL(ctx, store.getKey(string(path))).Result(); err != nil || ttl != -1 {
				t.Fatalf("TTL of the stored entry = %v, %v; want none left from the first entry", ttl, err)
			}
			if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "replaced" {
				t.Fatalf("directory index holds %v, want [replaced]", members)
			}
			if names := listNames(t, store, dir); len(names) != 1 || names[0] != "replaced" {
				t.Fatalf("listed %v, want [replaced]", names)
			}
		})
	}
}

// A listing removes the entries it finds expired, so it has to judge them as
// the filer does. An overwrite keeps an S3 object's Crtime and moves its mtime,
// which its TTL counts from, and a directory never expires.
func TestListDirectoryEntriesExpiresAnEntryAsTheFilerDoes(t *testing.T) {
	store, dir := newTestStore(t, "")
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

// A lookup can miss an entry the master holds, on a lagging replica. Its list
// is then not touched at all: removing the member and putting it back would
// reset the score given to it here.
func TestRemoveExpiredLeftoverLeavesTheListOfALiveEntryAlone(t *testing.T) {
	store, dir := newTestStore(t, "")
	ctx := context.Background()
	insertTestEntry(t, store, dir.Child("live"), 0)
	dirListKey := store.getKey(genDirectoryListKey(string(dir)))
	if err := store.Client.ZAdd(ctx, dirListKey, redis.Z{Score: 7, Member: "live"}).Err(); err != nil {
		t.Fatalf("mark the member: %v", err)
	}
	t.Cleanup(func() { store.Client.ZAdd(ctx, dirListKey, redis.Z{Score: 0, Member: "live"}) })

	if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child("live")); err != nil || removed {
		t.Fatalf("RemoveExpiredLeftover = %v, %v, want nothing removed", removed, err)
	}
	if score, err := store.Client.ZScore(ctx, dirListKey, "live").Result(); err != nil || score != 7 {
		t.Fatalf("member score = %v, %v, want the list of a live entry left alone", score, err)
	}
}

// failingCommands fails the next commands of one name before they reach redis,
// and the next pipelines that start with one.
type failingCommands struct {
	name string
	left atomic.Int32
}

func (h *failingCommands) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *failingCommands) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if cmds[0].Name() == h.name && h.left.Add(-1) >= 0 {
			err := errors.New("connection reset by peer")
			for _, cmd := range cmds {
				cmd.SetErr(err)
			}
			return err
		}
		return next(ctx, cmds)
	}
}

func (h *failingCommands) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == h.name && h.left.Add(-1) >= 0 {
			err := errors.New("connection reset by peer")
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	}
}

// The repair takes the member of an entry that is live again and has to put it
// back, since nothing else does. A restore that fails is reported and goes on
// until redis takes it.
func TestRemoveOrphanedDirectoryListMemberRestoresOnceRedisRecovers(t *testing.T) {
	store, dir := newTestStore(t, "")
	ctx := context.Background()
	insertTestEntry(t, store, dir.Child("recreated"), 0)
	failing := &failingCommands{name: "zadd"}
	store.Client.AddHook(failing)

	failing.left.Store(1 << 20)
	if removed, err := store.removeOrphanedDirectoryListMember(ctx, dir, "recreated"); err == nil || removed {
		t.Fatalf("repair = %v, %v, want the failed restore reported", removed, err)
	}
	if members := indexMembers(t, store, dir); len(members) != 0 {
		t.Fatalf("directory index holds %v while redis refuses the restore", members)
	}

	failing.left.Store(0)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if members := indexMembers(t, store, dir); len(members) == 1 && members[0] == "recreated" {
			return
		} else if time.Now().After(deadline) {
			t.Fatalf("directory index holds %v, want [recreated] once redis recovers", members)
		}
	}
}

func TestRemoveExpiredLeftoverReportsAFailedRemoval(t *testing.T) {
	store, dir := newTestStore(t, "")
	ctx := context.Background()
	dirListKey := store.getKey(genDirectoryListKey(string(dir)))
	if err := store.Client.Set(ctx, dirListKey, "not a sorted set", 0).Err(); err != nil {
		t.Fatalf("set %s: %v", dirListKey, err)
	}
	t.Cleanup(func() { store.Client.Del(ctx, dirListKey) })

	if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child("expired")); err == nil || removed {
		t.Fatalf("RemoveExpiredLeftover = %v, %v, want the failed removal reported", removed, err)
	}
}

// afterCommand runs do once, right after the next command of one name, sent alone
// or first in a pipeline. The store sees what do returns as the outcome; again
// sends the command another time.
type afterCommand struct {
	failingCommands
	do   func(again func() error) error
	done atomic.Bool
}

func (h *afterCommand) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if cmd.Name() == h.name && h.done.CompareAndSwap(false, true) {
			err = h.do(func() error { return next(ctx, cmd) })
			cmd.SetErr(err)
		}
		return err
	}
}

func (h *afterCommand) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		err := next(ctx, cmds)
		if cmds[0].Name() == h.name && h.done.CompareAndSwap(false, true) {
			err = h.do(func() error { return next(ctx, cmds) })
			for _, cmd := range cmds {
				cmd.SetErr(err)
			}
		}
		return err
	}
}

// Another filer creates the path while DeleteEntry or DeleteEntryIf is between dropping
// the value and unlisting the name. The create found the name listed and added none.
func TestDeleteEntryKeepsTheNameOfARecreatedEntry(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		t.Run(fmt.Sprintf("conditional %v", conditional), func(t *testing.T) { testKeepsTheNameOfARecreatedEntry(t, conditional) })
	}
}

func testKeepsTheNameOfARecreatedEntry(t *testing.T, conditional bool) {
	for _, tc := range []struct {
		name     string
		recreate bool
		removal  func(again func() error) error
		wantErr  bool
		want     []string
	}{
		{name: "deleted", want: []string{}},
		{name: "recreated meanwhile", recreate: true, want: []string{"file"}},
		{name: "recreated, and the removal sent again after a lost reply", recreate: true, want: []string{"file"},
			removal: func(again func() error) error { return again() }},
		{name: "recreated, and the reply to the removal lost", recreate: true, want: []string{"file"},
			removal: func(func() error) error { return io.EOF }, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dir := newTestStore(t, "")
			path := dir.Child("file")
			insertTestEntry(t, store, path, 0)
			deletes := "del"
			if conditional {
				deletes = "evalsha"
				if err := store.Client.ScriptLoad(context.Background(), deleteIfUnchangedScript).Err(); err != nil {
					t.Fatal(err)
				}
			}
			store.Client.AddHook(&afterCommand{failingCommands: failingCommands{name: deletes}, do: func(func() error) error {
				if tc.recreate {
					insertTestEntry(t, store, path, 0)
				}
				return nil
			}})
			if tc.removal != nil {
				store.Client.AddHook(&afterCommand{failingCommands: failingCommands{name: "zrem"}, do: tc.removal})
			}

			if conditional {
				if gone, err := store.DeleteEntryIf(context.Background(), path, func(*filer.Entry) bool { return true }); err != nil || !gone {
					t.Fatalf("DeleteEntryIf: gone %v, %v", gone, err)
				}
			} else if err := store.DeleteEntry(context.Background(), path); (err != nil) != tc.wantErr {
				t.Fatalf("DeleteEntry: %v", err)
			}

			if names := listNames(t, store, dir); !slices.Equal(names, tc.want) {
				t.Fatalf("listed %v, want %v", names, tc.want)
			}
		})
	}
}

// longestPage notes the most names one ZRANGEBYLEX has returned.
type longestPage struct {
	failingCommands
	names atomic.Int64
}

func (h *longestPage) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if page, ok := cmd.(*redis.StringSliceCmd); ok {
			h.names.Store(max(h.names.Load(), int64(len(page.Val()))))
		}
		return err
	}
}

// Redis serves nobody else while it collects names, so those of a large folder
// are not read all at once.
func TestDeleteFolderChildrenReadsTheNamesInPages(t *testing.T) {
	for _, keyPrefix := range []string{"", "sw:"} {
		for _, count := range []int{1, childDeleteBatchSize, 2*childDeleteBatchSize + 1} {
			t.Run(fmt.Sprintf("keyPrefix=%s/%d", keyPrefix, count), func(t *testing.T) {
				store, dir := newTestStore(t, keyPrefix)
				ctx := context.Background()
				keys := []string{store.getKey(genDirectoryListKey(string(dir)))}
				for i := 0; i < count; i++ {
					path := dir.Child(fmt.Sprintf("f%06d", i))
					insertTestEntry(t, store, path, 0)
					keys = append(keys, store.getKey(string(path)))
				}

				pages := &longestPage{}
				store.Client.AddHook(pages)
				if err := store.DeleteFolderChildren(ctx, dir); err != nil {
					t.Fatalf("DeleteFolderChildren %s: %v", dir, err)
				}
				if n := pages.names.Load(); n > childDeleteBatchSize {
					t.Errorf("read %d names at once, want at most %d", n, childDeleteBatchSize)
				}
				if n, err := store.Client.Exists(ctx, keys...).Result(); err != nil || n != 0 {
					t.Errorf("%d of %d keys are left, %v", n, len(keys), err)
				}
			})
		}
	}
}

// What another filer creates in a folder while its children are deleted, or in a
// folder among them that is empty already, either goes too or stays listed. A
// value whose name is gone is in redis for good: no other delete gets to it.
func TestDeleteFolderChildrenKeepsTheNamesOfEntriesCreatedMeanwhile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		lost    string // the command whose reply is lost after that
		refused string // the command redis does not get after that
	}{
		{name: "created meanwhile"},
		{name: "and the reply to the removal lost", lost: "zrem"},
		{name: "and the check after the removal failed", refused: "exists"},
		{name: "and the names not put back at once", refused: "zadd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dir := newTestStore(t, "")
			ctx := context.Background()
			names := []string{"b", "sub"}
			for i := 0; i < childDeleteBatchSize; i++ { // sub is on the second page
				names = append(names, fmt.Sprintf("c%06d", i))
			}
			for _, name := range names {
				insertTestEntry(t, store, dir.Child(name), 0)
			}
			lost := &afterCommand{failingCommands: failingCommands{name: tc.lost}, do: func(func() error) error { return io.EOF }}
			lost.done.Store(true)
			store.Client.AddHook(lost)
			refused := &failingCommands{name: tc.refused}
			store.Client.AddHook(refused)
			store.Client.AddHook(&afterCommand{failingCommands: failingCommands{name: "del"}, do: func(func() error) error {
				insertTestEntry(t, store, dir.Child("a"), 0) // new
				insertTestEntry(t, store, dir.Child("b"), 0) // its value has just been dropped
				insertTestEntry(t, store, dir.Child("sub").Child("new"), 0)
				lost.done.Store(false)
				refused.left.Store(1)
				return nil
			}})

			err, wantErr := store.DeleteFolderChildren(ctx, dir), tc.lost+tc.refused != ""
			if (err != nil) != wantErr {
				t.Fatalf("DeleteFolderChildren: %v, want an error: %v", err, wantErr)
			}
			want := []string{"a", "b"}
			if wantErr { // it ends with the page that failed
				want = append(want, "c000999", "sub")
			}
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
				if listed := listNames(t, store, dir); slices.Equal(listed, want) {
					break
				} else if time.Now().After(deadline) {
					t.Fatalf("listed %v, want %v", listed, want)
				}
			}
			if members := indexMembers(t, store, dir); !slices.Contains(members, "sub") {
				t.Errorf("directory index holds %v, not the folder with a new entry", members)
			}
			if listed := listNames(t, store, dir.Child("sub")); !slices.Equal(listed, []string{"new"}) {
				t.Errorf("listed %v in the folder with a new entry, want [new]", listed)
			}

			// a recursive delete empties the folders that are listed first
			folders := []util.FullPath{dir}
			if slices.Contains(listNames(t, store, dir), "sub") {
				folders = []util.FullPath{dir.Child("sub"), dir}
			}
			for _, folder := range folders {
				if err := store.DeleteFolderChildren(ctx, folder); err != nil {
					t.Fatalf("second DeleteFolderChildren %s: %v", folder, err)
				}
			}
			if left, err := store.Client.Keys(ctx, store.getKey(string(dir))+"*").Result(); err != nil || len(left) != 0 {
				t.Errorf("left in redis: %q, %v", left, err)
			}
		})
	}
}

// Redis has evicted the values of two nested folders and of a file in them, and
// only the lists are left. A folder in the evicted ones still has its value.
func TestDeleteFolderChildrenDropsTheListsOfEvictedFolders(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused=%v", refused), func(t *testing.T) {
			store, dir := newTestStore(t, "")
			ctx := context.Background()
			sub := dir.Child("sub")
			deep := sub.Child("deep")
			kept := deep.Child("kept")
			for _, path := range []util.FullPath{sub, deep, deep.Child("evicted"), deep.Child("file"), kept, kept.Child("file"), dir.Child("other")} {
				insertTestEntry(t, store, path, 0)
			}
			for _, path := range []util.FullPath{sub, deep, deep.Child("evicted")} {
				if err := store.Client.Del(ctx, store.getKey(string(path))).Err(); err != nil {
					t.Fatalf("evict %s: %v", path, err)
				}
			}

			if refused {
				look := &failingCommands{name: "exists"}
				look.left.Store(1)
				store.Client.AddHook(look)
				if err := store.DeleteFolderChildren(ctx, dir); err == nil {
					t.Fatalf("DeleteFolderChildren %s succeeded without a look at the folders in it", dir)
				}
			}
			if err := store.DeleteFolderChildren(ctx, dir); err != nil {
				t.Fatalf("DeleteFolderChildren %s: %v", dir, err)
			}
			if left, err := store.Client.Keys(ctx, store.getKey(string(dir))+"*").Result(); err != nil || len(left) != 0 {
				t.Errorf("left in redis: %q, %v", left, err)
			}
		})
	}
}

// DeleteFolderChildren leaves a super large directory alone, so the list it has
// from before it was one goes with its entry.
func TestDeleteFolderChildrenDropsTheOldListOfASuperLargeDirectory(t *testing.T) {
	store, dir := newTestStore(t, "")
	ctx := context.Background()
	big := dir.Child("big")
	insertTestEntry(t, store, big, 0)
	insertTestEntry(t, store, big.Child("old"), 0)
	t.Cleanup(func() { store.Client.Del(ctx, store.getKey(string(big.Child("old")))) })
	store.loadSuperLargeDirectories([]string{string(big)})

	for _, folder := range []util.FullPath{big, dir} {
		if err := store.DeleteFolderChildren(ctx, folder); err != nil {
			t.Fatalf("DeleteFolderChildren %s: %v", folder, err)
		}
	}
	for _, folder := range []util.FullPath{big, dir} {
		if members := indexMembers(t, store, folder); len(members) != 0 {
			t.Errorf("directory index of %s holds %v, want none", folder, members)
		}
	}
}

// Another filer deletes the entry after the update read it.
func TestUpdateEntryOfADeletedEntryListsItAgain(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int32 // to list the name
	}{
		{name: "listed at once"},
		{name: "listed in the background", failures: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dir := newTestStore(t, "")
			ctx := context.Background()
			path := dir.Child("updated")
			insertTestEntry(t, store, path, 0)
			if err := store.DeleteEntry(ctx, path); err != nil {
				t.Fatalf("DeleteEntry: %v", err)
			}
			failing := &failingCommands{name: "zadd"}
			failing.left.Store(tc.failures)
			store.Client.AddHook(failing)

			now := time.Now()
			if err := store.UpdateEntry(ctx, &filer.Entry{
				FullPath: path,
				Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644, TtlSec: 7200},
			}); err != nil {
				t.Fatalf("UpdateEntry: %v", err)
			}
			if ttl, err := store.Client.TTL(ctx, store.getKey(string(path))).Result(); err != nil || ttl <= time.Hour || ttl > 2*time.Hour {
				t.Fatalf("TTL = %v, %v; want the update's 2h", ttl, err)
			}
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
				if names := listNames(t, store, dir); slices.Equal(names, []string{"updated"}) {
					return
				} else if tc.failures == 0 || time.Now().After(deadline) {
					t.Fatalf("listed %v, want [updated]", names)
				}
			}
		})
	}
}

// A TTL below zero is none, on an update as on an insert.
func TestUpdateEntryWithANegativeTtl(t *testing.T) {
	store, dir := newTestStore(t, "")
	ctx := context.Background()
	now := time.Now()
	path := dir.Child("updated")
	insertTestEntry(t, store, path, 0)
	if err := store.UpdateEntry(ctx, &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644, TtlSec: -1},
	}); err != nil {
		t.Fatalf("UpdateEntry: %v", err)
	}
	if ttl, err := store.Client.TTL(ctx, store.getKey(string(path))).Result(); err != nil || ttl != -1 {
		t.Fatalf("TTL = %v, %v; want none", ttl, err)
	}
}

// Another filer renames the file after the update read it.
func TestUpdateOnlyDoesNotStoreARenamedEntryAgain(t *testing.T) {
	store, dir := newTestStore(t, "")
	path := dir.Child("renamed")
	entry := &filer.Entry{FullPath: path, Attr: filer.Attr{Crtime: time.Now(), Mode: 0644}}
	ctx := filer.WithUpdateOnly(context.Background())
	if err := store.InsertEntry(ctx, entry); err != nil {
		t.Fatalf("InsertEntry: %v", err)
	}
	if err := store.UpdateEntry(ctx, entry); err != nil {
		t.Fatalf("UpdateEntry of an entry that is there: %v", err)
	}
	if err := store.DeleteEntry(ctx, path); err != nil {
		t.Fatalf("DeleteEntry: %v", err)
	}
	if err := store.UpdateEntry(ctx, entry); err != filer_pb.ErrNotFound {
		t.Errorf("UpdateEntry: %v, want %v", err, filer_pb.ErrNotFound)
	}
	if _, err := store.FindEntry(ctx, path); err != filer_pb.ErrNotFound {
		t.Errorf("FindEntry: %v, want %v", err, filer_pb.ErrNotFound)
	}
}
