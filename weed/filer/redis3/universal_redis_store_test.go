package redis3

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-redsync/redsync/v4"
	goredis "github.com/go-redsync/redsync/v4/redis/goredis/v9"
	"github.com/redis/go-redis/v9"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func newTestStore(t *testing.T) (*UniversalRedis3Store, util.FullPath) {
	t.Helper()

	if os.Getenv("RUN_REDIS_TESTS") != "1" {
		t.Skip("redis3 tests are disabled. Start a redis-server and set RUN_REDIS_TESTS=1 to enable, REDIS_ADDR defaults to 127.0.0.1:6379.")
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

	store := &UniversalRedis3Store{Client: client, redsync: redsync.New(goredis.NewPool(client))}

	dir := util.FullPath(fmt.Sprintf("/redis3_test_%d", time.Now().UnixNano()))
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

func listNames(t *testing.T, store *UniversalRedis3Store, dir util.FullPath) []string {
	t.Helper()

	names := []string{}
	if _, err := store.ListDirectoryEntries(context.Background(), dir, "", true, 100, func(entry *filer.Entry) (bool, error) {
		names = append(names, entry.Name())
		return true, nil
	}); err != nil {
		t.Fatalf("list %s: %v", dir, err)
	}
	return names
}

func TestDeleteEntryKeepsChildListing(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()

	now := time.Now()
	child := dir.Child("obj")
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: child,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644},
	}); err != nil {
		t.Fatalf("InsertEntry %s: %v", child, err)
	}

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
	if n, err := store.Client.Exists(ctx, genDirectoryListKey(string(dir))).Result(); err != nil {
		t.Fatalf("exists %s: %v", dir, err)
	} else if n != 0 {
		t.Errorf("listing key should be removed with the children, still present")
	}
}

func TestRemovingTheLastChildDropsTheListing(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()

	now := time.Now()
	child := dir.Child("obj")
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: child,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644},
	}); err != nil {
		t.Fatalf("InsertEntry %s: %v", child, err)
	}

	// An emptied listing must not leave its header behind: cleanup deletes such a
	// folder without touching the listing, so the key would never be collected.
	if err := store.DeleteEntry(ctx, child); err != nil {
		t.Fatalf("DeleteEntry %s: %v", child, err)
	}
	if n, err := store.Client.Exists(ctx, genDirectoryListKey(string(dir))).Result(); err != nil {
		t.Fatalf("exists %s: %v", dir, err)
	} else if n != 0 {
		t.Errorf("listing key should be gone once the last child is removed, still present")
	}
}

func TestDeleteFolderChildrenFailingADeleteKeepsTheListing(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	for _, name := range []string{"a", "b", "c"} {
		insertTestEntry(t, store, dir.Child(name), time.Now(), 0)
	}
	// a's value and child listing go through, then deleting b's value fails.
	failing := &failingCommands{name: "del"}
	failing.skip.Store(2)
	failing.left.Store(1)
	store.Client.AddHook(failing)
	if err := store.DeleteFolderChildren(ctx, dir); err == nil {
		t.Fatalf("DeleteFolderChildren succeeded although deleting a child failed")
	}
	if names := listNames(t, store, dir); fmt.Sprint(names) != "[b c]" {
		t.Errorf("listed %v after the failed delete, want [b c]", names)
	}
}

// Another filer creates a file in the folder while its list is being dropped.
func TestDeleteFolderChildrenKeepsANameAddedMeanwhile(t *testing.T) {
	store, dir := newTestStore(t)
	insertTestEntry(t, store, dir.Child("old"), time.Now(), 0)
	inserted := make(chan error, 1)
	refused := make(chan struct{}, 1)
	store.Client.AddHook(&refusedLock{key: store.getKey(genDirectoryListKey(string(dir))) + "lock", refused: refused})
	store.Client.AddHook(&beforeCommand{name: "del", key: store.getKey(genDirectoryListKey(string(dir))), fn: func() {
		done := make(chan struct{})
		go func() {
			defer close(done)
			inserted <- store.InsertEntry(context.Background(), &filer.Entry{FullPath: dir.Child("new"), Attr: filer.Attr{Crtime: time.Now(), Mtime: time.Now()}})
		}()
		select {
		case <-done:
		case <-refused: // it waits for the list's lock
		case <-time.After(10 * time.Second):
			t.Error("the insert neither finished nor asked for the list's lock")
		}
	}})

	if err := store.DeleteFolderChildren(context.Background(), dir); err != nil {
		t.Fatalf("DeleteFolderChildren: %v", err)
	}
	if err := <-inserted; err != nil {
		t.Fatalf("InsertEntry: %v", err)
	}

	if names := listNames(t, store, dir); !slices.Equal(names, []string{"new"}) {
		t.Fatalf("listed %v, want [new]", names)
	}
}

// The list's lock runs out while the children are deleted, and another filer
// creates a file in the folder.
func TestDeleteFolderChildrenKeepsANameAddedAfterTheLockRanOut(t *testing.T) {
	store, dir := newTestStore(t)
	insertTestEntry(t, store, dir.Child("old"), time.Now(), 0)
	store.Client.AddHook(&beforeCommand{name: "del", key: store.getKey(string(dir.Child("old"))), fn: func() {
		if err := store.Client.Del(context.Background(), store.getKey(genDirectoryListKey(string(dir)))+"lock").Err(); err != nil {
			t.Errorf("drop the lock: %v", err)
		}
		insertTestEntry(t, store, dir.Child("new"), time.Now(), 0)
	}})

	if err := store.DeleteFolderChildren(context.Background(), dir); err == nil {
		t.Error("DeleteFolderChildren succeeded without the lock")
	}

	if names := listNames(t, store, dir); !slices.Equal(names, []string{"new"}) {
		t.Fatalf("listed %v, want [new]", names)
	}
}

// Deleting the children takes longer than the lease of the list's lock.
func TestDeleteFolderChildrenHoldsTheLockPastItsLease(t *testing.T) {
	store, dir := newTestStore(t)
	lockKey := store.getKey(genDirectoryListKey(string(dir))) + "lock"
	for _, name := range []string{"a", "b"} {
		insertTestEntry(t, store, dir.Child(name), time.Now(), 0)
		store.Client.AddHook(&beforeCommand{name: "del", key: store.getKey(string(dir.Child(name))), fn: func() {
			time.Sleep(4500 * time.Millisecond)
			if n, err := store.Client.Exists(context.Background(), lockKey).Result(); err != nil || n != 1 {
				t.Errorf("before the delete of %s: lock exists %d, %v", name, n, err)
			}
		}})
	}

	if err := store.DeleteFolderChildren(context.Background(), dir); err != nil {
		t.Fatalf("DeleteFolderChildren: %v", err)
	}
	if names := listNames(t, store, dir); len(names) != 0 {
		t.Fatalf("listed %v, want none", names)
	}
}

// beforeCommand runs fn once, right before the first command of one name on key.
type beforeCommand struct {
	name string
	key  string
	fn   func()
	ran  atomic.Bool
}

func (h *beforeCommand) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *beforeCommand) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *beforeCommand) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if args := cmd.Args(); cmd.Name() == h.name && len(args) > 1 && args[1] == h.key && h.ran.CompareAndSwap(false, true) {
			h.fn()
		}
		return next(ctx, cmd)
	}
}

// refusedLock signals when a lock on key is asked for while it is held.
type refusedLock struct {
	key     string
	refused chan struct{}
}

func (h *refusedLock) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *refusedLock) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *refusedLock) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if set, ok := cmd.(*redis.BoolCmd); ok && err == nil && !set.Val() && cmd.Args()[1] == h.key {
			select {
			case h.refused <- struct{}{}:
			default:
			}
		}
		return err
	}
}

// A create that cannot get the list's lock leaves no value that is not listed.
func TestInsertEntryWithoutTheListLockWritesNoValue(t *testing.T) {
	store, dir := newTestStore(t)
	lockKey := store.getKey(genDirectoryListKey(string(dir))) + "lock"
	if err := store.Client.Set(context.Background(), lockKey, "another filer", 0).Err(); err != nil {
		t.Fatalf("hold the lock: %v", err)
	}
	t.Cleanup(func() { store.Client.Del(context.Background(), lockKey) })
	path := dir.Child("new")
	if err := store.InsertEntry(context.Background(), &filer.Entry{FullPath: path, Attr: filer.Attr{Crtime: time.Now(), Mtime: time.Now()}}); err == nil {
		t.Fatal("InsertEntry succeeded without the lock")
	}
	if _, err := store.FindEntry(context.Background(), path); err != filer_pb.ErrNotFound {
		t.Fatalf("FindEntry: %v, want not found", err)
	}
}

// A configured keyPrefix must scope every key the store writes: entry values,
// directory listings (and their skiplist nodes and locks), and Kv keys. The
// raw-key assertions below would still pass a round-trip check if reads and
// writes both dropped the prefix, so they check the actual key space.
func TestKeyPrefixScopesAllKeys(t *testing.T) {
	store, dir := newTestStore(t)
	store.keyPrefix = string(dir) + "_"
	kvKey := string(dir) + "_k"
	ctx := context.Background()

	now := time.Now()
	child := dir.Child("obj")
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: child,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644},
	}); err != nil {
		t.Fatalf("InsertEntry %s: %v", child, err)
	}
	if _, err := store.FindEntry(ctx, child); err != nil {
		t.Fatalf("FindEntry %s: %v", child, err)
	}
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "obj" {
		t.Fatalf("list %s: got %v", dir, names)
	}

	for _, raw := range []string{string(child), genDirectoryListKey(string(dir))} {
		if n, err := store.Client.Exists(ctx, raw).Result(); err != nil || n != 0 {
			t.Fatalf("key %q should not exist unprefixed: n=%d err=%v", raw, n, err)
		}
		if n, err := store.Client.Exists(ctx, store.keyPrefix+raw).Result(); err != nil || n != 1 {
			t.Fatalf("key %q should exist under the prefix: n=%d err=%v", raw, n, err)
		}
	}

	if err := store.KvPut(ctx, []byte(kvKey), []byte("v")); err != nil {
		t.Fatalf("KvPut: %v", err)
	}
	if v, err := store.KvGet(ctx, []byte(kvKey)); err != nil || string(v) != "v" {
		t.Fatalf("KvGet: v=%q err=%v", v, err)
	}
	if _, err := store.Client.Get(ctx, kvKey).Result(); err != redis.Nil {
		t.Fatalf("kv key should not exist unprefixed: err=%v", err)
	}
	if v, err := store.Client.Get(ctx, store.keyPrefix+kvKey).Result(); err != nil || v != "v" {
		t.Fatalf("kv key should exist under the prefix: v=%q err=%v", v, err)
	}
	if err := store.KvDelete(ctx, []byte(kvKey)); err != nil {
		t.Fatalf("KvDelete: %v", err)
	}
	if _, err := store.KvGet(ctx, []byte(kvKey)); err != filer.ErrKvNotFound {
		t.Fatalf("KvGet after delete: err=%v", err)
	}

	if err := store.DeleteFolderChildren(ctx, dir); err != nil {
		t.Fatalf("DeleteFolderChildren %s: %v", dir, err)
	}
	if names := listNames(t, store, dir); len(names) != 0 {
		t.Fatalf("listing should be empty once the children are deleted, got %v", names)
	}
	if err := store.DeleteEntry(ctx, dir); err != nil {
		t.Fatalf("DeleteEntry %s: %v", dir, err)
	}
	if keys, err := store.Client.Keys(ctx, store.keyPrefix+"*").Result(); err != nil || len(keys) != 0 {
		t.Fatalf("no prefixed keys should remain after cleanup: keys=%v err=%v", keys, err)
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
	if ttl, err := store.Client.TTL(ctx, store.getKey(string(path))).Result(); err != nil || ttl != -1 {
		t.Fatalf("TTL of the stored entry = %v, %v; want none left from the first entry", ttl, err)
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

func insertTestEntry(t *testing.T, store *UniversalRedis3Store, path util.FullPath, crtime time.Time, ttlSec int32) {
	t.Helper()
	if err := store.InsertEntry(context.Background(), &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: crtime, Mtime: crtime, Mode: 0644, TtlSec: ttlSec},
	}); err != nil {
		t.Fatalf("InsertEntry %s: %v", path, err)
	}
}

func TestListDirectoryEntriesStopsAtUnreadableMember(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	for _, name := range []string{"a", "b", "c"} {
		insertTestEntry(t, store, dir.Child(name), time.Now(), 0)
	}
	// Keep b in the index but make its value undecodable.
	if err := store.Client.Set(ctx, store.getKey(string(dir.Child("b"))), []byte{0xff}, 0).Err(); err != nil {
		t.Fatal(err)
	}
	var names []string
	last, err := store.ListDirectoryEntries(ctx, dir, "", true, 100, func(entry *filer.Entry) (bool, error) {
		names = append(names, entry.Name())
		return true, nil
	})
	if err == nil || last != "b" || fmt.Sprint(names) != "[a]" {
		t.Fatalf("listed %v through %q, err %v, want [a] and an error at b", names, last, err)
	}
}

func listingKeyExists(t *testing.T, store *UniversalRedis3Store, dir util.FullPath) bool {
	t.Helper()
	n, err := store.Client.Exists(context.Background(), store.getKey(genDirectoryListKey(string(dir)))).Result()
	if err != nil {
		t.Fatalf("exists %s: %v", dir, err)
	}
	return n != 0
}

// A listing that meets the name of an entry redis expired, or of one past its
// TTL, takes the name out of the directory's list.
func TestListingRemovesExpiredNames(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()

	insertTestEntry(t, store, dir.Child("evicted"), now, 3600)
	insertTestEntry(t, store, dir.Child("expired"), now.Add(-2*time.Hour), 3600)
	insertTestEntry(t, store, dir.Child("live"), now, 0)
	// what redis does once the TTL passes
	if err := store.Client.Del(ctx, store.getKey(string(dir.Child("evicted")))).Err(); err != nil {
		t.Fatalf("del: %v", err)
	}

	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "live" {
		t.Fatalf("listed %v, want [live]", names)
	}
	if n, err := store.Client.Exists(ctx, store.getKey(string(dir.Child("expired")))).Result(); err != nil || n != 0 {
		t.Fatalf("expired value still stored: n=%d err=%v", n, err)
	}

	if err := store.DeleteEntry(ctx, dir.Child("live")); err != nil {
		t.Fatalf("DeleteEntry: %v", err)
	}
	if listingKeyExists(t, store, dir) {
		t.Fatalf("listing key left behind by the expired names")
	}
}

func TestRemoveExpiredLeftover(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()

	if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child("never")); err != nil || removed {
		t.Fatalf("never written: removed=%v err=%v", removed, err)
	}

	insertTestEntry(t, store, dir.Child("live"), now, 0)
	if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child("live")); err != nil || removed {
		t.Fatalf("live: removed=%v err=%v", removed, err)
	}

	// an expired directory whose children are still listed keeps its name
	insertTestEntry(t, store, dir.Child("subdir"), now, 3600)
	insertTestEntry(t, store, dir.Child("subdir").Child("child"), now, 0)
	insertTestEntry(t, store, dir.Child("evicted"), now, 3600)
	for _, p := range []util.FullPath{dir.Child("subdir"), dir.Child("evicted")} {
		if err := store.Client.Del(ctx, store.getKey(string(p))).Err(); err != nil {
			t.Fatalf("del: %v", err)
		}
	}
	if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child("subdir")); err != nil || removed {
		t.Fatalf("subdir with children: removed=%v err=%v", removed, err)
	}
	if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child("evicted")); err != nil || !removed {
		t.Fatalf("evicted: removed=%v err=%v", removed, err)
	}

	var names []string
	if err := listChildren(ctx, store, store.getKey(genDirectoryListKey(string(dir))), "", func(name string) bool {
		names = append(names, name)
		return true
	}); err != nil {
		t.Fatalf("listChildren: %v", err)
	}
	if fmt.Sprint(names) != "[live subdir]" {
		t.Fatalf("directory list holds %v, want [live subdir]", names)
	}

	if err := store.DeleteFolderChildren(ctx, dir.Child("subdir")); err != nil {
		t.Fatalf("DeleteFolderChildren: %v", err)
	}
}

// An update that finds the value expired writes it again, and has to list the
// name again too: the cleanup of the expired value may have taken it out.
func TestUpdateEntryOfAnExpiredValueListsItAgain(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()
	path := dir.Child("updated")
	insertTestEntry(t, store, path, now, 3600)
	if err := store.Client.Del(ctx, store.getKey(string(path))).Err(); err != nil {
		t.Fatalf("del: %v", err)
	}
	if removed, err := store.RemoveExpiredLeftover(ctx, path); err != nil || !removed {
		t.Fatalf("RemoveExpiredLeftover = %v, %v", removed, err)
	}

	if err := store.UpdateEntry(ctx, &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644, TtlSec: 7200},
	}); err != nil {
		t.Fatalf("UpdateEntry: %v", err)
	}
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "updated" {
		t.Fatalf("listed %v, want [updated]", names)
	}
	if ttl, err := store.Client.TTL(ctx, store.getKey(string(path))).Result(); err != nil || ttl <= time.Hour || ttl > 2*time.Hour {
		t.Fatalf("TTL = %v, %v; want the update's 2h", ttl, err)
	}
}

// An update that finds the value expired lists the name before it writes the
// value back. Failing to list it leaves the value missing, so a retry lists it.
func TestUpdateEntryFailingToListTheNameRetries(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()
	path := dir.Child("updated")
	insertTestEntry(t, store, path, now, 3600)
	if err := store.Client.Del(ctx, store.getKey(string(path))).Err(); err != nil {
		t.Fatalf("del: %v", err)
	}
	if removed, err := store.RemoveExpiredLeftover(ctx, path); err != nil || !removed {
		t.Fatalf("RemoveExpiredLeftover = %v, %v", removed, err)
	}

	update := &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644, TtlSec: 7200},
	}
	// let the update's SET XX through, then fail the SET NX that takes the list lock
	failing := &failingCommands{name: "set"}
	store.Client.AddHook(failing)
	failing.skip.Store(1)
	failing.left.Store(1 << 20)
	if err := store.UpdateEntry(ctx, update); err == nil {
		t.Fatalf("UpdateEntry succeeded although the list lock failed")
	}
	failing.left.Store(0)
	if n, err := store.Client.Exists(ctx, store.getKey(string(path))).Result(); err != nil || n != 0 {
		t.Fatalf("value exists = %d, %v; want it left missing", n, err)
	}

	if err := store.UpdateEntry(ctx, update); err != nil {
		t.Fatalf("UpdateEntry retry: %v", err)
	}
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "updated" {
		t.Fatalf("listed %v, want [updated]", names)
	}
}

// A write under the list lock can outlast the lock's lease, so another filer's
// cleanup can remove the name before the value lands. The lost lease shows at
// unlock, and the name is listed again.
func TestInsertChildListsTheNameAgainAfterTheLeaseRanOut(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()
	key := store.getKey(genDirectoryListKey(string(dir)))
	path := dir.Child("updated")

	if err := insertChild(ctx, store, key, "updated", func() error {
		if err := store.Client.Del(ctx, key+"lock").Err(); err != nil {
			return err
		}
		if removed, err := store.removeOrphanedDirectoryListMember(ctx, dir, "updated"); err != nil || !removed {
			return fmt.Errorf("cleanup removed = %v, %v", removed, err)
		}
		return store.doInsertEntry(ctx, &filer.Entry{
			FullPath: path,
			Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644},
		})
	}); err != nil {
		t.Fatalf("insertChild: %v", err)
	}
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "updated" {
		t.Fatalf("listed %v, want [updated]", names)
	}
}

// A cleanup that found no value can outlast the list lock's lease, so another
// filer can list the name and write its value before the cleanup removes the
// name. The lost lease shows at unlock, and the name is listed again.
func TestCleanupListsTheNameAgainAfterTheLeaseRanOut(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()
	key := store.getKey(genDirectoryListKey(string(dir)))
	path := dir.Child("updated")
	if err := insertChild(ctx, store, key, "updated", nil); err != nil {
		t.Fatalf("insertChild: %v", err)
	}

	if err := removeChild(ctx, store, key, "updated", func() (bool, error) {
		if err := store.Client.Del(ctx, key+"lock").Err(); err != nil {
			return true, err
		}
		return false, store.UpdateEntry(ctx, &filer.Entry{
			FullPath: path,
			Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644},
		})
	}); err != nil {
		t.Fatalf("removeChild: %v", err)
	}
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "updated" {
		t.Fatalf("listed %v, want [updated]", names)
	}
}

// A cleanup can lose its lease and then fail partway through removing the
// name, after the name is already gone. The name is listed again all the same.
func TestCleanupFailingAfterTheLeaseRanOutListsTheNameAgain(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()
	key := store.getKey(genDirectoryListKey(string(dir)))
	insertTestEntry(t, store, dir.Child("a"), now, 0)
	if err := insertChild(ctx, store, key, "b", nil); err != nil {
		t.Fatalf("insertChild: %v", err)
	}

	// fail the node size read that follows the removal of b from its node
	failing := &failingCommands{name: "zlexcount"}
	store.Client.AddHook(failing)
	if err := removeChild(ctx, store, key, "b", func() (bool, error) {
		if err := store.Client.Del(ctx, key+"lock").Err(); err != nil {
			return true, err
		}
		if err := store.UpdateEntry(ctx, &filer.Entry{
			FullPath: dir.Child("b"),
			Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644},
		}); err != nil {
			return true, err
		}
		failing.left.Store(1)
		return false, nil
	}); err == nil {
		t.Fatalf("removeChild succeeded although reading the node failed")
	}
	if names := listNames(t, store, dir); len(names) != 2 || names[0] != "a" || names[1] != "b" {
		t.Fatalf("listed %v, want [a b]", names)
	}
}

// Listing the name again after a lost lease is the only thing that lists a
// value written in between, so a failed attempt is retried.
func TestRelistingAfterTheLeaseRanOutRetries(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()
	key := store.getKey(genDirectoryListKey(string(dir)))
	path := dir.Child("updated")

	// fail the list read of the first attempt to list the name again
	failing := &failingCommands{name: "get"}
	store.Client.AddHook(failing)
	if err := insertChild(ctx, store, key, "updated", func() error {
		if err := store.Client.Del(ctx, key+"lock").Err(); err != nil {
			return err
		}
		if removed, err := store.removeOrphanedDirectoryListMember(ctx, dir, "updated"); err != nil || !removed {
			return fmt.Errorf("cleanup removed = %v, %v", removed, err)
		}
		if err := store.doInsertEntry(ctx, &filer.Entry{
			FullPath: path,
			Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644},
		}); err != nil {
			return err
		}
		failing.left.Store(1)
		return nil
	}); err != nil {
		t.Fatalf("insertChild: %v", err)
	}
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "updated" {
		t.Fatalf("listed %v, want [updated]", names)
	}
}

// A list change can outlast the list lock's lease, and another filer's change
// based on an earlier read of the list can then drop the name. The lost lease
// shows at unlock, and the name is listed again.
func TestInsertEntryListsTheNameAgainAfterItsListChangeWasLost(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	key := store.getKey(genDirectoryListKey(string(dir)))

	// after the list write, the lock is gone and another filer, which read the
	// list before that write, removes the list's last name and with it the list
	store.Client.AddHook(&afterCommand{name: "set", key: key, fn: func() {
		if err := store.Client.Del(ctx, key+"lock", key).Err(); err != nil {
			t.Errorf("del: %v", err)
		}
	}})
	insertTestEntry(t, store, dir.Child("a"), time.Now(), 0)
	if names := listNames(t, store, dir); len(names) != 1 || names[0] != "a" {
		t.Fatalf("listed %v, want [a]", names)
	}
}

// Another filer creates the path while DeleteEntry is between dropping the value
// and unlisting the name. The create found the name listed and added none.
func TestDeleteEntryKeepsTheNameOfARecreatedEntry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recreate  bool
		failCheck bool
		want      []string
	}{
		{name: "deleted", want: []string{}},
		{name: "recreated meanwhile", recreate: true, want: []string{"file"}},
		{name: "check failed", failCheck: true, want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dir := newTestStore(t)
			path := dir.Child("file")
			insertTestEntry(t, store, path, time.Now(), 0)
			store.Client.AddHook(&afterCommand{name: "del", key: store.getKey(string(path)), fn: func() {
				if tc.recreate {
					insertTestEntry(t, store, path, time.Now(), 0)
				}
			}})
			if tc.failCheck {
				failing := &failingCommands{name: "exists"}
				failing.left.Store(1)
				store.Client.AddHook(failing)
			}

			if err := store.DeleteEntry(context.Background(), path); err != nil {
				t.Fatalf("DeleteEntry: %v", err)
			}

			if names := listNames(t, store, dir); !slices.Equal(names, tc.want) {
				t.Fatalf("listed %v, want %v", names, tc.want)
			}
		})
	}
}

// A TTL below zero is none, on an update as on an insert.
func TestUpdateEntryWithANegativeTtl(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()
	path := dir.Child("updated")
	insertTestEntry(t, store, path, now, 0)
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
	store, dir := newTestStore(t)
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

func TestDeleteEntryIf(t *testing.T) {
	store, dir := newTestStore(t)
	store_test.TestDeleteEntryIf(t, store, dir)
}
