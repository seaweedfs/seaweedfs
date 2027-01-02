package redis

import (
	"context"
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

// A lookup finds nothing once a value is gone, and so cannot reach the member
// it left in the directory list; RemoveExpiredLeftover does.
func TestRemoveExpiredLeftoverRemovesTheMemberAGoneValueLeft(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()

	insertTestEntry(t, store, dir.Child("alive"))
	insertTestEntry(t, store, dir.Child("orphan"))
	if err := store.Client.Del(ctx, string(dir.Child("orphan"))).Err(); err != nil {
		t.Fatalf("drop value key: %v", err)
	}

	for _, name := range []string{"alive", "never-written"} {
		if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child(name)); err != nil || removed {
			t.Fatalf("RemoveExpiredLeftover %s = %v, %v, want nothing removed", name, removed, err)
		}
	}
	if removed, err := store.RemoveExpiredLeftover(ctx, dir.Child("orphan")); err != nil || !removed {
		t.Fatalf("RemoveExpiredLeftover = %v, %v, want the member removed", removed, err)
	}
	if members := indexMembers(t, store, dir); len(members) != 1 || members[0] != "alive" {
		t.Fatalf("directory index holds %v, want [alive]", members)
	}
}

// Recreate the file at a specific point in a listing, without sleeps.
type recreateDuringListing struct {
	redis.UniversalClient
	afterGet, beforeSRem func()
}

func (c *recreateDuringListing) Get(ctx context.Context, key string) *redis.StringCmd {
	cmd := c.UniversalClient.Get(ctx, key)
	if fn := c.afterGet; fn != nil {
		c.afterGet = nil
		fn()
	}
	return cmd
}

func (c *recreateDuringListing) SRem(ctx context.Context, key string, members ...interface{}) *redis.IntCmd {
	if fn := c.beforeSRem; fn != nil {
		c.beforeSRem = nil
		fn()
	}
	return c.UniversalClient.SRem(ctx, key, members...)
}

func TestListingExpiryKeepsRecreatedEntry(t *testing.T) {
	for _, when := range []string{"after GET", "before SREM"} {
		t.Run(when, func(t *testing.T) {
			store, dir := newTestStore(t)
			ctx := context.Background()
			path := dir.Child("recreated")
			old := time.Now().Add(-2 * time.Hour)
			if err := store.InsertEntry(ctx, &filer.Entry{
				FullPath: path,
				Attr:     filer.Attr{Crtime: old, Mtime: old, Mode: 0644, TtlSec: 3600},
			}); err != nil {
				t.Fatal(err)
			}

			client := &recreateDuringListing{UniversalClient: store.Client}
			store.Client = client
			recreate := func() { insertTestEntry(t, store, path) }
			if when == "after GET" {
				client.afterGet = recreate
			} else {
				client.beforeSRem = recreate
			}
			listNames(t, store, dir)
			if client.afterGet != nil || client.beforeSRem != nil {
				t.Fatal("listing did not reach the expected cleanup step")
			}
			if entry, err := store.FindEntry(ctx, path); err != nil || entry.TtlSec != 0 {
				t.Fatalf("replacement missing or still expiring: %v, %v", entry, err)
			}
			if names := listNames(t, store, dir); !slices.Equal(names, []string{"recreated"}) {
				t.Fatalf("listed %v, want [recreated]", names)
			}
		})
	}
}

type failingEval struct {
	redis.UniversalClient
}

func (c *failingEval) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
	cmd := redis.NewCmd(ctx)
	cmd.SetErr(errors.New("eval refused"))
	return cmd
}

// The cleanup of an expired entry is best effort: the entry is not listed, and
// a later listing retries the delete.
func TestListingExpiryCleanupFailureKeepsListing(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	old := time.Now().Add(-2 * time.Hour)
	if err := store.InsertEntry(ctx, &filer.Entry{
		FullPath: dir.Child("expired"),
		Attr:     filer.Attr{Crtime: old, Mtime: old, Mode: 0644, TtlSec: 3600},
	}); err != nil {
		t.Fatal(err)
	}
	insertTestEntry(t, store, dir.Child("live"))

	client := store.Client
	store.Client = &failingEval{UniversalClient: client}
	if names := listNames(t, store, dir); !slices.Equal(names, []string{"live"}) {
		t.Fatalf("listed %v, want [live]", names)
	}

	store.Client = client
	if names := listNames(t, store, dir); !slices.Equal(names, []string{"live"}) {
		t.Fatalf("listed %v, want [live]", names)
	}
	if _, err := store.FindEntry(ctx, dir.Child("expired")); err != filer_pb.ErrNotFound {
		t.Fatalf("expired entry after a retried cleanup: %v, want it removed", err)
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
	store, dir := newTestStore(t)
	ctx := context.Background()
	insertTestEntry(t, store, dir.Child("recreated"))
	failing := &failingCommands{name: "sadd"}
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
			store, dir := newTestStore(t)
			path := dir.Child("file")
			insertTestEntry(t, store, path)
			deletes := "del"
			if conditional {
				deletes = "eval"
			}
			store.Client.AddHook(&afterCommand{failingCommands: failingCommands{name: deletes}, do: func(func() error) error {
				if tc.recreate {
					insertTestEntry(t, store, path)
				}
				return nil
			}})
			if tc.removal != nil {
				store.Client.AddHook(&afterCommand{failingCommands: failingCommands{name: "srem"}, do: tc.removal})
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

// Another filer creates an entry in the folder while DeleteFolderChildren empties it.
func TestDeleteFolderChildrenKeepsTheNamesOfNewEntries(t *testing.T) {
	for _, tc := range []struct{ during, created string }{
		{"smembers", "new"},
		{"del", "old"},
	} {
		t.Run(tc.created+" after "+tc.during, func(t *testing.T) {
			store, dir := newTestStore(t)
			insertTestEntry(t, store, dir.Child("old"))
			store.Client.AddHook(&afterCommand{failingCommands: failingCommands{name: tc.during}, do: func(func() error) error {
				insertTestEntry(t, store, dir.Child(tc.created))
				return nil
			}})

			if err := store.DeleteFolderChildren(context.Background(), dir); err != nil {
				t.Fatal(err)
			}

			if names := listNames(t, store, dir); !slices.Equal(names, []string{tc.created}) {
				t.Fatalf("listed %v, want [%s]", names, tc.created)
			}
		})
	}
}

// A value whose name is gone is in redis for good, so the names stay listed also
// when redis fails after the values were dropped.
func TestDeleteFolderChildrenKeepsTheNamesWhenRedisFails(t *testing.T) {
	for _, tc := range []struct {
		name    string
		lost    string // the command whose reply is lost after that
		refused string // the command redis does not get after that
	}{
		{name: "the reply to the removal lost", lost: "srem"},
		{name: "the check after the removal failed", refused: "exists"},
		{name: "the names not put back at once", refused: "sadd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dir := newTestStore(t)
			insertTestEntry(t, store, dir.Child("old"))
			lost := &afterCommand{failingCommands: failingCommands{name: tc.lost}, do: func(func() error) error { return io.EOF }}
			store.Client.AddHook(lost)
			refused := &failingCommands{name: tc.refused}
			store.Client.AddHook(refused)
			store.Client.AddHook(&afterCommand{failingCommands: failingCommands{name: "del"}, do: func(func() error) error {
				insertTestEntry(t, store, dir.Child("old"))
				refused.left.Store(1)
				return nil
			}})

			if err := store.DeleteFolderChildren(context.Background(), dir); err == nil {
				t.Fatal("DeleteFolderChildren succeeded, want the failure reported")
			}

			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
				if names := listNames(t, store, dir); slices.Equal(names, []string{"old"}) {
					return
				} else if time.Now().After(deadline) {
					t.Fatalf("listed %v, want [old]", names)
				}
			}
		})
	}
}

func TestDeleteFolderChildrenInBatches(t *testing.T) {
	for _, count := range []int{1, childDeleteBatchSize, 2*childDeleteBatchSize + 1} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			store, dir := newTestStore(t)
			ctx := context.Background()
			keys := []string{genDirectoryListKey(string(dir))}
			for i := range count {
				path := dir.Child(fmt.Sprintf("f%06d", i))
				insertTestEntry(t, store, path)
				keys = append(keys, string(path))
			}

			if err := store.DeleteFolderChildren(ctx, dir); err != nil {
				t.Fatal(err)
			}
			if n, err := store.Client.Exists(ctx, keys...).Result(); err != nil || n != 0 {
				t.Errorf("%d of %d keys are left, %v", n, len(keys), err)
			}
		})
	}
}

// Another filer creates an entry in a subfolder that was emptied before its parent is.
func TestDeleteFolderChildrenKeepsTheListOfASubfolder(t *testing.T) {
	store, dir := newTestStore(t)
	sub := dir.Child("sub")
	insertTestEntry(t, store, sub)
	t.Cleanup(func() { store.DeleteFolderChildren(context.Background(), sub) })
	insertTestEntry(t, store, sub.Child("new"))

	if err := store.DeleteFolderChildren(context.Background(), dir); err != nil {
		t.Fatal(err)
	}

	if names := listNames(t, store, sub); !slices.Equal(names, []string{"new"}) {
		t.Fatalf("listed %v, want [new]", names)
	}
}

// Redis has evicted the values of two nested folders and of a file in them, and
// only the lists are left. A folder in the evicted ones still has its value.
func TestDeleteFolderChildrenDropsTheListsOfEvictedFolders(t *testing.T) {
	store, dir := newTestStore(t)
	ctx := context.Background()
	sub := dir.Child("sub")
	deep := sub.Child("deep")
	kept := deep.Child("kept")
	for _, path := range []util.FullPath{sub, deep, deep.Child("evicted"), deep.Child("file"), kept, kept.Child("file"), dir.Child("other")} {
		insertTestEntry(t, store, path)
	}
	for _, path := range []util.FullPath{sub, deep, deep.Child("evicted")} {
		if err := store.Client.Del(ctx, string(path)).Err(); err != nil {
			t.Fatalf("evict %s: %v", path, err)
		}
	}

	if err := store.DeleteFolderChildren(ctx, dir); err != nil {
		t.Fatalf("DeleteFolderChildren %s: %v", dir, err)
	}
	if left, err := store.Client.Keys(ctx, string(dir)+"*").Result(); err != nil || len(left) != 0 {
		t.Errorf("left in redis: %q, %v", left, err)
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
			store, dir := newTestStore(t)
			ctx := context.Background()
			path := dir.Child("updated")
			insertTestEntry(t, store, path)
			if err := store.DeleteEntry(ctx, path); err != nil {
				t.Fatalf("DeleteEntry: %v", err)
			}
			failing := &failingCommands{name: "sadd"}
			failing.left.Store(tc.failures)
			store.Client.AddHook(failing)

			now := time.Now()
			if err := store.UpdateEntry(ctx, &filer.Entry{
				FullPath: path,
				Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644, TtlSec: 7200},
			}); err != nil {
				t.Fatalf("UpdateEntry: %v", err)
			}
			if ttl, err := store.Client.TTL(ctx, string(path)).Result(); err != nil || ttl <= time.Hour || ttl > 2*time.Hour {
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
	store, dir := newTestStore(t)
	ctx := context.Background()
	now := time.Now()
	path := dir.Child("updated")
	insertTestEntry(t, store, path)
	if err := store.UpdateEntry(ctx, &filer.Entry{
		FullPath: path,
		Attr:     filer.Attr{Crtime: now, Mtime: now, Mode: 0644, TtlSec: -1},
	}); err != nil {
		t.Fatalf("UpdateEntry: %v", err)
	}
	if ttl, err := store.Client.TTL(ctx, string(path)).Result(); err != nil || ttl != -1 {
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
