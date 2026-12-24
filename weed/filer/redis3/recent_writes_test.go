package redis3

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/go-redsync/redsync/v4"
	"github.com/go-redsync/redsync/v4/redis/goredis/v9"
	"github.com/redis/go-redis/v9"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestRecentWritesAreKeptForAWhile(t *testing.T) {
	now := time.Unix(1000, 0)
	r := newRecentWrites()
	r.now, r.turned = func() time.Time { return now }, now
	r.note("a")
	now = now.Add(recentWritesKept - time.Second)
	r.note("b")
	now = now.Add(2 * time.Second)
	r.note("c")
	if !r.has("a") || !r.has("b") || !r.has("c") || r.has("d") {
		t.Fatal("a write of a moment ago is forgotten, or one never made is there")
	}
	now = now.Add(recentWritesKept - 3*time.Second)
	if !r.has("b") {
		t.Fatalf("b is forgotten before %v", recentWritesKept)
	}
	now = now.Add(3 * recentWritesKept)
	for _, key := range []string{"a", "b", "c"} {
		if r.has(key) {
			t.Fatalf("%s is still there", key)
		}
	}
	r.note("d")
	if r.has("c") || !r.has("d") {
		t.Fatal("the turn after a quiet time")
	}
	if len(r.current) != 1 || len(r.previous) != 0 {
		t.Fatalf("%d and %d writes held", len(r.current), len(r.previous))
	}

	var none *recentWrites
	none.note("a")
	if none.has("a") {
		t.Fatal("a store without replicas notes writes")
	}
}

// newRedisStore is a store on a redis-server of its own.
func newRedisStore(t *testing.T) *UniversalRedis3Store {
	t.Helper()
	if _, err := exec.LookPath("redis-server"); err != nil {
		t.Skip("redis-server not available")
	}
	// Its own directory, not t.TempDir(): a socket's path has to be short.
	dir, err := os.MkdirTemp("", "redis3")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "s")
	server := exec.Command("redis-server", "--port", "0", "--unixsocket", socket, "--dir", dir, "--save", "", "--appendonly", "no")
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		server.Process.Kill()
		server.Wait()
	})
	client := redis.NewClient(&redis.Options{Network: "unix", Addr: socket})
	t.Cleanup(func() { client.Close() })
	for deadline := time.Now().Add(20 * time.Second); client.Ping(context.Background()).Err() != nil; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("redis-server did not start")
		}
	}
	return &UniversalRedis3Store{Client: client, redsync: redsync.New(goredis.NewPool(client))}
}

// What was written a moment ago is read from the primary: the replica has the
// entry from before, or still has one that is deleted.
func TestReplicaDoesNotAnswerForRecentWrites(t *testing.T) {
	store := newRedisStore(t)
	replica := newRedisStore(t)
	store.replicaClient, store.recent = replica.Client, newRecentWrites()

	ctx := context.Background()
	entry := func(path util.FullPath, mime string) *filer.Entry {
		return &filer.Entry{FullPath: path, Attr: filer.Attr{Crtime: time.Now(), Mime: mime}}
	}
	insert := func(s *UniversalRedis3Store, path util.FullPath, mime string) {
		t.Helper()
		if err := s.InsertEntry(ctx, entry(path, mime)); err != nil {
			t.Fatal(err)
		}
	}
	forget := func() { store.recent = newRecentWrites() }
	// find says what a lookup that may ask the replica finds, and whether it
	// claims to have read the primary only.
	find := func(path util.FullPath) (mime string, primary bool) {
		t.Helper()
		marked, by := filer.WithAnsweredBy(filer.WithReplicaRead(ctx))
		found, err := store.FindEntry(marked, path)
		if err != nil {
			return err.Error(), by.OnlyPrimary()
		}
		return found.Mime, by.OnlyPrimary()
	}
	list := func() map[string]string {
		t.Helper()
		listed := map[string]string{}
		if _, err := store.ListDirectoryEntries(filer.WithReplicaRead(ctx), "/drive", "", true, 10, func(e *filer.Entry) (bool, error) {
			listed[e.Name()] = e.Mime
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return listed
	}

	for _, path := range []util.FullPath{"/drive/a", "/drive/b", "/drive/peer", "/drive/dir/x"} {
		insert(store, path, "old")
		insert(replica, path, "old")
	}
	forget()
	if mime, primary := find("/drive/a"); mime != "old" || primary {
		t.Fatalf("found %s, primary %v: the replica was not asked", mime, primary)
	}

	insert(store, "/drive/a", "new")
	if mime, primary := find("/drive/a"); mime != "new" || !primary {
		t.Fatalf("a lookup after the write found %s, primary %v", mime, primary)
	}
	store.recent = newRecentWrites()
	if err := store.UpdateEntry(ctx, entry("/drive/a", "updated")); err != nil {
		t.Fatal(err)
	}
	if mime, primary := find("/drive/a"); mime != "updated" || !primary {
		t.Fatalf("a lookup after the update found %s, primary %v", mime, primary)
	}
	if mime, primary := find("/drive/b"); mime != "old" || primary {
		t.Fatalf("a lookup of another entry found %s, primary %v", mime, primary)
	}
	if listed := list(); listed["a"] != "updated" || listed["b"] != "old" {
		t.Fatalf("listed %v after the write", listed)
	}

	// A peer's write is known once its event is.
	peer := *store
	peer.recent = newRecentWrites()
	insert(&peer, "/drive/peer", "new")
	if mime, _ := find("/drive/peer"); mime != "old" {
		t.Fatalf("found %s: the test's replica is not behind", mime)
	}
	store.NotePeerWrite("/drive/peer")
	if mime, _ := find("/drive/peer"); mime != "new" {
		t.Fatalf("a lookup after the peer's event found %s", mime)
	}
	if listed := list(); listed["peer"] != "new" {
		t.Fatalf("listed %v after the peer's event", listed)
	}

	if err := store.DeleteEntry(ctx, "/drive/b"); err != nil {
		t.Fatal(err)
	}
	if mime, primary := find("/drive/b"); mime == "old" || !primary {
		t.Fatalf("a deleted entry is found: %s, primary %v", mime, primary)
	}
	expired := entry("/drive/expired", "old")
	expired.Crtime, expired.TtlSec = time.Now().Add(-time.Hour), 3600*2
	for _, s := range []*UniversalRedis3Store{store, replica} {
		if err := s.InsertEntry(ctx, expired); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Client.Set(ctx, "/drive/expired", mustEncode(t, expiredNow(expired)), 0).Err(); err != nil {
		t.Fatal(err)
	}
	store.recent = newRecentWrites()
	if !store.deleteExpiredEntry(ctx, "/drive/expired") {
		t.Fatal("the expired entry was not deleted")
	}
	if mime, _ := find("/drive/expired"); mime == "old" {
		t.Fatal("an entry deleted as expired is found")
	}
	if err := store.DeleteFolderChildren(ctx, "/drive/dir"); err != nil {
		t.Fatal(err)
	}
	if mime, _ := find("/drive/dir/x"); mime == "old" {
		t.Fatal("a child of an emptied directory is found")
	}
}

func expiredNow(entry *filer.Entry) *filer.Entry {
	e := *entry
	e.TtlSec = 1
	return &e
}

func mustEncode(t *testing.T, entry *filer.Entry) []byte {
	t.Helper()
	value, err := encodeEntry(entry)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// writeOnRead writes to the primary while the replica is being asked.
type writeOnRead struct {
	redis.UniversalClient
	write func()
}

func (c writeOnRead) Get(ctx context.Context, key string) *redis.StringCmd {
	cmd := c.UniversalClient.Get(ctx, key)
	c.write()
	return cmd
}

func (c writeOnRead) Pipelined(ctx context.Context, fn func(redis.Pipeliner) error) ([]redis.Cmder, error) {
	cmds, err := c.UniversalClient.Pipelined(ctx, fn)
	c.write()
	return cmds, err
}

// An entry written while the replica is asked for it is read again: the event
// of the write may reach the client ahead of the answer.
func TestWriteDuringAReplicaRead(t *testing.T) {
	store := newRedisStore(t)
	replica := newRedisStore(t)

	ctx := context.Background()
	mime := ""
	write := func(s *UniversalRedis3Store, m string) {
		if err := s.InsertEntry(ctx, &filer.Entry{FullPath: "/drive/a", Attr: filer.Attr{Crtime: time.Now(), Mime: m}}); err != nil {
			t.Error(err)
		}
	}
	write(store, "old")
	write(replica, "old")
	store.recent = newRecentWrites()
	store.replicaClient = writeOnRead{replica.Client, func() { write(store, mime) }}

	mime = "first"
	if found, err := store.FindEntry(filer.WithReplicaRead(ctx), "/drive/a"); err != nil || found.Mime != mime {
		t.Fatalf("found %+v, %v", found, err)
	}
	store.recent = newRecentWrites()
	mime = "second"
	if _, err := store.ListDirectoryEntries(filer.WithReplicaRead(ctx), "/drive", "", true, 10, func(e *filer.Entry) (bool, error) {
		if e.Mime != mime {
			t.Errorf("listed %s", e.Mime)
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
}

// A listing that may read a replica is served by one while the master cannot
// be reached. One a write is decided on is not.
func TestListingOffAReplicaWithoutTheMaster(t *testing.T) {
	replica := newRedisStore(t)
	ctx := context.Background()
	if err := replica.InsertEntry(ctx, &filer.Entry{FullPath: "/drive/a", Attr: filer.Attr{Crtime: time.Now()}}); err != nil {
		t.Fatal(err)
	}
	gone := redis.NewClient(&redis.Options{Network: "unix", Addr: filepath.Join(t.TempDir(), "gone"), MaxRetries: -1})
	t.Cleanup(func() { gone.Close() })
	store := &UniversalRedis3Store{Client: gone, replicaClient: replica.Client, recent: newRecentWrites()}
	list := func(ctx context.Context) ([]string, error) {
		var names []string
		_, err := store.ListDirectoryEntries(ctx, "/drive", "", true, 10, func(e *filer.Entry) (bool, error) {
			names = append(names, e.Name())
			return true, nil
		})
		return names, err
	}
	if names, err := list(filer.WithReplicaRead(ctx)); err != nil || !slices.Equal(names, []string{"a"}) {
		t.Fatalf("a listing that may lag got %v, %v", names, err)
	}
	if names, err := list(ctx); err == nil {
		t.Fatalf("a listing on the master listed %v with no master", names)
	}
}
