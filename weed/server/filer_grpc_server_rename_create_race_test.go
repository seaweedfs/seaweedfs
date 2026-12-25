package weed_server

import (
	"context"
	"errors"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// racingCall is a request sent from a store hook, where the directory
// operation under test has stopped part way.
type racingCall struct {
	done chan struct{}
	err  error
	// landed is set when the call returned while the operation was stopped.
	landed bool
}

// start sends the call and returns once it has landed, or once it waits for
// a path lock, which the stopped operation holds.
func (c *racingCall) start(t *testing.T, call func() error) {
	c.done = make(chan struct{})
	go func() {
		defer close(c.done)
		c.err = call()
	}()
	buf := make([]byte, 4<<20)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		select {
		case <-c.done:
			c.landed = true
			return
		default:
		}
		for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			header, _, _ := strings.Cut(g, "\n")
			if strings.Contains(header, "[sync.Cond.Wait") && strings.Contains(g, "filer.LockEntryPaths(") {
				return
			}
		}
	}
	t.Error("the racing call neither returned nor waited for a path lock")
}

// finish waits for the call and fails the test unless it succeeded.
func (c *racingCall) finish(t *testing.T) {
	t.Helper()
	c.wait(t)
	if c.err != nil {
		t.Fatalf("the racing call: %v", c.err)
	}
}

func (c *racingCall) wait(t *testing.T) {
	t.Helper()
	if c.done == nil {
		t.Fatal("the racing call was never sent: the store hook did not run")
	}
	select {
	case <-c.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the racing call did not return after the directory operation")
	}
}

func raceTestCreateRequest(path util.FullPath, skipParents bool) *filer_pb.CreateEntryRequest {
	dir, name := path.DirAndName()
	return &filer_pb.CreateEntryRequest{
		Directory: dir,
		Entry: &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, Inode: 200},
		},
		SkipCheckParentDirectory: skipParents,
	}
}

// createOf is a CreateEntry of path. skipParents is what a mount sends: the
// filer is asked not to look at the entry's directory.
func createOf(server *FilerServer, path util.FullPath, skipParents bool) func() error {
	return func() error {
		resp, err := server.CreateEntry(context.Background(), raceTestCreateRequest(path, skipParents))
		if err == nil && resp.GetError() != "" {
			err = errors.New(resp.GetError())
		}
		return err
	}
}

func raceTestHas(store *renameTestStore, path string) bool {
	store.mu.Lock()
	defer store.mu.Unlock()
	_, found := store.entries[path]
	return found
}

// requireNoOrphans fails the test when the store holds an entry under a
// directory it does not hold: no listing shows such an entry.
func requireNoOrphans(t *testing.T, store *renameTestStore) {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	for path := range store.entries {
		for dir, _ := util.FullPath(path).DirAndName(); dir != "/"; dir, _ = util.FullPath(dir).DirAndName() {
			if parent, found := store.entries[dir]; !found || !parent.IsDirectory() {
				t.Errorf("%s is stored, its directory %s is not", path, dir)
			}
		}
	}
}

func newRaceTestServer(t *testing.T, store *renameTestStore) *FilerServer {
	return &FilerServer{filer: newRenameTestFiler(t, store), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
}

// parentChecks names the two ways a create is sent: by HTTP and S3, and by a
// mount, which asks the filer to skip the entry's directory.
var parentChecks = []struct {
	name string
	skip bool
}{{"parent checked", false}, {"parent check skipped", true}}

// A file created below a directory while the directory is renamed either lands
// before the move and goes along, or waits and lands after it. Landing in
// between, it was left under a directory that is gone, where no listing shows
// it, or it failed the rename on the old directory not being empty.
func TestCreateBelowADirectoryBeingRenamedWaitsForTheRename(t *testing.T) {
	tests := []struct {
		name string
		// The create is sent after the nth listing of listed that follows the
		// insert of movedAs: the first moves its children, the second is the
		// old directory's delete finding it empty.
		listed, movedAs string
		nth             int32
		create          util.FullPath
	}{
		{"after its children were moved", "/D", "/D.moved", 1, "/D/f"},
		{"after it was found empty", "/D", "/D.moved", 2, "/D/f"},
		{"in a subdirectory found empty", "/D/sub", "/D.moved/sub", 2, "/D/sub/f"},
	}
	for _, tt := range tests {
		for _, parents := range parentChecks {
			t.Run(tt.name+", "+parents.name, func(t *testing.T) {
				store := newRenameTestStore()
				store.entries["/D"] = newDirectoryEntry("/D", 101)
				store.entries["/D/sub"] = newDirectoryEntry("/D/sub", 102)
				server := newRaceTestServer(t, store)

				var create racingCall
				var listings atomic.Int32
				store.afterList = func(dir util.FullPath) {
					if string(dir) == tt.listed && raceTestHas(store, tt.movedAs) && listings.Add(1) == tt.nth {
						create.start(t, createOf(server, tt.create, parents.skip))
					}
				}

				err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
					OldDirectory: "/", OldName: "D", NewDirectory: "/", NewName: "D.moved",
				}, &renameTestStream{})
				if err != nil {
					t.Errorf("rename: %v", err)
				}
				create.finish(t)
				if create.landed {
					t.Errorf("the create of %s ran while the rename was moving its directory", tt.create)
				}

				requireNoOrphans(t, store)
				if !raceTestHas(store, "/D.moved") || !raceTestHas(store, "/D.moved/sub") {
					t.Errorf("the renamed directory is incomplete")
				}
				// The create waited, so it found its directory gone and made it again.
				if !raceTestHas(store, string(tt.create)) {
					t.Errorf("%s is not stored", tt.create)
				}
			})
		}
	}
}

// The same for a recursive delete: a file created in the directory after the
// delete swept its children was left behind when the directory's entry went.
func TestCreateInADirectoryBeingDeletedWaitsForTheDelete(t *testing.T) {
	for _, parents := range parentChecks {
		t.Run(parents.name, func(t *testing.T) {
			store := newRenameTestStore()
			store.entries["/D"] = newDirectoryEntry("/D", 101)
			store.entries["/D/a"] = newFileEntry("/D/a", 102)
			server := newRaceTestServer(t, store)

			var create racingCall
			var once sync.Once
			store.afterDrop = func(dir util.FullPath) {
				if dir == "/D" {
					once.Do(func() { create.start(t, createOf(server, "/D/b", parents.skip)) })
				}
			}

			resp, err := server.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{
				Directory: "/", Name: "D", IsRecursive: true, IsDeleteData: true,
			})
			if err != nil || resp.GetError() != "" {
				t.Fatalf("delete: %v %q", err, resp.GetError())
			}
			create.finish(t)
			if create.landed {
				t.Errorf("the create of /D/b ran while the delete was removing its directory")
			}

			requireNoOrphans(t, store)
			if raceTestHas(store, "/D/a") {
				t.Errorf("/D/a survived the delete")
			}
			if !raceTestHas(store, "/D/b") {
				t.Errorf("/D/b is not stored")
			}
		})
	}
}

// A rename takes its ancestors' locks as a create does: a file moved into a
// directory while that directory is renamed waits for it, too.
func TestRenameIntoADirectoryBeingRenamedWaitsForTheRename(t *testing.T) {
	tests := []struct {
		name string
		nth  int32 // the listing of /D the second rename is sent after, as above
	}{
		{"after its children were moved", 1},
		{"after it was found empty", 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newRenameTestStore()
			store.entries["/D"] = newDirectoryEntry("/D", 101)
			store.entries["/D/sub"] = newDirectoryEntry("/D/sub", 102)
			store.entries["/E"] = newDirectoryEntry("/E", 103)
			store.entries["/E/f"] = newFileEntry("/E/f", 104)
			server := newRaceTestServer(t, store)

			var moveIn racingCall
			var listings atomic.Int32
			store.afterList = func(dir util.FullPath) {
				if dir == "/D" && raceTestHas(store, "/D.moved") && listings.Add(1) == tt.nth {
					moveIn.start(t, func() error {
						return server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
							OldDirectory: "/E", OldName: "f", NewDirectory: "/D", NewName: "f",
						}, &renameTestStream{})
					})
				}
			}

			err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/", OldName: "D", NewDirectory: "/", NewName: "D.moved",
			}, &renameTestStream{})
			if err != nil {
				t.Errorf("rename of /D: %v", err)
			}
			moveIn.finish(t)
			if moveIn.landed {
				t.Errorf("the rename to /D/f ran while /D was being renamed")
			}

			requireNoOrphans(t, store)
			if !raceTestHas(store, "/D.moved") || !raceTestHas(store, "/D.moved/sub") {
				t.Errorf("the renamed directory is incomplete")
			}
			if !raceTestHas(store, "/D/f") || raceTestHas(store, "/E/f") {
				t.Errorf("/E/f was not moved to /D/f")
			}
		})
	}
}

// A create that asks to skip the parent check reads its directory once, whether
// it waited for a write of it or not. One over an entry it has found does not.
func TestCreateSkippingParentCheckReadsItsDirectoryOnce(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/D"] = newDirectoryEntry("/D", 101)
	server := newRaceTestServer(t, store)

	if err := createOf(server, "/D/a", true)(); err != nil {
		t.Fatalf("create: %v", err)
	}
	if reads := store.findEntryCallCount("/D"); reads != 1 {
		t.Fatalf("a create that did not wait read its directory %d times, want once", reads)
	}

	over := raceTestCreateRequest("/D/a", true)
	over.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}}}
	if resp, err := server.CreateEntry(context.Background(), over); err != nil || resp.GetError() != "" {
		t.Fatalf("create over an entry: %v %s", err, resp.GetError())
	}
	if reads := store.findEntryCallCount("/D"); reads != 1 {
		t.Fatalf("a create over an entry read its directory %d times", reads-1)
	}

	held := server.entryLockTable.AcquireLock("test", "/D", util.ExclusiveLock)
	var create racingCall
	create.start(t, createOf(server, "/D/b", true))
	server.entryLockTable.ReleaseLock("/D", held)
	create.finish(t)
	if create.landed {
		t.Fatal("the create did not wait for its directory's lock")
	}
	if reads := store.findEntryCallCount("/D"); reads != 2 {
		t.Fatalf("a create that waited read its directory %d times, want once", reads-1)
	}
	if !raceTestHas(store, "/D/a") || !raceTestHas(store, "/D/b") {
		t.Fatal("a created file is not stored")
	}
}

// A scoped create is checked for its parents under its locks: one checked on
// entry, or asked to skip them, that waited for a rename does not make the
// directory the rename took away again outside the token's grant.
func TestScopedCreateThatWaitedCannotMakeAncestorsOutsideGrant(t *testing.T) {
	tests := []struct {
		name    string
		grant   string
		refused bool
	}{
		{"the missing directory is outside the grant", "/data/proj/ws", true},
		{"the missing directory is inside the grant", "/data", false},
	}
	for _, pc := range parentChecks {
		for _, tt := range tests {
			t.Run(pc.name+"/"+tt.name, func(t *testing.T) {
				testScopedCreateThatWaited(t, tt.grant, pc.skip, tt.refused)
			})
		}
	}
}

func testScopedCreateThatWaited(t *testing.T, grant string, skipParents, refused bool) {
	store := newRenameTestStore()
	server, scope := newScopeRetentionServer(t, store)
	for _, dir := range []string{"/data", "/data/proj", "/data/proj/ws"} {
		insertScopeTestEntry(t, server, dir, os.ModeDir|0755, 0)
	}

	var create racingCall
	var listings atomic.Int32
	store.afterList = func(dir util.FullPath) {
		if dir == "/data/proj" && raceTestHas(store, "/data/moved") && listings.Add(1) == 2 {
			create.start(t, func() error {
				return scopedCreate(t, server, scope, grant, raceTestCreateRequest("/data/proj/ws/x", skipParents))
			})
		}
	}
	err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/data", OldName: "proj", NewDirectory: "/data", NewName: "moved",
	}, &renameTestStream{})
	if err != nil {
		t.Fatalf("rename: %v", err)
	}
	create.wait(t)
	if create.landed {
		t.Errorf("the create ran while the rename was moving its directory")
	}

	requireNoOrphans(t, store)
	if refused {
		if status.Code(create.err) != codes.PermissionDenied {
			t.Fatalf("create err=%v, want PermissionDenied", create.err)
		}
		if raceTestHas(store, "/data/proj") || raceTestHas(store, "/data/proj/ws/x") {
			t.Fatalf("the refused create stored entries")
		}
	} else if create.err != nil || !raceTestHas(store, "/data/proj/ws/x") {
		t.Fatalf("create err=%v, want /data/proj/ws/x stored", create.err)
	}
}

// A scoped rename is checked for the destination's parents under its locks:
// one that waited for a rename of an ancestor does not make the directory
// that rename took away again outside the token's grant.
func TestScopedRenameThatWaitedCannotMakeAncestorsOutsideGrant(t *testing.T) {
	store := newRenameTestStore()
	server, scope := newScopeRetentionServer(t, store)
	for _, dir := range []string{"/safe", "/data", "/data/proj", "/data/proj/ws"} {
		insertScopeTestEntry(t, server, dir, os.ModeDir|0755, 0)
	}
	insertScopeTestEntry(t, server, "/safe/f", 0644, 0)

	var moveIn racingCall
	var listings atomic.Int32
	store.afterList = func(dir util.FullPath) {
		if dir == "/data/proj" && raceTestHas(store, "/data/moved") && listings.Add(1) == 2 {
			moveIn.start(t, func() error {
				ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
					"authorization", "Bearer "+scopedToken("ancestors", time.Hour, []string{"/safe", "/data/proj/ws"}, nil)))
				_, err := scope.unary(ctx, &filer_pb.AtomicRenameEntryRequest{
					OldDirectory: "/safe", OldName: "f", NewDirectory: "/data/proj/ws", NewName: "f",
				}, &grpc.UnaryServerInfo{FullMethod: scopeFilerMethodPrefix + "AtomicRenameEntry"}, func(handlerCtx context.Context, req any) (any, error) {
					return server.AtomicRenameEntry(handlerCtx, req.(*filer_pb.AtomicRenameEntryRequest))
				})
				return err
			})
		}
	}
	if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/data", OldName: "proj", NewDirectory: "/data", NewName: "moved",
	}, &renameTestStream{}); err != nil {
		t.Fatalf("rename: %v", err)
	}
	moveIn.wait(t)
	if moveIn.landed {
		t.Errorf("the rename into /data/proj/ws ran while /data/proj was being renamed")
	}

	requireNoOrphans(t, store)
	if status.Code(moveIn.err) != codes.PermissionDenied {
		t.Fatalf("rename err=%v, want PermissionDenied", moveIn.err)
	}
	if raceTestHas(store, "/data/proj") || !raceTestHas(store, "/safe/f") {
		t.Fatalf("the refused rename changed the store")
	}
}
