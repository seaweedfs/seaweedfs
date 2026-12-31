package mount

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// lostRenameFiler serves renames from a renameRaceFiler's entries, which
// stand for the store all filers of a cluster share. A rename it is told to
// lose goes silent and never answers, as one does on a filer whose replies sit
// behind a saturated link; with moveLost it commits the move first, as the
// filer commits a file rename before it answers. A missing source gets the
// answer the filer gives: the store's not-found text.
type lostRenameFiler struct {
	*renameRaceFiler
	lose     atomic.Int32 // renames still to lose
	moveLost bool         // a lost rename moves the entry before it goes silent
	// onLost runs when a rename goes silent, after any move: another client's
	// change between the lost attempt and the next one.
	onLost func()
	// beforeRename runs as each rename arrives, before it is served.
	beforeRename func()
	// stallLookups makes lookups wait for the caller to give up, as they do
	// on the filer whose answers stopped; stallFirstLookups does it for that
	// many lookups only.
	stallLookups      bool
	stallFirstLookups int32
	// expireFirstLookups answers that many lookups at once with the
	// DeadlineExceeded a filer sends when the call's deadline passes there
	// before it does at the caller.
	expireFirstLookups int32
	// refuseLookups answers every lookup with a failure of the filer's own.
	refuseLookups bool
	// missLookups answers every lookup with not found, as a filer does whose own
	// store is behind. The rename it passes on to one that is not.
	missLookups bool
	// behind answers lookups from these entries instead, as a filer does whose
	// own store has not caught up with the moves of the others.
	behind map[util.FullPath]*filer_pb.Entry
	// firstEventOnly makes a rename lost on the mux deliver its first event,
	// the entry under the new name, before it goes silent.
	firstEventOnly bool
	// answerLookup runs as each lookup arrives, and answers it with an error
	// unless that is nil.
	answerLookup func(ctx context.Context, path util.FullPath) error
	// afterLookup runs as each lookup is answered, before the answer leaves.
	afterLookup func(r *filer_pb.LookupDirectoryEntryRequest)

	renames atomic.Int32
	lookups atomic.Int32
}

// silentRenameStream drops what a lost rename sends.
type silentRenameStream struct {
	filer_pb.SeaweedFiler_StreamRenameEntryServer
}

func (silentRenameStream) Send(*filer_pb.StreamRenameEntryResponse) error { return nil }

func (s *lostRenameFiler) loseRename(r *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) bool {
	if s.lose.Add(-1) < 0 {
		return false
	}
	if s.moveLost {
		_ = s.renameRaceFiler.StreamRenameEntry(r, silentRenameStream{stream})
	}
	if s.onLost != nil {
		s.onLost()
	}
	return true
}

func (s *lostRenameFiler) StreamRenameEntry(r *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	s.renames.Add(1)
	if s.beforeRename != nil {
		s.beforeRename()
	}
	if s.loseRename(r, stream) {
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	if s.stored(util.NewFullPath(r.OldDirectory, r.OldName)) == nil {
		return errors.New(filer_pb.ErrNotFound.Error())
	}
	return s.renameRaceFiler.StreamRenameEntry(r, stream)
}

// StreamMutateEntry serves the mutation mux: it loses the renames it is told
// to and keeps the stream open without a word, which is what the mux sees of
// a stalled filer. Any other request is refused, so a test that leans on more
// of the mux fails visibly.
func (s *lostRenameFiler) StreamMutateEntry(stream filer_pb.SeaweedFiler_StreamMutateEntryServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if r := req.GetRenameRequest(); r != nil {
			s.renames.Add(1)
			if s.beforeRename != nil {
				s.beforeRename()
			}
			if s.loseRename(r, nil) {
				if s.firstEventOnly {
					moved := s.stored(util.NewFullPath(r.NewDirectory, r.NewName))
					if err := stream.Send(&filer_pb.StreamMutateEntryResponse{
						RequestId: req.RequestId,
						Response: &filer_pb.StreamMutateEntryResponse_RenameResponse{RenameResponse: &filer_pb.StreamRenameEntryResponse{
							Directory: r.OldDirectory,
							EventNotification: &filer_pb.EventNotification{
								OldEntry:      &filer_pb.Entry{Name: r.OldName},
								NewEntry:      moved,
								NewParentPath: r.NewDirectory,
							},
							TsNs: time.Now().UnixNano(),
						}},
					}); err != nil {
						return err
					}
				}
				continue
			}
		}
		if err := stream.Send(&filer_pb.StreamMutateEntryResponse{RequestId: req.RequestId, IsLast: true, Error: "not served by this fake"}); err != nil {
			return err
		}
	}
}

func (s *lostRenameFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	n := s.lookups.Add(1)
	if s.refuseLookups {
		return nil, status.Error(codes.PermissionDenied, "lookups refused")
	}
	if s.missLookups {
		return nil, filer_pb.ErrNotFound
	}
	if s.behind != nil {
		if entry := s.behind[util.NewFullPath(r.Directory, r.Name)]; entry != nil {
			return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(entry).(*filer_pb.Entry)}, nil
		}
		return nil, filer_pb.ErrNotFound
	}
	if s.stallLookups || n <= s.stallFirstLookups {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if n <= s.expireFirstLookups {
		return nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded")
	}
	if s.answerLookup != nil {
		if err := s.answerLookup(ctx, util.NewFullPath(r.Directory, r.Name)); err != nil {
			return nil, err
		}
	}
	resp, err := s.renameRaceFiler.LookupDirectoryEntry(ctx, r)
	if resp != nil {
		resp.LogTsNs = time.Now().UnixNano()
	}
	if s.afterLookup != nil {
		s.afterLookup(r)
	}
	return resp, err
}

const lostRenameInode = 777

// replayLookupTimeout bounds the filer calls of a test whose lookup answer
// waits for another client's events to be written to the local store, which a
// busy disk can hold up past the 200 ms the others use.
const replayLookupTimeout = time.Second

func lostRenameFile(name string, inode uint64) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:    name,
		Content: []byte("candidate"),
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0o644, FileSize: 9, Uid: 123, Gid: 456,
			Mtime: 100, Crtime: 100, Inode: inode,
		},
	}
}

func lostRenameDir(name string, inode uint64) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:        name,
		IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{
			FileMode: uint32(os.ModeDir | 0o755), Uid: 123, Gid: 456,
			Mtime: 100, Ctime: 100, Crtime: 100, Inode: inode,
		},
	}
}

// newLostRenameWFS serves the mount root, which the mount has listed, from
// the given filers. Each entry goes to the filers' store and to the mount's
// local view, and each name is looked up as the kernel would have, so the
// test can see both views move.
func newLostRenameWFS(t *testing.T, store *renameRaceFiler, filers []*lostRenameFiler, entries ...*filer_pb.Entry) *WFS {
	t.Helper()
	wfs, _ := newCreateTestWFS(t)
	wfs.filerCallTimeout = 200 * time.Millisecond
	wfs.option.FilerAddresses = nil
	for _, f := range filers {
		wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, listenFiler(t, f))
	}
	ctx := context.Background()
	for _, entry := range entries {
		store.entries[util.NewFullPath("/", entry.Name)] = proto.Clone(entry).(*filer_pb.Entry)
		if err := wfs.metaCache.InsertEntry(ctx, filer.FromPbEntry("/", entry), 0); err != nil {
			t.Fatalf("seed %s: %v", entry.Name, err)
		}
		wfs.inodeToPath.Lookup(util.NewFullPath("/", entry.Name), entry.Attributes.Crtime, entry.IsDirectory, false, entry.Attributes.Inode, true)
	}
	return wfs
}

func newLostRenameStore() *renameRaceFiler {
	return &renameRaceFiler{entries: map[util.FullPath]*filer_pb.Entry{}}
}

// checkMovedLocally checks that the mount's own view moved the file from
// oldName to newName under the root, as the rename's events move it.
func checkMovedLocally(t *testing.T, wfs *WFS, oldName, newName string, inode uint64) {
	t.Helper()
	ctx := context.Background()
	if entry, _, err := wfs.metaCache.FindEntry(ctx, util.NewFullPath("/", newName)); err != nil || entry == nil {
		t.Fatalf("local view lacks /%s after the rename: %v", newName, err)
	} else if entry.Inode != inode {
		t.Fatalf("local /%s has inode %d, want %d", newName, entry.Inode, inode)
	}
	if entry, _, err := wfs.metaCache.FindEntry(ctx, util.NewFullPath("/", oldName)); err == nil && entry != nil {
		t.Fatalf("local view still holds /%s after the rename", oldName)
	}
	if got, ok := wfs.inodeToPath.GetInode(util.NewFullPath("/", newName)); !ok || got != inode {
		t.Fatalf("inode of /%s = %d (%v), want %d", newName, got, ok, inode)
	}
	if _, ok := wfs.inodeToPath.GetInode(util.NewFullPath("/", oldName)); ok {
		t.Fatalf("/%s still maps to an inode after the rename", oldName)
	}
}

// One filer address: the rename goes out on the mutation mux to a filer that
// commits it and then stalls. The mux gives up, the unary fallback looks for
// the source and finds none. The rename happened, so it succeeds, and the
// mount's view moves as the lost events would have moved it.
func TestRenameWhoseAnswerTheMuxLostSucceeds(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, lostRenameFile(".done.json.tmp", lostRenameInode))
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	if code := renameFile(wfs, 1, 1, ".done.json.tmp", "done.json"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK: the first attempt moved the file", code)
	}
	if got := fake.renames.Load(); got != 1 {
		t.Fatalf("renames sent = %d, want only the lost one", got)
	}
	if moved := store.stored("/done.json"); moved == nil || moved.Attributes.Inode != lostRenameInode {
		t.Fatalf("store /done.json = %v, want the renamed file", moved)
	}
	checkMovedLocally(t, wfs, ".done.json.tmp", "done.json", lostRenameInode)
}

// Two filers on one store, no mux: the first commits and stalls, the walk
// moves on to the second, which finds no source.
func TestRenameWhoseAnswerAFilerLostSucceedsOnTheNext(t *testing.T) {
	store := newLostRenameStore()
	stalled := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	stalled.lose.Store(1)
	healthy := &lostRenameFiler{renameRaceFiler: store}
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{stalled, healthy}, lostRenameFile("tmp7h5so0d3", lostRenameInode))

	if code := renameFile(wfs, 1, 1, "tmp7h5so0d3", "mesh.glb"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if stalled.renames.Load() != 1 || healthy.renames.Load() != 0 {
		t.Fatalf("renames stalled=%d healthy=%d, want 1 and 0", stalled.renames.Load(), healthy.renames.Load())
	}
	checkMovedLocally(t, wfs, "tmp7h5so0d3", "mesh.glb", lostRenameInode)
}

// newLostDirRename is a mount that has /tmp, /tmp/a, /tmp/sub and /tmp/sub/b
// listed and looked up, /tmp/sub/b open, and /tmp/sub/c looked up and forgotten.
// The first filer moves /tmp and loses the answer.
func newLostDirRename(t *testing.T, filers int) (*WFS, *lostRenameFiler, *FileHandle) {
	t.Helper()
	store := newLostRenameStore()
	served := []*lostRenameFiler{{renameRaceFiler: store, moveLost: true}}
	served[0].lose.Store(1)
	for len(served) < filers {
		served = append(served, &lostRenameFiler{renameRaceFiler: store})
	}
	wfs := newLostRenameWFS(t, store, served, lostRenameDir("tmp", lostRenameInode))
	wfs.inodeToPath.RetainForgotten(nfsExportForgottenInodes)
	ctx := context.Background()
	for _, below := range []struct {
		dir   string
		entry *filer_pb.Entry
	}{
		{"/tmp", lostRenameFile("a", lostRenameInode+1)},
		{"/tmp", lostRenameDir("sub", lostRenameInode+2)},
		{"/tmp/sub", lostRenameFile("b", lostRenameInode+3)},
		{"/tmp/sub", lostRenameFile("c", lostRenameInode+4)},
	} {
		path := util.NewFullPath(below.dir, below.entry.Name)
		store.entries[path] = proto.Clone(below.entry).(*filer_pb.Entry)
		if err := wfs.metaCache.InsertEntry(ctx, filer.FromPbEntry(below.dir, below.entry), 0); err != nil {
			t.Fatalf("seed %s: %v", path, err)
		}
		wfs.inodeToPath.Lookup(path, below.entry.Attributes.Crtime, below.entry.IsDirectory, false, below.entry.Attributes.Inode, true)
	}
	wfs.inodeToPath.MarkChildrenCached("/tmp")
	wfs.inodeToPath.MarkChildrenCached("/tmp/sub")
	wfs.inodeToPath.Forget(lostRenameInode+4, 1, nil, nil)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, lostRenameInode+3, lostRenameFile("b", lostRenameInode+3), 0, 0)
	return wfs, served[0], fh
}

// A directory goes with all that is below it, its old name last. Found at the
// new name after a lost answer, it has moved, and what the mount has below it
// moves along as with the rename's own events: the paths of its inodes, also of
// forgotten ones, and the handles open there. The listings are made again.
func TestDirectoryRenameWhoseAnswerWasLostSucceeds(t *testing.T) {
	for name, filers := range map[string]int{"on the mux": 1, "on the first of two filers": 2} {
		t.Run(name, func(t *testing.T) {
			wfs, _, fh := newLostDirRename(t, filers)
			if filers == 1 {
				wfs.streamMutate = newStreamMutateMux(wfs)
				t.Cleanup(wfs.streamMutate.Close)
			}

			if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
				t.Fatalf("rename = %v, want OK: the first attempt moved the directory", code)
			}
			checkMovedLocally(t, wfs, "tmp", "final", lostRenameInode)
			for path, want := range map[util.FullPath]uint64{"/a": lostRenameInode + 1, "/sub": lostRenameInode + 2, "/sub/b": lostRenameInode + 3} {
				if got, _ := wfs.inodeToPath.GetInode("/final" + path); got != want {
					t.Errorf("inode of /final%s = %d, want %d", path, got, want)
				}
				if got, ok := wfs.inodeToPath.GetInode("/tmp" + path); ok {
					t.Errorf("/tmp%s still maps to the inode %d", path, got)
				}
			}
			if path, _ := wfs.inodeToPath.GetForgottenPath(lostRenameInode + 4); path != "/final/sub/c" {
				t.Errorf("forgotten path = %q, want /final/sub/c", path)
			}
			if got := fh.FullPath(); got != "/final/sub/b" {
				t.Errorf("the open file's path = %q, want /final/sub/b", got)
			}

			// The listings of the old names are gone, and the new ones are
			// asked for: they find what the filer has.
			for _, dir := range []util.FullPath{"/final", "/final/sub"} {
				if wfs.inodeToPath.IsChildrenCached(dir) {
					t.Errorf("%s counts as listed", dir)
				}
			}
			if err := wfs.applyLocalMetadataEvent(context.Background(), metadataDeleteEvent("/", "none", false)); err != nil {
				t.Fatal(err)
			}
			for _, path := range []util.FullPath{"/tmp/a", "/tmp/sub", "/tmp/sub/b"} {
				if entry, _, err := wfs.metaCache.FindEntry(context.Background(), path); err == nil && entry != nil {
					t.Errorf("the local view still holds %s", path)
				}
			}
			var out fuse.EntryOut
			if code := wfs.Lookup(make(chan struct{}), &fuse.InHeader{NodeId: lostRenameInode + 2}, "b", &out); code != fuse.OK || out.NodeId != lostRenameInode+3 {
				t.Errorf("lookup of b in the moved directory = %v, inode %d, want OK and %d", code, out.NodeId, lostRenameInode+3)
			}
		})
	}
}

// An open file below the directory follows the move at the stamp the filer gave
// it, not at the directory's, which is earlier: another client's rename that the
// mount followed in between does not keep it at the old name.
func TestDirectoryRenameReplayStampsTheFilesOpenBelow(t *testing.T) {
	wfs, filer, fh := newLostDirRename(t, 2)
	fh.followedRename = followedRename{to: "/tmp/sub/b", tsNs: 5500}
	filer.onLost = func() {
		filer.mu.Lock()
		defer filer.mu.Unlock()
		filer.entries["/final"].CommitTsNs = 5000
		filer.entries["/final/sub/b"].CommitTsNs = 6000
	}
	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if got := fh.renamedTsNs.Load(); got != 6000 {
		t.Errorf("the open file counts as renamed at %d, want 6000", got)
	}
	if got := fh.lastKnownPath(); got != "/final/sub/b" {
		t.Errorf("the open file's path = %q, want /final/sub/b", got)
	}
}

// Another client takes an open file out of the directory before it moves, and
// the mount hears of it after. The file stays at its old name until then, for
// the event to find it, whatever has its name in the moved directory.
func TestDirectoryRenameReplayLeavesAFileTakenOutBefore(t *testing.T) {
	for name, another := range map[string]bool{"nothing has its name": false, "another file has its name": true} {
		t.Run(name, func(t *testing.T) {
			wfs, served, fh := newLostDirRename(t, 2)
			taken := lostRenameFile("b2", lostRenameInode+3)
			var once sync.Once
			served.beforeRename = func() {
				once.Do(func() {
					served.mu.Lock()
					defer served.mu.Unlock()
					delete(served.entries, "/tmp/sub/b")
					served.entries["/b2"] = proto.Clone(taken).(*filer_pb.Entry)
					if another {
						served.entries["/tmp/sub/b"] = lostRenameFile("b", lostRenameInode+9)
					}
				})
			}
			if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
				t.Fatalf("rename = %v, want OK", code)
			}
			if got := fh.FullPath(); got != "/tmp/sub/b" {
				t.Errorf("before the event the open file's path = %q, want /tmp/sub/b", got)
			}
			wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/tmp/sub/b", RenamedTo: "/b2", TsNs: 4000, MutationTsNs: 4000,
				Inode: lostRenameInode + 3, Crtime: taken.Attributes.Crtime, Signatures: []int32{77}})
			if got := fh.FullPath(); got != "/b2" {
				t.Errorf("after the event the open file's path = %q, want /b2", got)
			}
		})
	}
}

// So does what is not open there: the kernel goes on by its inode, and a program
// may work in the directory.
func TestDirectoryRenameReplayLeavesWhatIsNotOpenAndWasTakenOutBefore(t *testing.T) {
	wfs, served, _ := newLostDirRename(t, 2)
	var once sync.Once
	served.beforeRename = func() {
		once.Do(func() {
			served.mu.Lock()
			defer served.mu.Unlock()
			for from, to := range map[util.FullPath]util.FullPath{"/tmp/a": "/a2", "/tmp/sub/b": "/sub2/b", "/tmp/sub/c": "/sub2/c", "/tmp/sub": "/sub2"} {
				entry := served.entries[from]
				delete(served.entries, from)
				entry.Name = to.Name()
				served.entries[to] = entry
			}
		})
	}
	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if path, _ := wfs.inodeToPath.GetForgottenPath(lostRenameInode + 4); path != "/tmp/sub/c" {
		t.Errorf("forgotten path = %q, want /tmp/sub/c", path)
	}
	for _, moved := range []struct {
		from, to util.FullPath
		inode    uint64
		dir      bool
	}{{"/tmp/a", "/a2", lostRenameInode + 1, false}, {"/tmp/sub", "/sub2", lostRenameInode + 2, true}} {
		if got, _ := wfs.inodeToPath.GetPath(moved.inode); got != moved.from {
			t.Errorf("before the event the path = %q, want %s", got, moved.from)
		}
		wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: moved.from, RenamedTo: moved.to, TsNs: 4000, MutationTsNs: 4000,
			Inode: moved.inode, Crtime: 100, WasDirectory: moved.dir, Signatures: []int32{77}})
		if got, _ := wfs.inodeToPath.GetPath(moved.inode); got != moved.to {
			t.Errorf("after the event the path = %q, want %s", got, moved.to)
		}
	}
}

// takenOut is the event of another client that moved a file or a directory.
func takenOut(from, to util.FullPath, inode uint64, dir bool) meta_cache.EntryInvalidation {
	return meta_cache.EntryInvalidation{Path: from, RenamedTo: to, TsNs: 4000, MutationTsNs: 4000,
		Inode: inode, Crtime: 100, WasDirectory: dir, Signatures: []int32{77}}
}

// Another client takes files and directories out of the moved directory before
// the mount looks for them there. Its events name them there, where the mount
// never had them, and lead to them all the same.
func TestDirectoryRenameReplayFollowsWhatWasTakenOutSince(t *testing.T) {
	for name, another := range map[string]bool{"nothing has the names": false, "others have the names": true} {
		t.Run(name, func(t *testing.T) {
			wfs, served, fh := newLostDirRename(t, 2)
			served.onLost = func() {
				served.mu.Lock()
				defer served.mu.Unlock()
				for from, to := range map[util.FullPath]util.FullPath{"/final/sub/b": "/sub2/b", "/final/sub/c": "/sub2/c", "/final/sub": "/sub2"} {
					entry := served.entries[from]
					delete(served.entries, from)
					entry.Name = to.Name()
					served.entries[to] = entry
				}
				if another {
					served.entries["/final/sub"] = lostRenameDir("sub", lostRenameInode+8)
					served.entries["/final/sub/b"] = lostRenameFile("b", lostRenameInode+9)
				}
				delete(served.entries, "/final/a")
			}
			if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
				t.Fatalf("rename = %v, want OK", code)
			}
			wfs.onEntryInvalidation(takenOut("/final/sub", "/sub2", lostRenameInode+2, true))
			wfs.onEntryInvalidation(takenOut("/final/sub/b", "/sub2/b", lostRenameInode+3, false))
			wfs.onEntryInvalidation(takenOut("/final/sub/c", "/sub2/c", lostRenameInode+4, false))
			if got, _ := wfs.inodeToPath.GetPath(lostRenameInode + 2); got != "/sub2" {
				t.Errorf("the directory's path = %q, want /sub2", got)
			}
			if got := fh.FullPath(); got != "/sub2/b" || fh.lastKnownPath() != got {
				t.Errorf("the open file's path = %q, last known %q, want /sub2/b", got, fh.lastKnownPath())
			}
			if got, _ := wfs.inodeToPath.GetForgottenPath(lostRenameInode + 4); got != "/sub2/c" {
				t.Errorf("forgotten path = %q, want /sub2/c", got)
			}
		})
	}
}

// The number a closed file is stored with can be another than its inode here,
// and files of two directories renamed to one name can wait for events of the
// same name.
func TestDirectoryRenameReplayFollowsTheFileTheEventNames(t *testing.T) {
	const stored = lostRenameInode + 20
	wfs, served, _ := newLostDirRename(t, 2)
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/tmp", lostRenameFile("a", stored)), 0); err != nil {
		t.Fatal(err)
	}
	served.onLost = func() {
		served.mu.Lock()
		defer served.mu.Unlock()
		delete(served.entries, "/final/a")
	}
	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	wfs.inodeToPath.Lookup("/tmp2/a", 100, false, false, lostRenameInode+21, true)
	wfs.inodeToPath.NoteElsewhere("/final/a", "/tmp2/a", lostRenameInode+21, lostRenameInode+21)

	wfs.onEntryInvalidation(takenOut("/final/a", "/a1", stored, false))
	wfs.onEntryInvalidation(takenOut("/final/a", "/a2", lostRenameInode+21, false))
	for inode, want := range map[uint64]util.FullPath{lostRenameInode + 1: "/a1", lostRenameInode + 21: "/a2"} {
		if got, _ := wfs.inodeToPath.GetPath(inode); got != want {
			t.Errorf("path of %d = %q, want %s", inode, got, want)
		}
	}
}

// So does its removal of an open file: what is written to that goes nowhere.
func TestDirectoryRenameReplayLearnsOfARemovalSince(t *testing.T) {
	wfs, served, fh := newLostDirRename(t, 2)
	served.onLost = func() {
		served.mu.Lock()
		defer served.mu.Unlock()
		delete(served.entries, "/final/sub/b")
	}
	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	removal := meta_cache.EntryInvalidation{Path: "/final/sub/b", Deleted: true, TsNs: 4000, MutationTsNs: 4000,
		Inode: lostRenameInode + 9, Crtime: 100, Signatures: []int32{77}}
	wfs.onEntryInvalidation(removal)
	if wfs.handleDeleted(fh) {
		t.Error("the removal of another file at the name counts as the open one's")
	}
	removal.Inode = lostRenameInode + 3
	wfs.onEntryInvalidation(removal)
	if !wfs.handleDeleted(fh) {
		t.Error("the open file does not count as removed")
	}
}

// Another client moves a directory out and makes one of the same name before the
// rename. The mount's own stays at its old name for the event of that.
func TestDirectoryRenameReplayLeavesADirectoryReplacedBefore(t *testing.T) {
	wfs, served, _ := newLostDirRename(t, 2)
	var once sync.Once
	served.beforeRename = func() {
		once.Do(func() {
			served.mu.Lock()
			defer served.mu.Unlock()
			served.entries["/sub2"] = lostRenameDir("sub2", lostRenameInode+2)
			served.entries["/tmp/sub"] = lostRenameDir("sub", lostRenameInode+9)
		})
	}
	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if got, _ := wfs.inodeToPath.GetPath(lostRenameInode + 2); got != "/tmp/sub" {
		t.Errorf("before the event the directory's path = %q, want /tmp/sub", got)
	}
	wfs.onEntryInvalidation(takenOut("/tmp/sub", "/sub2", lostRenameInode+2, true))
	if got, _ := wfs.inodeToPath.GetPath(lostRenameInode + 2); got != "/sub2" {
		t.Errorf("after the event the directory's path = %q, want /sub2", got)
	}
}

// The filer fails one lookup below the directory. That does not end the others,
// and what it was about counts as moved until an event says otherwise.
func TestDirectoryRenameReplayFinishesItsLookupsAfterAFailure(t *testing.T) {
	wfs, served, fh := newLostDirRename(t, 1)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	served.onLost = func() {
		served.mu.Lock()
		defer served.mu.Unlock()
		// as if taken out before the rename
		delete(served.entries, "/final/a")
		delete(served.entries, "/final/sub/b")
	}
	served.answerLookup = func(ctx context.Context, path util.FullPath) error {
		switch path {
		case "/final/a":
			return status.Error(codes.Unknown, "read the store")
		case "/final/sub/b":
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
		}
		return nil
	}
	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if got := fh.FullPath(); got != "/tmp/sub/b" {
		t.Errorf("the open file's path = %q, want /tmp/sub/b", got)
	}
	if got, _ := wfs.inodeToPath.GetPath(lostRenameInode + 1); got != "/final/a" {
		t.Errorf("the path of a = %q, want /final/a", got)
	}
	wfs.onEntryInvalidation(takenOut("/tmp/a", "/a2", lostRenameInode+1, false))
	if got, _ := wfs.inodeToPath.GetPath(lostRenameInode + 1); got != "/a2" {
		t.Errorf("after the event the path of a = %q, want /a2", got)
	}
}

// roundRobinProxy forwards each new connection to the next backend in turn,
// as a Kubernetes Service spreads connections over the filer pods: one
// address, a filer per connection.
func roundRobinProxy(t *testing.T, backends ...pb.ServerAddress) pb.ServerAddress {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	var next atomic.Int32
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			backend := backends[int(next.Add(1)-1)%len(backends)]
			go func() {
				defer conn.Close()
				upstream, err := net.Dial("tcp", backend.ToGrpcAddress())
				if err != nil {
					return
				}
				defer upstream.Close()
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(upstream, conn); done <- struct{}{} }()
				go func() { _, _ = io.Copy(conn, upstream); done <- struct{}{} }()
				<-done
			}()
		}
	}()
	return pb.NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port)
}

// The same with more filers: the mount knows one address, a Service that
// hands each connection to a filer in turn. The rename goes out on the mux to
// the first filer, which commits it and then answers nothing, lookups
// included; the unary fallback reaches the other filer and finds no source.
// The outcome is read over new connections until one reaches a filer that
// answers: a cached channel to the stalled filer would never get there.
func TestRenameWhoseAnswerWasLostBehindOneServiceAddress(t *testing.T) {
	store := newLostRenameStore()
	stalled := &lostRenameFiler{renameRaceFiler: store, moveLost: true, stallLookups: true}
	stalled.lose.Store(1)
	healthy := &lostRenameFiler{renameRaceFiler: store}
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{stalled, healthy}, lostRenameFile("generation.json.tmp", lostRenameInode))
	wfs.option.FilerAddresses = []pb.ServerAddress{roundRobinProxy(t, wfs.option.FilerAddresses...)}
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	if code := renameFile(wfs, 1, 1, "generation.json.tmp", "generation.json"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if stalled.renames.Load() != 1 || healthy.renames.Load() != 0 {
		t.Fatalf("renames stalled=%d healthy=%d, want 1 and 0", stalled.renames.Load(), healthy.renames.Load())
	}
	if stalled.lookups.Load() == 0 {
		t.Fatalf("no outcome lookup reached the stalled filer: the test did not exercise asking again")
	}
	checkMovedLocally(t, wfs, "generation.json.tmp", "generation.json", lostRenameInode)
}

// The lost attempt got its first event through before it went silent: the
// mount already moved the file locally. Applying the move again when the
// outcome shows it landed must leave the same view.
func TestRenameWhoseAnswerWasLostAfterItsFirstEvent(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true, firstEventOnly: true}
	fake.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, lostRenameFile(".request.json.tmp", lostRenameInode))
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	if code := renameFile(wfs, 1, 1, ".request.json.tmp", "request.json"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	checkMovedLocally(t, wfs, ".request.json.tmp", "request.json", lostRenameInode)
}

// The outcome lookup is a snapshot of the destination. A newer write to it
// that reaches the mount between the lookup and the replay keeps its version:
// the replay carries the moved entry's commit stamp, as the filer's own rename
// events do, so the local view does not go back to the snapshot.
func TestRenameReplayKeepsANewerWriteToTheDestination(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.filerCallTimeout = replayLookupTimeout
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "final" {
			return
		}
		once.Do(func() {
			newer := lostRenameFile("final", lostRenameInode)
			newer.Content = []byte("a peer's later write")
			newer.Attributes.FileSize = uint64(len(newer.Content))
			newer.CommitTsNs = 6000
			if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory: "/",
				TsNs:      newer.CommitTsNs,
				EventNotification: &filer_pb.EventNotification{
					OldEntry:      &filer_pb.Entry{Name: "final"},
					NewEntry:      newer,
					NewParentPath: "/",
				},
			}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Errorf("apply the peer's write: %v", err)
			}
		})
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	local, _, err := wfs.metaCache.FindEntry(context.Background(), "/final")
	if err != nil || local == nil {
		t.Fatalf("local /final: %v", err)
	}
	if string(local.Content) != "a peer's later write" {
		t.Fatalf("local /final holds %q: the replay overwrote the newer write", local.Content)
	}
}

// The move landed; while the mount checks its outcome, another client
// creates a file at the old name, and the moved file is written again (its
// commit stamp now past the move's). The replay keeps both: the old name goes
// only while the mount still holds the moved file there.
func TestRenameReplayLeavesAFileCreatedAtTheOldNameSince(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.filerCallTimeout = replayLookupTimeout
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	recreated := lostRenameFile("tmp", lostRenameInode+1)
	recreated.CommitTsNs = 5500
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "tmp" {
			return
		}
		// The source lookup has answered that the old name is free.
		once.Do(func() {
			store.mu.Lock()
			store.entries["/tmp"] = proto.Clone(recreated).(*filer_pb.Entry)
			store.entries["/final"].CommitTsNs = 6000
			store.mu.Unlock()
			if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory:         "/",
				TsNs:              recreated.CommitTsNs,
				EventNotification: &filer_pb.EventNotification{NewEntry: recreated, NewParentPath: "/"},
			}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Errorf("apply the peer's create: %v", err)
			}
		})
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	ctx := context.Background()
	if local, _, err := wfs.metaCache.FindEntry(ctx, "/tmp"); err != nil || local == nil || local.Inode != lostRenameInode+1 {
		t.Fatalf("local /tmp = %v (%v), want the file created there since", local, err)
	}
	if local, _, err := wfs.metaCache.FindEntry(ctx, "/final"); err != nil || local == nil || local.Inode != lostRenameInode {
		t.Fatalf("local /final = %v (%v), want the moved file", local, err)
	}
}

// The mount holds the source as content no log position describes, as a
// write applied without a stamp leaves it. The replay removes the old name at
// the source's own commit all the same: unstamped, the removal would take what
// an event queued ahead of it put at the name since, and a delayed copy of the
// source's own write would bring the name back.
func TestRenameReplayRemovesAnUnversionedSourceAtItsStamp(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	ctx := context.Background()
	if _, version, err := wfs.metaCache.FindEntry(ctx, "/tmp"); err != nil || version != 0 {
		t.Fatalf("seeded /tmp at version %d (%v), want it unversioned", version, err)
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if err := wfs.metaCache.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{
		Directory:         "/",
		TsNs:              source.CommitTsNs,
		EventNotification: &filer_pb.EventNotification{NewEntry: source, NewParentPath: "/"},
	}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply the delayed write: %v", err)
	}
	if local, _, err := wfs.metaCache.FindEntry(ctx, "/tmp"); err == nil && local != nil {
		t.Fatal("a delayed copy of the source's write brought the old name back")
	}
}

// The table numbers a file apart from another it knows that was created at
// the same path in the same second, so the source's inode here can differ
// from its stored one. The replay moves the inode this mount has for the
// source.
func TestRenameReplayMovesTheSourceInodeThisMountHas(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	// Another file this mount knows holds the stored number first.
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, lostRenameFile("saved", lostRenameInode), lostRenameFile("tmp", lostRenameInode))
	local, ok := wfs.inodeToPath.GetInode("/tmp")
	if !ok || local == lostRenameInode {
		t.Fatalf("/tmp maps %d (%v): the test needs a number apart from the stored %d", local, ok, lostRenameInode)
	}
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if got, ok := wfs.inodeToPath.GetInode("/final"); !ok || got != local {
		t.Fatalf("/final maps %d (%v), want the source's %d", got, ok, local)
	}
	if _, ok := wfs.inodeToPath.GetInode("/tmp"); ok {
		t.Fatal("/tmp still maps an inode after the rename")
	}
}

// With NFS export the table keeps the path of a forgotten inode, so a file
// handle can still reach it. The replay moves that path too, as the rename's
// own events would.
func TestRenameReplayMovesAForgottenSource(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, lostRenameFile("tmp", lostRenameInode))
	wfs.inodeToPath.RetainForgotten(nfsExportForgottenInodes)
	wfs.inodeToPath.Forget(lostRenameInode, 1, nil, nil)
	if path, ok := wfs.inodeToPath.GetForgottenPath(lostRenameInode); !ok || path != "/tmp" {
		t.Fatalf("forgotten path = %q (%v), want /tmp", path, ok)
	}
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if path, ok := wfs.inodeToPath.GetForgottenPath(lostRenameInode); !ok || path != "/final" {
		t.Fatalf("forgotten path = %q (%v), want /final", path, ok)
	}
}

// Another client renames the new name away while the mount reads the
// rename's outcome, before the replay moves the forgotten source's retained
// path there. The path follows the file on, or an NFS handle of it would find
// the name it left and fail stale.
func TestRenameReplayFollowsAForgottenSourceThroughALaterRename(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.filerCallTimeout = replayLookupTimeout
	wfs.inodeToPath.RetainForgotten(nfsExportForgottenInodes)
	wfs.inodeToPath.Forget(lostRenameInode, 1, nil, nil)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "final" {
			return
		}
		once.Do(func() {
			moved := lostRenameFile("elsewhere", lostRenameInode)
			moved.CommitTsNs = 6000
			if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory: "/",
				TsNs:      moved.CommitTsNs,
				EventNotification: &filer_pb.EventNotification{
					OldEntry:      lostRenameFile("final", lostRenameInode),
					NewEntry:      moved,
					NewParentPath: "/",
				},
			}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Errorf("apply the other client's rename: %v", err)
			}
			wfs.metaCache.WaitForEntryInvalidations()
		})
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if path, ok := wfs.inodeToPath.GetForgottenPath(lostRenameInode); !ok || path != "/elsewhere" {
		t.Fatalf("forgotten path = %q (%v), want /elsewhere", path, ok)
	}
}

// A source the table had forgotten leaves the replay no live name to move. A
// name it maps at the old name now was looked up during the rename: here a
// directory a peer created there in the same second, so with the source's
// stored number. It stays.
func TestRenameReplayLeavesANameLookedUpDuringTheRename(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, lostRenameFile("tmp", lostRenameInode))
	wfs.filerCallTimeout = replayLookupTimeout
	wfs.inodeToPath.RetainForgotten(nfsExportForgottenInodes)
	wfs.inodeToPath.Forget(lostRenameInode, 1, nil, nil)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	dir := &filer_pb.Entry{Name: "tmp", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{
		FileMode: uint32(os.ModeDir | 0o755), Mtime: 100, Crtime: 100, Inode: lostRenameInode,
	}}
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "tmp" {
			return
		}
		once.Do(func() {
			store.mu.Lock()
			store.entries["/tmp"] = proto.Clone(dir).(*filer_pb.Entry)
			store.mu.Unlock()
			if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory:         "/",
				TsNs:              5500,
				EventNotification: &filer_pb.EventNotification{NewEntry: dir, NewParentPath: "/"},
			}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Errorf("apply the peer's mkdir: %v", err)
			}
			wfs.inodeToPath.Lookup("/tmp", dir.Attributes.Crtime, true, false, dir.Attributes.Inode, true)
		})
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if got, ok := wfs.inodeToPath.GetInode("/tmp"); !ok || got != lostRenameInode {
		t.Fatalf("/tmp maps %d (%v), want the directory looked up there", got, ok)
	}
	if got, ok := wfs.inodeToPath.GetInode("/final"); ok && got == lostRenameInode {
		t.Fatal("the replay moved the directory's name to /final")
	}
}

// A forgotten source the table numbered apart from its stored inode keeps its
// retained path: the replay cannot tell it from an earlier file at the old
// name, whose handles must not reach the moved one.
func TestRenameReplayLeavesAForgottenPathNumberedApart(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, lostRenameFile("saved", lostRenameInode), lostRenameFile("tmp", lostRenameInode))
	local, ok := wfs.inodeToPath.GetInode("/tmp")
	if !ok || local == lostRenameInode {
		t.Fatalf("/tmp maps %d (%v): the test needs a number apart from the stored %d", local, ok, lostRenameInode)
	}
	wfs.inodeToPath.RetainForgotten(nfsExportForgottenInodes)
	wfs.inodeToPath.Forget(local, 1, nil, nil)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	if path, ok := wfs.inodeToPath.GetForgottenPath(local); !ok || path != "/tmp" {
		t.Fatalf("forgotten path = %q (%v), want /tmp", path, ok)
	}
}

// renameOutcome asks again by itself and within its bound: a filer that
// refuses connections must not add RetryOnError's sleeps of a second and
// more to a rename that is already late.
func TestRenameOutcomeStaysWithinItsBound(t *testing.T) {
	const timeout = 200 * time.Millisecond
	for _, tc := range []struct {
		name  string
		filer func(t *testing.T) pb.ServerAddress
		bound time.Duration
	}{
		// Nothing listens on port 1: every attempt is turned away at once, and
		// asking again ends soon after a quarter of the call bound.
		{"refused", func(t *testing.T) pb.ServerAddress { return pb.NewServerAddressWithGrpcPort("127.0.0.1:1", 1) }, 500 * time.Millisecond},
		{"stalled", func(t *testing.T) pb.ServerAddress {
			return listenFiler(t, &lostRenameFiler{renameRaceFiler: newLostRenameStore(), stallLookups: true})
		}, askAgainAttempts*timeout + 500*time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.filerCallTimeout = timeout
			wfs.option.FilerAddresses = []pb.ServerAddress{tc.filer(t)}
			start := time.Now()
			moved := wfs.renameOutcome(context.Background(), &filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/", OldName: "tmp", NewDirectory: "/", NewName: "final",
			}, lostRenameFile("tmp", lostRenameInode))
			if moved != nil {
				t.Fatalf("renameOutcome = %v without an answer", moved)
			}
			if elapsed := time.Since(start); elapsed > tc.bound {
				t.Fatalf("renameOutcome took %v, want at most %v", elapsed, tc.bound)
			}
		})
	}
}

// The walk over several filer addresses runs the lookups once per filer, and
// the last filer of the walk speaks for the attempt: one filer's own failure
// earlier in the walk must not end the asking when the filer after it merely
// did not answer, and answers the next time.
func TestRenameOutcomeAsksAgainAfterAWalkEndingUnanswered(t *testing.T) {
	for _, tc := range []struct {
		name string
		slow func(store *renameRaceFiler) *lostRenameFiler
	}{
		{"stalled", func(store *renameRaceFiler) *lostRenameFiler {
			return &lostRenameFiler{renameRaceFiler: store, stallFirstLookups: 1}
		}},
		{"expired at the filer", func(store *renameRaceFiler) *lostRenameFiler {
			return &lostRenameFiler{renameRaceFiler: store, expireFirstLookups: 1}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newLostRenameStore()
			store.entries["/final"] = lostRenameFile("final", lostRenameInode)
			refusing := &lostRenameFiler{renameRaceFiler: store, refuseLookups: true}
			wfs := newInvalidateTestWFS(t)
			wfs.filerCallTimeout = 200 * time.Millisecond
			wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, refusing), listenFiler(t, tc.slow(store))}

			moved := wfs.renameOutcome(context.Background(), &filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/", OldName: "tmp", NewDirectory: "/", NewName: "final",
			}, lostRenameFile("tmp", lostRenameInode))
			if moved.GetAttributes().GetInode() != lostRenameInode {
				t.Fatalf("renameOutcome = %v, want the entry at /final from the second walk", moved)
			}
		})
	}
}

// The failure stands whenever the destination does not prove the move.
func TestRenameWhoseAnswerWasLostKeepsTheFailureWithoutProof(t *testing.T) {
	for _, tc := range []struct {
		name     string
		moveLost bool
		source   *filer_pb.Entry
		// onLost is another client's change after the lost attempt.
		onLost func(store *renameRaceFiler)
	}{{
		// The lost attempt never committed; someone deleted the source.
		name:   "source deleted, nothing moved",
		source: lostRenameFile("tmp", lostRenameInode),
		onLost: func(store *renameRaceFiler) {
			store.mu.Lock()
			delete(store.entries, "/tmp")
			store.mu.Unlock()
		},
	}, {
		// The move landed, then another client renamed its own file over the
		// destination: this rename's file is gone, which is not its success
		// to claim.
		name:     "destination replaced since",
		moveLost: true,
		source:   lostRenameFile("tmp", lostRenameInode),
		onLost: func(store *renameRaceFiler) {
			store.mu.Lock()
			store.entries["/final"] = lostRenameFile("final", lostRenameInode+1)
			store.mu.Unlock()
		},
	}, {
		// Nothing moved: the source is still there, and the next attempt
		// fails on a store that cannot write. A copy of the file at the
		// destination does not make the rename done.
		name:   "source still there, a copy at the destination",
		source: lostRenameFile("tmp", lostRenameInode),
		onLost: func(store *renameRaceFiler) {
			store.mu.Lock()
			store.entries["/final"] = lostRenameFile("final", lostRenameInode)
			store.failRenames = true
			store.mu.Unlock()
		},
	}, {
		// An entry stored without an inode (written through S3) proves
		// nothing, even where the move did land: another empty marker of the
		// same second would look the same.
		name:     "inodeless file",
		moveLost: true,
		source:   lostRenameFile("tmp", 0),
	}, {
		name:     "inodeless directory",
		moveLost: true,
		source:   lostRenameDir("tmp", 0),
	}, {
		// Another client made a directory of its own at the destination.
		name:   "another directory at the destination",
		source: lostRenameDir("tmp", lostRenameInode),
		onLost: func(store *renameRaceFiler) {
			store.mu.Lock()
			delete(store.entries, "/tmp")
			store.entries["/final"] = lostRenameDir("final", lostRenameInode+1)
			store.mu.Unlock()
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			store := newLostRenameStore()
			fake := &lostRenameFiler{renameRaceFiler: store, moveLost: tc.moveLost}
			if tc.onLost != nil {
				fake.onLost = func() { tc.onLost(store) }
			}
			fake.lose.Store(1)
			wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, tc.source)
			wfs.streamMutate = newStreamMutateMux(wfs)
			t.Cleanup(wfs.streamMutate.Close)

			if code := renameFile(wfs, 1, 1, "tmp", "final"); code == fuse.OK {
				t.Fatalf("rename = OK, want the failure: nothing shows this rename moved the file")
			}
			if _, ok := wfs.inodeToPath.GetInode("/final"); ok {
				t.Fatalf("/final maps to an inode after a failed rename")
			}
		})
	}
}

// A rename the filer answers keeps its answer, and costs no lookup: only a
// lost answer leaves anything to find out. One that the mutation stream did not
// take has no answer to lose.
func TestRenameAnsweredNotFoundLooksNothingUp(t *testing.T) {
	for _, tc := range []struct {
		name     string
		muxEnded bool
	}{
		{"unary", false},
		{"unary after a stream that has ended", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newLostRenameStore()
			fake := &lostRenameFiler{renameRaceFiler: store}
			var lookupsAtRename atomic.Int32
			fake.beforeRename = func() {
				lookupsAtRename.Store(fake.lookups.Load())
				// Another client renamed the source away just before.
				store.mu.Lock()
				store.entries["/final"] = store.entries["/tmp"]
				delete(store.entries, "/tmp")
				store.mu.Unlock()
			}
			wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, lostRenameFile("tmp", lostRenameInode))
			if tc.muxEnded {
				wfs.streamMutate = newStreamMutateMux(wfs)
				wfs.streamMutate.Close()
			}

			if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.ENOENT {
				t.Fatalf("rename = %v, want the filer's answer %v", code, fuse.ENOENT)
			}
			if got, at := fake.lookups.Load(), lookupsAtRename.Load(); got != at {
				t.Fatalf("lookups after the answered rename = %d, want none", got-at)
			}
		})
	}
}

func TestSameRenamedFile(t *testing.T) {
	file := func(edit func(*filer_pb.Entry)) *filer_pb.Entry {
		entry := lostRenameFile("f", lostRenameInode)
		if edit != nil {
			edit(entry)
		}
		return entry
	}
	symlink := func(target string) *filer_pb.Entry {
		return file(func(e *filer_pb.Entry) {
			e.Content = nil
			e.Attributes.FileSize = 0
			e.Attributes.FileMode = uint32(os.FileMode(0o777) | os.ModeSymlink)
			e.Attributes.SymlinkTarget = target
		})
	}
	inodeless := func(edit func(*filer_pb.Entry)) *filer_pb.Entry {
		return file(func(e *filer_pb.Entry) {
			e.Attributes.Inode = 0
			if edit != nil {
				edit(e)
			}
		})
	}
	for _, tc := range []struct {
		name          string
		source, moved *filer_pb.Entry
		want          bool
	}{
		{"same file", file(nil), file(nil), true},
		{"content changed since, same inode", file(nil), file(func(e *filer_pb.Entry) { e.Content = []byte("rewritten") }), true},
		// The same path in the same second: inode and creation time match.
		{"written at another time", file(nil), file(func(e *filer_pb.Entry) { e.Attributes.Mtime++ }), false},
		{"written at another time within the second", file(nil), file(func(e *filer_pb.Entry) { e.Attributes.MtimeNs = 1 }), false},
		{"another size", file(nil), file(func(e *filer_pb.Entry) {
			e.Content = []byte("other")
			e.Attributes.FileSize = 5
		}), false},
		{"other inode", file(nil), file(func(e *filer_pb.Entry) { e.Attributes.Inode++ }), false},
		{"other creation time", file(nil), file(func(e *filer_pb.Entry) { e.Attributes.Crtime++ }), false},
		{"inode on one side only", inodeless(nil), file(nil), false},
		{"symlink at the destination", file(nil), file(func(e *filer_pb.Entry) { e.Attributes.FileMode |= uint32(1 << 27) }), false},
		{"same symlink", symlink("a"), symlink("a"), true},
		// Another mount's symlink made at the same path in the same second.
		{"symlink to another target", symlink("a"), symlink("b"), false},
		{"other hard link", file(func(e *filer_pb.Entry) { e.HardLinkId = []byte("a") }), file(func(e *filer_pb.Entry) { e.HardLinkId = []byte("b") }), false},
		{"inodeless", inodeless(nil), inodeless(nil), false},
		{"directory", file(func(e *filer_pb.Entry) { e.IsDirectory = true }), file(func(e *filer_pb.Entry) { e.IsDirectory = true }), false},
		{"nothing at the destination", file(nil), nil, false},
		{"no attributes", file(nil), &filer_pb.Entry{Name: "f"}, false},
	} {
		if got := sameRenamedFile(tc.source, tc.moved); got != tc.want {
			t.Errorf("%s: sameRenamedFile = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestRenameAnswerLost(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"no status", errors.New("connection reset"), true},
		{"unavailable", status.Error(codes.Unavailable, "filer x: call timed out"), true},
		{"client connection closing", status.Error(codes.Canceled, "grpc: the client connection is closing"), true},
		{"reset stream", status.Error(codes.Internal, "stream terminated by RST_STREAM"), true},
		{"filer's not found", status.Error(codes.Unknown, filer_pb.ErrNotFound.Error()), false},
		{"filer's not empty", status.Error(codes.Unknown, "/a is not empty"), false},
		{"filer's not found status", status.Error(codes.NotFound, "/a not found"), false},
	} {
		if got := renameAnswerLost(tc.err); got != tc.want {
			t.Errorf("%s: renameAnswerLost = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// wireLostRenameView gives wfs a local view that hands its entry invalidations
// to the mount's handles, as a running mount's does and the test default's
// does not, and reports each directory update it applies to onUpdate. The
// entries go into it as newLostRenameWFS put them into the one it replaces.
func wireLostRenameView(t *testing.T, wfs *WFS, onUpdate func(util.FullPath), entries ...*filer_pb.Entry) {
	t.Helper()
	mapper, err := meta_cache.NewUidGidMapper("", "")
	if err != nil {
		t.Fatalf("uid/gid mapper: %v", err)
	}
	wfs.metaCache.Shutdown()
	// newCreateTestWFS shuts down whichever view wfs has at the end.
	wfs.metaCache = meta_cache.NewMetaCache(filepath.Join(t.TempDir(), "wired"), mapper, util.FullPath("/"), false,
		func(path util.FullPath) { wfs.inodeToPath.MarkChildrenCached(path) },
		func(path util.FullPath) bool { return wfs.inodeToPath.IsChildrenCached(path) },
		wfs.onEntryInvalidation, onUpdate)
	for _, entry := range entries {
		if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", entry), 0); err != nil {
			t.Fatalf("seed %s: %v", entry.Name, err)
		}
	}
}

// The replay moves the file and its handle before the old name goes, as the
// filer's own events come. A removal applied while a listing of the old
// directory is being built is replayed with entry invalidations when the
// listing completes; one that found the handle still at the old name would
// mark it deleted, and the handle's later writes would never be published.
func TestRenameReplayMovesTheHandleBeforeTheOldNameGoes(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	var mu sync.Mutex
	var mappedAtUpdate []bool
	wireLostRenameView(t, wfs, func(dir util.FullPath) {
		if dir != "/" {
			return
		}
		_, mapped := wfs.inodeToPath.GetInode("/tmp")
		mu.Lock()
		mappedAtUpdate = append(mappedAtUpdate, mapped)
		mu.Unlock()
	}, source)
	inode, _ := wfs.inodeToPath.GetInode("/tmp")
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, proto.Clone(source).(*filer_pb.Entry), 0, 0)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	mu.Lock()
	mappedAtUpdate = nil
	mu.Unlock()

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK", code)
	}
	mu.Lock()
	updates := append([]bool(nil), mappedAtUpdate...)
	mu.Unlock()
	// The last update of the directory is the old name's removal.
	if len(updates) == 0 || updates[len(updates)-1] {
		t.Fatalf("/tmp still had its inode when its removal was applied (mapped at each update: %v)", updates)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	if fh.isDeleted {
		t.Fatal("the moved handle is marked deleted")
	}
	checkMovedLocally(t, wfs, "tmp", "final", inode)
}

// Another client puts its own file at the new name while the mount reads the
// rename's outcome. The event reaches the mount while no inode here has the
// name, so no handle; the replay then moves the source's handle there. The
// handle takes the name's newer entry from the replay as from the event: its
// inode gives the name up to the other file, so a lookup reaches that one,
// and the handle, whose file has no name left, is marked as a replaced
// rename target's is.
func TestRenameReplayGivesANameTakenSinceToTheOtherFile(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.filerCallTimeout = replayLookupTimeout
	wireLostRenameView(t, wfs, nil, source)
	inode, _ := wfs.inodeToPath.GetInode("/tmp")
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, proto.Clone(source).(*filer_pb.Entry), 0, 0)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	other := lostRenameFile("final", lostRenameInode+5)
	other.Content = []byte("another client's")
	other.Attributes.FileSize = uint64(len(other.Content))
	other.CommitTsNs = 6000
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "final" {
			return
		}
		once.Do(func() {
			if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory: "/",
				TsNs:      other.CommitTsNs,
				EventNotification: &filer_pb.EventNotification{
					OldEntry:      &filer_pb.Entry{Name: "final"},
					NewEntry:      other,
					NewParentPath: "/",
				},
			}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Errorf("apply the other client's create: %v", err)
			}
			wfs.metaCache.WaitForEntryInvalidations()
		})
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK: the move landed", code)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	if got, ok := wfs.inodeToPath.GetInode("/final"); ok && got == inode {
		t.Fatalf("/final maps the moved file's inode %d, whose handle answers for it with the moved file", inode)
	}
	if !fh.isDeleted {
		t.Fatal("the moved file's handle is not marked: its flush would publish over the other file")
	}
	if _, ok := wfs.inodeToPath.GetInode("/tmp"); ok {
		t.Fatal("/tmp still maps an inode after the rename")
	}
	if local, _, err := wfs.metaCache.FindEntry(context.Background(), "/final"); err != nil || local == nil || local.Inode != lostRenameInode+5 {
		t.Fatalf("local /final = %v (%v), want the other client's file", local, err)
	}
}

// The lost attempt never reached the store. Meanwhile another client deleted
// the old name, created a file there in the same second, which gets the same
// inode and creation time, and renamed that one to the new name. The retry
// finds no source and the destination holds a file that looks like it, but
// was written at its own time: the rename keeps its failure.
func TestRenameReplayDoesNotTakeAFileRecreatedInTheSameSecond(t *testing.T) {
	store := newLostRenameStore()
	stalled := &lostRenameFiler{renameRaceFiler: store}
	stalled.lose.Store(1)
	healthy := &lostRenameFiler{renameRaceFiler: store}
	source := lostRenameFile("tmp", lostRenameInode)
	source.Attributes.MtimeNs = 1000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{stalled, healthy}, source)
	stalled.onLost = func() {
		recreated := lostRenameFile("final", lostRenameInode)
		recreated.Attributes.MtimeNs = 2000
		store.mu.Lock()
		delete(store.entries, "/tmp")
		store.entries["/final"] = recreated
		store.mu.Unlock()
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.EIO {
		t.Fatalf("rename = %v, want EIO: the lost attempt may have run, and the file at the new name is another's", code)
	}
	if got, ok := wfs.inodeToPath.GetInode("/final"); ok && got == lostRenameInode {
		t.Fatal("the source's inode was moved to the other client's file")
	}
}

// A file written since it was read: the rename publishes it before it sends
// the rename, so what the filer moves is the published entry, not the one the
// rename read first. The replay knows the moved file by the published one.
func TestRenameWhoseAnswerWasLostSucceedsForAFileItPublishedFirst(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake})
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	out := createDeferredFile(t, wfs, 1, "tmp")
	markWritten(wfs, out, 9)

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK: the first attempt moved the file", code)
	}
	if moved := store.stored("/final"); moved == nil || moved.Attributes.FileSize != 9 {
		t.Fatalf("store /final = %v, want the published file", moved)
	}
	checkMovedLocally(t, wfs, "tmp", "final", out.NodeId)
}

// Another client removes the new name while the mount reads the rename's
// outcome. The removal reaches the mount while no inode here has the name, so
// no handle, and its tombstone keeps the replay's older entry out. The moved
// handle then gets the removal from the replay and is marked deleted, as an
// unlink marks it, so its flushes publish nothing.
func TestRenameReplayGivesARemovalSinceToTheMovedHandle(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.filerCallTimeout = replayLookupTimeout
	wireLostRenameView(t, wfs, nil, source)
	inode, _ := wfs.inodeToPath.GetInode("/tmp")
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, proto.Clone(source).(*filer_pb.Entry), 0, 0)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "final" {
			return
		}
		once.Do(func() {
			if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory:         "/",
				TsNs:              6000,
				EventNotification: &filer_pb.EventNotification{OldEntry: lostRenameFile("final", lostRenameInode)},
			}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Errorf("apply the other client's removal: %v", err)
			}
			wfs.metaCache.WaitForEntryInvalidations()
		})
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK: the move landed", code)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	if !fh.isDeleted {
		t.Fatal("the moved handle missed the removal of its name: its flush would publish there")
	}
	if local, _, err := wfs.metaCache.FindEntry(context.Background(), "/final"); err == nil && local != nil {
		t.Fatalf("local /final = %v, want the name removed", local)
	}
}

// Another client renames the new name away while the mount reads the
// rename's outcome. The event reaches the mount while no inode here has the
// name, so no handle, and its tombstone keeps the replay's older entry out.
// The tombstone keeps where the file went, so the moved handle follows it
// there, as the event would have moved it, and is not marked deleted: marked,
// it would drop the writes made through it.
func TestRenameReplayDoesNotTakeANameVacatedSinceForAnUnlink(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.filerCallTimeout = replayLookupTimeout
	wireLostRenameView(t, wfs, nil, source)
	inode, _ := wfs.inodeToPath.GetInode("/tmp")
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, proto.Clone(source).(*filer_pb.Entry), 0, 0)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "final" {
			return
		}
		once.Do(func() {
			elsewhere := lostRenameFile("elsewhere", lostRenameInode)
			elsewhere.CommitTsNs = 6000
			if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory: "/",
				TsNs:      6000,
				EventNotification: &filer_pb.EventNotification{
					OldEntry:      &filer_pb.Entry{Name: "final"},
					NewEntry:      elsewhere,
					NewParentPath: "/",
				},
			}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Errorf("apply the other client's rename: %v", err)
			}
			wfs.metaCache.WaitForEntryInvalidations()
		})
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK: the move landed", code)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	if fh.isDeleted {
		t.Fatal("the moved handle was marked deleted for a name renamed away: its writes would be dropped")
	}
	if got, ok := wfs.inodeToPath.GetInode("/elsewhere"); !ok || got != inode {
		t.Fatalf("/elsewhere maps to %d (%v), want the moved file's inode %d: the handle did not follow its file", got, ok, inode)
	}
	if local, _, err := wfs.metaCache.FindEntry(context.Background(), "/final"); err == nil && local != nil {
		t.Fatalf("local /final = %v, want the name vacated", local)
	}
}

// Another client renames the new name away and then moves or unlinks the file
// at the name it went to, both while the mount reads the rename's outcome. The
// moved handle follows each rename away and takes what happened at the last
// name, as the events would have given it.
func TestRenameReplayFollowsTheFileThroughLaterRenames(t *testing.T) {
	for _, then := range []string{"renamed", "unlinked"} {
		t.Run(then, func(t *testing.T) {
			store := newLostRenameStore()
			fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
			fake.lose.Store(1)
			source := lostRenameFile("tmp", lostRenameInode)
			source.CommitTsNs = 5000
			wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
			wfs.filerCallTimeout = replayLookupTimeout
			wireLostRenameView(t, wfs, nil, source)
			inode, _ := wfs.inodeToPath.GetInode("/tmp")
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, proto.Clone(source).(*filer_pb.Entry), 0, 0)
			wfs.streamMutate = newStreamMutateMux(wfs)
			t.Cleanup(wfs.streamMutate.Close)
			apply := func(resp *filer_pb.SubscribeMetadataResponse) {
				if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), resp, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
					t.Errorf("apply the other client's event: %v", err)
				}
			}
			renamed := func(from, to string, tsNs int64) *filer_pb.SubscribeMetadataResponse {
				moved := lostRenameFile(to, lostRenameInode)
				moved.CommitTsNs = tsNs
				return &filer_pb.SubscribeMetadataResponse{
					Directory: "/",
					TsNs:      tsNs,
					EventNotification: &filer_pb.EventNotification{
						OldEntry:      lostRenameFile(from, lostRenameInode),
						NewEntry:      moved,
						NewParentPath: "/",
					},
				}
			}
			var once sync.Once
			fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
				if r.Name != "final" {
					return
				}
				once.Do(func() {
					apply(renamed("final", "elsewhere", 6000))
					if then == "renamed" {
						apply(renamed("elsewhere", "third", 7000))
					} else {
						apply(&filer_pb.SubscribeMetadataResponse{
							Directory:         "/",
							TsNs:              7000,
							EventNotification: &filer_pb.EventNotification{OldEntry: lostRenameFile("elsewhere", lostRenameInode)},
						})
					}
					wfs.metaCache.WaitForEntryInvalidations()
				})
			}

			if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
				t.Fatalf("rename = %v, want OK: the move landed", code)
			}
			wfs.metaCache.WaitForEntryInvalidations()
			if then == "unlinked" {
				if !fh.isDeleted {
					t.Fatal("the moved handle missed the unlink of the name its file went to: its flush would publish there")
				}
				return
			}
			if fh.isDeleted {
				t.Fatal("the moved handle was marked deleted for a file renamed away: its writes would be dropped")
			}
			if got, ok := wfs.inodeToPath.GetInode("/third"); !ok || got != inode {
				t.Fatalf("/third maps to %d (%v), want the moved file's inode %d: the handle stopped at a vacated name", got, ok, inode)
			}
		})
	}
}

// As above with no handle open: the kernel still holds the moved inode and
// reaches the file through it, so the inode follows the file to the name it
// went to rather than staying on the vacated one.
func TestRenameReplayMovesAnInodeWithNoHandleAfterItsFile(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.filerCallTimeout = replayLookupTimeout
	wireLostRenameView(t, wfs, nil, source)
	inode, _ := wfs.inodeToPath.GetInode("/tmp")
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "final" {
			return
		}
		once.Do(func() {
			elsewhere := lostRenameFile("elsewhere", lostRenameInode)
			elsewhere.CommitTsNs = 6000
			if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
				Directory: "/",
				TsNs:      6000,
				EventNotification: &filer_pb.EventNotification{
					OldEntry:      lostRenameFile("final", lostRenameInode),
					NewEntry:      elsewhere,
					NewParentPath: "/",
				},
			}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Errorf("apply the other client's rename: %v", err)
			}
			wfs.metaCache.WaitForEntryInvalidations()
		})
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK: the move landed", code)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	if got, ok := wfs.inodeToPath.GetInode("/elsewhere"); !ok || got != inode {
		t.Fatalf("/elsewhere maps to %d (%v), want the moved file's inode %d", got, ok, inode)
	}
	if got, ok := wfs.inodeToPath.GetInode("/final"); ok {
		t.Fatalf("/final still maps to inode %d, want the vacated name dropped", got)
	}
}

// TestRenameReplayDoesNotMoveAnInodeAfterAnotherFile: another client unlinks
// the moved file, puts another at its name and renames that one away, all
// before the replay. The rename away there is the other file's, so the moved
// file's inode stays out of its way.
func TestRenameReplayDoesNotMoveAnInodeAfterAnotherFile(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.filerCallTimeout = replayLookupTimeout
	wireLostRenameView(t, wfs, nil, source)
	inode, _ := wfs.inodeToPath.GetInode("/tmp")
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "final" {
			return
		}
		once.Do(func() {
			other := lostRenameFile("final", lostRenameInode+1)
			other.CommitTsNs = 5600
			elsewhere := lostRenameFile("elsewhere", lostRenameInode+1)
			elsewhere.CommitTsNs = 6000
			for _, event := range []*filer_pb.SubscribeMetadataResponse{
				{Directory: "/", TsNs: 5500, EventNotification: &filer_pb.EventNotification{OldEntry: lostRenameFile("final", lostRenameInode)}},
				{Directory: "/", TsNs: 5600, EventNotification: &filer_pb.EventNotification{NewEntry: other, NewParentPath: "/"}},
				{Directory: "/", TsNs: 6000, EventNotification: &filer_pb.EventNotification{OldEntry: other, NewEntry: elsewhere, NewParentPath: "/"}},
			} {
				if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
					t.Errorf("apply the other client's event at %d: %v", event.TsNs, err)
				}
			}
			wfs.metaCache.WaitForEntryInvalidations()
		})
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK: the move landed", code)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	if got, ok := wfs.inodeToPath.GetInode("/elsewhere"); ok && got == inode {
		t.Fatalf("/elsewhere maps to the moved file's inode %d, want it left to the other file", got)
	}
}
