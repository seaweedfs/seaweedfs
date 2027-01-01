//go:build !freebsd

package mount

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// hardLinkFiler stores the entries of "/" the way the filer stores hard
// links: a name record pointing at a shared blob that holds the content and
// the link count. Removing a link lowers the count and stamps the ctime.
type hardLinkFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	records map[string]*filer_pb.Entry
	blobs   map[string]*filer_pb.Entry
	stamp   int64
	// noStamps leaves the commit stamp out of what is stored, as a filer does
	// that has none. The answers still have the position.
	noStamps bool
	// failLookups fails that many lookups of failName once a delete ran.
	failName    string
	failLookups int
	deleted     bool
	// failDeletes refuses every delete, as a store that cannot write does.
	failDeletes bool
	// noDeleteEvents answers a delete without its event.
	noDeleteEvents bool
	// loseDeleteAnswer has the next delete done without its answer reaching the
	// mount.
	loseDeleteAnswer bool
	// failKvGets refuses to read a hard link's record, denyKvGets does it the
	// way the filer refuses a scoped token.
	failKvGets, denyKvGets bool
	// recordsPaths has the filer tell the names of a hard-linked file, after
	// stalePaths, which are none of its names any more. A filer from before it
	// recorded them does not.
	recordsPaths bool
	stalePaths   []string
	// deleteEntered, when set, is closed as a delete arrives, which then
	// waits for deleteRelease.
	deleteEntered, deleteRelease chan struct{}
	// beforeCreate, when set, runs once as the next create arrives, under the
	// lock: another client's change that lands just before it.
	beforeCreate func()
	// afterCreate, when set, runs once after the next create is stored, under
	// the lock; an error it returns is the answer the mount gets instead.
	afterCreate func() error
	// unlinkInCreate, when set, is a name of the file that another client removes
	// while the filer stores the next create, which counts the name off.
	unlinkInCreate string
	// beforeUpdate, when set, runs as each update arrives, under the lock.
	beforeUpdate func()
	// loseUpdateAnswer has the next update stored without its answer reaching
	// the mount.
	loseUpdateAnswer bool
	// beforeCache, when set, runs as a request to cache a remote object
	// arrives, under the lock.
	beforeCache func()
	// position, when set, is how far the lookups claim to have the log, as a
	// filer does while another one on its store has events to deliver. The
	// commit of the entry they answer with is always in it.
	position int64
	// updates, creates, lookups and links count the requests that arrived.
	updates, creates, lookups, links int
	// linksEntries has the filer announce LinkEntry, and loseLinkAnswer has the
	// next one done without its answer reaching the mount.
	linksEntries, loseLinkAnswer bool
	// beforeRename runs once as the next rename arrives, the same way, and
	// afterRename once before the answer to it ends, without the lock.
	beforeRename, afterRename func()
	// lookupEntered, when set, runs as a lookup of the name arrives, before
	// it takes the store's lock.
	lookupEntered func(ctx context.Context, name string)
	// lookupAnswered, when set, runs once a lookup of the name has its answer,
	// before the mount gets it, without the store's lock.
	lookupAnswered func(name string)
}

func (s *hardLinkFiler) onLookup(entered func(ctx context.Context, name string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookupEntered = entered
}

func (s *hardLinkFiler) resolve(name string) *filer_pb.Entry {
	record := s.records[name]
	if record == nil {
		return nil
	}
	entry := record
	if len(record.HardLinkId) > 0 {
		entry = s.blobs[string(record.HardLinkId)]
	}
	entry = proto.Clone(entry).(*filer_pb.Entry)
	entry.Name = name
	return entry
}

func (s *hardLinkFiler) store(entry *filer_pb.Entry) *filer_pb.Entry {
	s.stamp++
	stored := filer.FromPbEntry("/", entry).ToProtoEntry()
	stored.CommitTsNs = s.stamp
	if s.noStamps {
		stored.CommitTsNs = 0
	}
	if old := s.records[entry.Name]; old != nil && len(old.HardLinkId) > 0 && string(old.HardLinkId) != string(entry.HardLinkId) {
		s.unlinkBlob(old.HardLinkId)
	}
	if len(entry.HardLinkId) > 0 {
		s.blobs[string(entry.HardLinkId)] = stored
		s.records[entry.Name] = &filer_pb.Entry{Name: entry.Name, HardLinkId: entry.HardLinkId}
	} else {
		s.records[entry.Name] = stored
	}
	return s.resolve(entry.Name)
}

func (s *hardLinkFiler) unlinkBlob(id []byte) {
	blob := s.blobs[string(id)]
	if blob.HardLinkCounter--; blob.HardLinkCounter <= 0 {
		delete(s.blobs, string(id))
		return
	}
	now := time.Now()
	blob.Attributes.Ctime, blob.Attributes.CtimeNs = now.Unix(), int32(now.Nanosecond())
}

func (s *hardLinkFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.mu.Lock()
	entered, answered := s.lookupEntered, s.lookupAnswered
	s.mu.Unlock()
	if answered != nil {
		defer answered(r.Name)
	}
	if entered != nil {
		entered(ctx, r.Name)
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookups++
	if s.deleted && r.Name == s.failName && s.failLookups > 0 {
		s.failLookups--
		return nil, status.Error(codes.Internal, "store read failed")
	}
	entry := s.resolve(r.Name)
	if entry == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	position := s.stamp
	if s.position != 0 {
		position = max(s.position, entry.CommitTsNs)
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry, LogTsNs: position}, nil
}

func (s *hardLinkFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.creates++
	if before := s.beforeCreate; before != nil {
		s.beforeCreate = nil
		before()
	}
	current := s.resolve(r.Entry.Name)
	if r.OExcl && current != nil {
		return &filer_pb.CreateEntryResponse{Error: filer_pb.ErrEntryAlreadyExists.Error(), ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	if !conditionHolds(r.GetCondition(), current) {
		return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	if name := s.unlinkInCreate; name != "" {
		s.unlinkInCreate = ""
		delete(s.records, name)
		r.Entry.HardLinkCounter--
	}
	stored := s.store(r.Entry)
	if after := s.afterCreate; after != nil {
		s.afterCreate = nil
		if err := after(); err != nil {
			return nil, err
		}
	}
	return &filer_pb.CreateEntryResponse{LogTsNs: s.stamp, MetadataEvent: &filer_pb.SubscribeMetadataResponse{
		Directory:         r.Directory,
		TsNs:              s.stamp,
		MutationTsNs:      s.stamp,
		EventNotification: &filer_pb.EventNotification{OldEntry: current, NewEntry: stored, NewParentPath: r.Directory},
	}}, nil
}

func (s *hardLinkFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	resp := &filer_pb.GetFilerConfigurationResponse{}
	if s.linksEntries {
		resp.Capabilities = []string{filer_pb.OfEveryFiler(filer_pb.CapabilityLinkEntry)}
	}
	return resp, nil
}

// LinkEntry links the way the filer does, with its own update and create.
func (s *hardLinkFiler) LinkEntry(ctx context.Context, r *filer_pb.LinkEntryRequest) (*filer_pb.LinkEntryResponse, error) {
	s.mu.Lock()
	s.links++
	taken := s.resolve(r.NewName) != nil
	s.mu.Unlock()
	if taken {
		return &filer_pb.LinkEntryResponse{Created: &filer_pb.CreateEntryResponse{Error: "EEXIST: " + r.NewName, ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}}, nil
	}
	for range maxLinkSourceUpdates {
		stored := s.stored(r.OldName)
		if stored == nil {
			return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
		}
		inode := stored.Attributes.Inode
		if inode == 0 {
			inode = util.NewFullPath(r.OldDirectory, r.OldName).AsInode(stored.Attributes.Crtime)
		}
		if stored.IsDirectory || inode != r.Inode {
			return nil, status.Error(codes.FailedPrecondition, "another file")
		}
		linked := proto.Clone(stored).(*filer_pb.Entry)
		if len(linked.HardLinkId) == 0 {
			linked.HardLinkId, linked.HardLinkCounter, linked.Attributes.Inode = filer.NewHardLinkId(), 1, inode
		}
		now := time.Now()
		linked.Attributes.Ctime, linked.Attributes.CtimeNs = now.Unix(), int32(now.Nanosecond())
		source, err := s.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: r.OldDirectory, Entry: linked,
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}}}})
		if status.Code(err) == codes.FailedPrecondition || status.Code(err) == codes.NotFound {
			continue
		}
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		name := s.resolve(r.OldName)
		s.mu.Unlock()
		name.Name, name.HardLinkCounter = r.NewName, name.HardLinkCounter+1
		created, err := s.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: r.NewDirectory, Entry: name, OExcl: true})
		if err != nil {
			return nil, err
		}
		if s.loseLinkAnswer {
			s.loseLinkAnswer = false
			return nil, status.Error(codes.Unavailable, "connection lost")
		}
		return &filer_pb.LinkEntryResponse{Source: source, Created: created}, nil
	}
	return nil, status.Error(codes.Aborted, "the file keeps changing")
}

func (s *hardLinkFiler) UpdateEntry(ctx context.Context, r *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updates++
	if s.beforeUpdate != nil {
		s.beforeUpdate()
	}
	current := s.resolve(r.Entry.Name)
	if current == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	if !conditionHolds(r.GetCondition(), current) {
		return nil, status.Error(codes.FailedPrecondition, filer_pb.ErrPreconditionFailed.Error())
	}
	stored := s.store(r.Entry)
	if s.loseUpdateAnswer {
		s.loseUpdateAnswer = false
		return nil, status.Error(codes.Unavailable, "connection lost")
	}
	return &filer_pb.UpdateEntryResponse{MetadataEvent: &filer_pb.SubscribeMetadataResponse{
		Directory:         r.Directory,
		TsNs:              stored.CommitTsNs,
		MutationTsNs:      stored.CommitTsNs,
		EventNotification: &filer_pb.EventNotification{OldEntry: current, NewEntry: stored, NewParentPath: r.Directory},
	}}, nil
}

func conditionHolds(condition *filer_pb.WriteCondition, current *filer_pb.Entry) bool {
	for _, c := range condition.GetClauses() {
		matches := false
		switch c.Kind {
		case filer_pb.WriteCondition_IF_ENTRY_EQUAL:
			expected := proto.Clone(c.ExpectedEntry).(*filer_pb.Entry)
			filer_pb.BeforeEntrySerialization(expected.Chunks)
			if current != nil {
				filer_pb.BeforeEntrySerialization(current.Chunks)
			}
			matches = current != nil && proto.Equal(expected, current)
		case filer_pb.WriteCondition_IF_NOT_EXISTS:
			matches = current == nil
		}
		if !matches {
			return false
		}
	}
	return true
}

func (s *hardLinkFiler) DeleteEntry(ctx context.Context, r *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if s.deleteEntered != nil {
		close(s.deleteEntered)
		<-s.deleteRelease
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failDeletes {
		return &filer_pb.DeleteEntryResponse{Error: "store write failed"}, nil
	}
	record := s.records[r.Name]
	if record == nil {
		return &filer_pb.DeleteEntryResponse{}, nil
	}
	old := s.resolve(r.Name)
	delete(s.records, r.Name)
	s.deleted = true
	if len(record.HardLinkId) > 0 {
		s.unlinkBlob(record.HardLinkId)
	}
	s.stamp++
	if s.loseDeleteAnswer {
		s.loseDeleteAnswer = false
		return nil, status.Error(codes.Unavailable, "connection lost")
	}
	if s.noDeleteEvents {
		return &filer_pb.DeleteEntryResponse{}, nil
	}
	return &filer_pb.DeleteEntryResponse{MetadataEvent: &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: s.stamp, MutationTsNs: s.stamp,
		EventNotification: &filer_pb.EventNotification{OldEntry: old}}}, nil
}

// KvGet returns the record of a hard-linked file, which goes with its last name.
func (s *hardLinkFiler) KvGet(ctx context.Context, r *filer_pb.KvGetRequest) (*filer_pb.KvGetResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.denyKvGets {
		return nil, status.Error(codes.PermissionDenied, "not allowed to a scoped token")
	}
	if s.failKvGets {
		return &filer_pb.KvGetResponse{Error: "store read failed"}, nil
	}
	if id, found := bytes.CutPrefix(r.Key, filer.LinkPathsKey(nil)); found && s.recordsPaths {
		paths := slices.Clone(s.stalePaths)
		for _, name := range slices.Sorted(maps.Keys(s.records)) {
			if bytes.Equal(s.records[name].HardLinkId, id) {
				paths = append(paths, "/"+name)
			}
		}
		return &filer_pb.KvGetResponse{Value: filer.EncodeLinkPaths(paths)}, nil
	}
	blob := s.blobs[string(r.Key)]
	if blob == nil {
		return &filer_pb.KvGetResponse{}, nil
	}
	value, err := proto.Marshal(blob)
	return &filer_pb.KvGetResponse{Value: value}, err
}

// StreamRenameEntry moves a name within "/", over what the new name held.
func (s *hardLinkFiler) StreamRenameEntry(r *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	s.mu.Lock()
	if before := s.beforeRename; before != nil {
		s.beforeRename = nil
		before()
	}
	moved := s.resolve(r.OldName)
	if moved == nil {
		s.mu.Unlock()
		return fmt.Errorf("%s not found: %w", r.OldName, filer_pb.ErrNotFound)
	}
	moved.Name = r.NewName
	moved = s.store(moved)
	delete(s.records, r.OldName)
	after := s.afterRename
	s.afterRename = nil
	s.mu.Unlock()
	old := &filer_pb.Entry{Name: r.OldName}
	for _, notification := range []*filer_pb.EventNotification{{OldEntry: old, NewEntry: moved, NewParentPath: r.NewDirectory}, {OldEntry: old}} {
		if err := stream.Send(&filer_pb.StreamRenameEntryResponse{Directory: r.OldDirectory, EventNotification: notification, TsNs: moved.CommitTsNs}); err != nil {
			return err
		}
	}
	if after != nil {
		after()
	}
	return nil
}

func (s *hardLinkFiler) stored(name string) *filer_pb.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resolve(name)
}

// failSurvivorReads fails every lookup of "final" once a delete ran.
func failSurvivorReads(fake *hardLinkFiler, fail bool) {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	fake.failName, fake.failLookups = "final", 0
	if fail {
		fake.failLookups = 1 << 30
	}
}

func linkHandleChunk(key uint64, offset int64) *filer_pb.FileChunk {
	return &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: key, Cookie: 1}, Offset: offset, Size: 100, ModifiedTsNs: int64(key)}
}

// writeUnstored leaves the handle with one more chunk and not flushed.
func writeUnstored(fh *FileHandle) {
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
}

// openLinkTestFile stores "/tmp" as the filer holds a flushed file and opens
// a clean handle on it, the way a create, write and fsync leave one.
func openLinkTestFile(t *testing.T) (*WFS, *hardLinkFiler, *FileHandle, uint64) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, fake)
	stored := fake.store(&filer_pb.Entry{
		Name:       "tmp",
		Chunks:     []*filer_pb.FileChunk{linkHandleChunk(1, 0)},
		Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 1, Mtime: 1, Ctime: 1},
	})
	inode := wfs.inodeToPath.Lookup("/tmp", 1, false, false, 42, true)
	wfs.mapPbIdFromFilerToLocal(stored)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, stored, stored.CommitTsNs, 0)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.RememberPath("/tmp")
	return wfs, fake, fh, inode
}

func appendAndFlush(t *testing.T, wfs *WFS, fh *FileHandle, key uint64) fuse.Status {
	t.Helper()
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(key, int64(len(e.Chunks))*100))
		e.Attributes.FileSize = uint64(len(e.Chunks)) * 100
	})
	fh.dirtyMetadata.Store(true)
	return wfs.doFlush(context.Background(), fh, 1000, 20, false, 0)
}

// queueClose closes fh the way a writeback mount does. Its flush starts once
// the handle is marked deleted, or a moment later, so callers that do not wait
// for it run first.
func queueClose(wfs *WFS, fh *FileHandle) {
	fh.asyncFlushPending.Store(true)
	wfs.pendingAsyncFlush = map[uint64]chan struct{}{}
	wfs.asyncFlushCh = make(chan *asyncFlushItem, 1)
	wfs.ReleaseHandle(fh.fh)
	markedDeleted := func() bool {
		lock := wfs.fhLockTable.AcquireLock("test", fh.fh, util.SharedLock)
		defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
		return fh.isDeleted
	}
	go func() {
		item := <-wfs.asyncFlushCh
		for deadline := time.Now().Add(200 * time.Millisecond); !markedDeleted() && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
		wfs.processAsyncFlushItem(item)
	}()
}

func linkInRoot(t *testing.T, wfs *WFS, inode uint64, name string) {
	t.Helper()
	in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
	if code := wfs.Link(make(chan struct{}), in, name, &fuse.EntryOut{}); code != fuse.OK {
		t.Fatalf("link %s: %v", name, code)
	}
}

func unlinkInRoot(t *testing.T, wfs *WFS, name string) {
	t.Helper()
	header := &fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
	if code := wfs.Unlink(make(chan struct{}), header, name); code != fuse.OK {
		t.Fatalf("unlink %s: %v", name, code)
	}
}

func wantStored(t *testing.T, fake *hardLinkFiler, name string, chunks int, links int32) {
	t.Helper()
	entry := fake.stored(name)
	if entry == nil {
		t.Fatalf("%s is gone", name)
	}
	if len(entry.Chunks) != chunks || entry.HardLinkCounter != links {
		t.Fatalf("%s holds %d chunks and %d links, want %d and %d", name, len(entry.Chunks), entry.HardLinkCounter, chunks, links)
	}
}

// A file still open from its creation gets a second name; writes through the
// open handle must reach both names.
func TestLinkKeepsOpenHandlePublishing(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after link: %v", code)
	}
	wantStored(t, fake, "tmp", 2, 2)
	wantStored(t, fake, "final", 2, 2)
}

// Another client removes the file's other name while the filer stores a flush. It
// answers with the count that is left, and the next flush does not bring the old
// one back.
func TestFlushKeepsTheLinkCountTheFilerAnswered(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flush func(t *testing.T, wfs *WFS, fh *FileHandle, key uint64)
	}{
		{"on close", func(t *testing.T, wfs *WFS, fh *FileHandle, key uint64) {
			if code := appendAndFlush(t, wfs, fh, key); code != fuse.OK {
				t.Fatalf("flush: %v", code)
			}
		}},
		{"periodic", func(t *testing.T, wfs *WFS, fh *FileHandle, key uint64) {
			fh.UpdateEntry(func(e *filer_pb.Entry) {
				e.Chunks = append(e.Chunks, linkHandleChunk(key, int64(len(e.Chunks))*100))
				e.Attributes.FileSize = uint64(len(e.Chunks)) * 100
			})
			fh.dirtyMetadata.Store(true)
			if err := wfs.flushFileMetadata(fh); err != nil {
				t.Fatalf("flush: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			fake.mu.Lock()
			fake.unlinkInCreate = "final"
			fake.mu.Unlock()
			tc.flush(t, wfs, fh, 2)
			wantStored(t, fake, "tmp", 2, 1)
			if links := fh.GetEntry().GetEntry().HardLinkCounter; links != 1 {
				t.Errorf("the open file shows %d links, want 1", links)
			}
			tc.flush(t, wfs, fh, 3)
			wantStored(t, fake, "tmp", 3, 1)
		})
	}
}

// A file created here and still open was never flushed, so the filer does not
// have it. The link has it stored first, instead of failing.
func TestLinkStoresAnOpenFileTheFilerDoesNotHaveYet(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, fake)
	fh, inode := openUnpublishedCreate(t, wfs, "/tmp", nil)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = []*filer_pb.FileChunk{linkHandleChunk(1, 0)}
		e.Attributes.FileSize, e.Attributes.Uid, e.Attributes.Gid = 100, 0, 0
	})
	linkInRoot(t, wfs, inode, "final")
	wantStored(t, fake, "tmp", 1, 2)
	wantStored(t, fake, "final", 1, 2)
	if a := fake.stored("tmp").Attributes; a.Uid != 0 || a.Gid != 0 {
		t.Fatalf("root's file went to %d:%d, who linked it", a.Uid, a.Gid)
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after link: %v", code)
	}
	wantStored(t, fake, "tmp", 2, 2)
	wantStored(t, fake, "final", 2, 2)
}

// A peer that replaces the file between its storing here and the link's read
// of it leaves the link nothing to name: the kernel's node is the file stored
// here, not the one at the name now.
func TestLinkOfAFileReplacedOnceStored(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, fake)
	fh, inode := openUnpublishedCreate(t, wfs, "/tmp", nil)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	peer := &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: inode + 1, FileMode: 0o644, Crtime: 2, Mtime: 2}}
	fake.onLookup(func(ctx context.Context, name string) {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		if stored := fake.resolve(name); name == "tmp" && stored.GetAttributes().GetInode() == inode {
			fake.store(peer)
		}
	})
	in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
	if code := wfs.Link(make(chan struct{}), in, "final", &fuse.EntryOut{}); code != fuse.Status(syscall.ESTALE) {
		t.Fatalf("link of a replaced file: %v, want ESTALE", code)
	}
	if fake.stored("final") != nil {
		t.Fatal("the link named the peer's file")
	}
	wantStored(t, fake, "tmp", 0, 0)
}

// peerLinkedFiler has a peer change the source name as the link's first
// update arrives. A filer refuses the file a second link id.
type peerLinkedFiler struct {
	*hardLinkFiler
	peer func(current *filer_pb.Entry) *filer_pb.Entry
}

func (s *peerLinkedFiler) UpdateEntry(ctx context.Context, r *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	s.mu.Lock()
	if peer := s.peer; peer != nil && len(r.Entry.HardLinkId) > 0 {
		s.peer = nil
		if stored := s.store(peer(s.resolve(r.Entry.Name))); len(stored.HardLinkId) > 0 {
			s.mu.Unlock()
			return nil, status.Error(codes.FailedPrecondition, filer_pb.ErrPreconditionFailed.Error())
		}
	}
	s.mu.Unlock()
	return s.hardLinkFiler.UpdateEntry(ctx, r)
}

// Between the link's read of a file it stored and the link's update of it, a
// peer may replace the file or change it. A replaced file leaves the link
// nothing to name; a changed one is linked as it is now.
func TestLinkOfAFileChangedOnceStored(t *testing.T) {
	for _, tc := range []struct {
		name     string
		peer     func(inode uint64, current *filer_pb.Entry) *filer_pb.Entry
		wantCode fuse.Status
		wantMode uint32
		links    int32
	}{
		{"replaced by a hard link", func(inode uint64, _ *filer_pb.Entry) *filer_pb.Entry {
			return &filer_pb.Entry{Name: "tmp", HardLinkId: filer.NewHardLinkId(), HardLinkCounter: 2,
				Attributes: &filer_pb.FuseAttributes{Inode: inode + 1, FileMode: 0o640, Crtime: 2, Mtime: 2}}
		}, fuse.Status(syscall.ESTALE), 0o640, 2},
		{"replaced by a file", func(inode uint64, _ *filer_pb.Entry) *filer_pb.Entry {
			return &filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: inode + 1, FileMode: 0o640, Crtime: 2, Mtime: 2}}
		}, fuse.Status(syscall.ESTALE), 0o640, 0},
		{"changed", func(_ uint64, current *filer_pb.Entry) *filer_pb.Entry {
			current.Attributes.FileMode = 0o640
			return current
		}, fuse.OK, 0o640, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.option.FilerMountRootPath = "/"
			fake := &peerLinkedFiler{hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}}
			startFakeFiler(t, wfs, fake)
			fh, inode := openUnpublishedCreate(t, wfs, "/tmp", nil)
			t.Cleanup(func() { fh.dirtyPages.Destroy() })
			fake.mu.Lock()
			fake.peer = func(current *filer_pb.Entry) *filer_pb.Entry { return tc.peer(inode, current) }
			fake.mu.Unlock()
			in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
			if code := wfs.Link(make(chan struct{}), in, "final", &fuse.EntryOut{}); code != tc.wantCode {
				t.Fatalf("link: %v, want %v", code, tc.wantCode)
			}
			wantStored(t, fake.hardLinkFiler, "tmp", 0, tc.links)
			if mode := fake.stored("tmp").Attributes.FileMode; mode != tc.wantMode {
				t.Fatalf("tmp has mode %o, want the peer's %o", mode, tc.wantMode)
			}
			if final := fake.stored("final"); (final != nil) != (tc.wantCode == fuse.OK) {
				t.Fatalf("final holds %v after a link that returned %v", final, tc.wantCode)
			}
		})
	}
}

// A peer that links a file stored here before the link reads it, and then
// changes it before the link's update, keeps its change.
func TestLinkOfAFileLinkedAndChangedOnceStored(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, fake)
	fh, inode := openUnpublishedCreate(t, wfs, "/tmp", nil)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fake.onLookup(func(ctx context.Context, name string) {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		stored := fake.resolve(name)
		if name != "tmp" || stored.GetAttributes().GetInode() != inode || len(stored.HardLinkId) > 0 {
			return
		}
		stored.HardLinkId, stored.HardLinkCounter = filer.NewHardLinkId(), 2
		fake.store(stored)
		fake.records["peer"] = &filer_pb.Entry{Name: "peer", HardLinkId: stored.HardLinkId}
		fake.beforeUpdate = func() {
			fake.beforeUpdate = nil
			blob := fake.blobs[string(stored.HardLinkId)]
			blob.Attributes.FileMode, blob.Attributes.Ctime = 0o640, blob.Attributes.Ctime+1
		}
	})
	in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
	if code := wfs.Link(make(chan struct{}), in, "final", &fuse.EntryOut{}); code != fuse.OK {
		t.Fatalf("link: %v", code)
	}
	for _, name := range []string{"tmp", "peer", "final"} {
		wantStored(t, fake, name, 0, 3)
		if mode := fake.stored(name).Attributes.FileMode; mode != 0o640 {
			t.Fatalf("%s has mode %o, want the peer's 0640", name, mode)
		}
	}
}

// answerLostFiler stores the link's first update of its source that it does
// not refuse and loses the answer, so the retried send finds the update
// already there. afterLoss, when set, runs under the lock once it is lost.
type answerLostFiler struct {
	*hardLinkFiler
	lost      bool
	afterLoss func()
}

func (s *answerLostFiler) UpdateEntry(ctx context.Context, r *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	resp, err := s.hardLinkFiler.UpdateEntry(ctx, r)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil && !s.lost && len(r.Entry.HardLinkId) > 0 {
		s.lost = true
		if s.afterLoss != nil {
			s.afterLoss()
		}
		return nil, status.Error(codes.Unavailable, "connection reset")
	}
	return resp, err
}

// A link of a file stored here whose source update was stored but not
// answered counts the new name once, whichever send it was, and keeps a
// peer's change of the file.
func TestLinkWhoseSourceUpdateAnswerWasLost(t *testing.T) {
	chmod := func(entry *filer_pb.Entry) {
		entry.Attributes.FileMode, entry.Attributes.Ctime = 0o640, entry.Attributes.Ctime+1
	}
	for _, tc := range []struct {
		name  string
		peer  func(fake *answerLostFiler, inode uint64)
		mode  uint32
		names []string
	}{
		{"first send", func(*answerLostFiler, uint64) {}, 0o644, []string{"tmp", "final"}},
		{"first send, then a peer's chmod", func(fake *answerLostFiler, _ uint64) {
			fake.afterLoss = func() { chmod(fake.blobs[string(fake.records["tmp"].HardLinkId)]) }
		}, 0o640, []string{"tmp", "final"}},
		{"send after a peer's chmod", func(fake *answerLostFiler, _ uint64) {
			fake.beforeUpdate = func() { fake.beforeUpdate = nil; chmod(fake.records["tmp"]) }
		}, 0o640, []string{"tmp", "final"}},
		{"send after a peer's link and chmod", func(fake *answerLostFiler, _ uint64) {
			stored := fake.resolve("tmp")
			stored.HardLinkId, stored.HardLinkCounter = filer.NewHardLinkId(), 2
			fake.store(stored)
			fake.records["peer"] = &filer_pb.Entry{Name: "peer", HardLinkId: stored.HardLinkId}
			fake.beforeUpdate = func() { fake.beforeUpdate = nil; chmod(fake.blobs[string(stored.HardLinkId)]) }
		}, 0o640, []string{"tmp", "peer", "final"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.option.FilerMountRootPath = "/"
			fake := &answerLostFiler{hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}}
			startFakeFiler(t, wfs, fake)
			fh, inode := openUnpublishedCreate(t, wfs, "/tmp", nil)
			t.Cleanup(func() { fh.dirtyPages.Destroy() })
			var once sync.Once
			fake.onLookup(func(ctx context.Context, name string) {
				fake.mu.Lock()
				defer fake.mu.Unlock()
				if name == "tmp" && fake.resolve(name).GetAttributes().GetInode() == inode {
					once.Do(func() { tc.peer(fake, inode) })
				}
			})
			in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
			out := &fuse.EntryOut{}
			if code := wfs.Link(make(chan struct{}), in, "final", out); code != fuse.OK {
				t.Fatalf("link: %v", code)
			}
			if !fake.lost {
				t.Fatal("no update answer was lost")
			}
			links := int32(len(tc.names))
			for _, name := range tc.names {
				wantStored(t, fake.hardLinkFiler, name, 0, links)
				if mode := fake.stored(name).Attributes.FileMode; mode != tc.mode {
					t.Fatalf("%s has mode %o, want %o", name, mode, tc.mode)
				}
			}
			if out.Nlink != uint32(links) {
				t.Fatalf("link reported %d links, want %d", out.Nlink, links)
			}
		})
	}
}

// A link whose first update of its source was stored under the link id it
// made up, and not answered, and whose new name is then taken, leaves the file
// shared with the name a peer linked under that id meanwhile.
func TestFailedLinkKeepsAPeerLinkOfItsLostUpdate(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &answerLostFiler{hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}}
	startFakeFiler(t, wfs, fake)
	fh, inode := openUnpublishedCreate(t, wfs, "/tmp", nil)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fake.afterLoss = func() {
		id := fake.records["tmp"].HardLinkId
		fake.records["peer"] = &filer_pb.Entry{Name: "peer", HardLinkId: id}
		blob := fake.blobs[string(id)]
		blob.HardLinkCounter++
		blob.Attributes.Ctime++
		fake.beforeCreate = func() {
			fake.store(&filer_pb.Entry{Name: "final", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644}})
		}
	}
	in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
	if code := wfs.Link(make(chan struct{}), in, "final", &fuse.EntryOut{}); code != fuse.Status(syscall.EEXIST) {
		t.Fatalf("link: %v, want EEXIST", code)
	}
	if !fake.lost {
		t.Fatal("no update answer was lost")
	}
	for _, name := range []string{"tmp", "peer"} {
		wantStored(t, fake.hardLinkFiler, name, 0, 2)
	}
	if !bytes.Equal(fake.records["tmp"].HardLinkId, fake.records["peer"].HardLinkId) {
		t.Fatal("tmp no longer shares the file with peer")
	}
}

// On a writeback mount the close of a new file leaves its flush to the last
// release, which may come while a link stores the file. When the link cannot,
// the release still queues that flush: the close has returned success. That
// holds also for a close whose mark the link's flush took away. Without
// writeback the close had its own flush, and nothing is left to do. A file
// still open and never closed is left with no flush queued.
func TestLinkLeavesAClosedFileItsQueuedFlush(t *testing.T) {
	for _, tc := range []struct {
		what                           string
		writeback, closed, taken, open bool
	}{
		{"stored", true, true, false, false},
		{"name taken", true, true, true, false},
		{"name taken, closed as the flush starts", true, false, true, false},
		{"name taken, no writeback", false, false, true, false},
		{"name taken, still open", true, false, true, true},
	} {
		t.Run(tc.what, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.option.FilerMountRootPath, wfs.option.WritebackCache = "/", tc.writeback
			fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
			startFakeFiler(t, wfs, fake)
			fh, inode := openUnpublishedCreate(t, wfs, "/tmp", nil)
			fh.UpdateEntry(func(e *filer_pb.Entry) {
				e.Chunks = []*filer_pb.FileChunk{linkHandleChunk(1, 0)}
				e.Attributes.FileSize = 100
			})
			fh.asyncFlushPending.Store(tc.closed)
			wfs.pendingAsyncFlush = map[uint64]chan struct{}{}
			wfs.asyncFlushCh = make(chan *asyncFlushItem, 1)
			opens := func() int64 {
				wfs.fhMap.RLock()
				defer wfs.fhMap.RUnlock()
				return fh.counter
			}
			fake.beforeCreate = func() {
				if !tc.open {
					if tc.writeback && !tc.closed {
						fh.asyncFlushPending.Store(true)
					}
					before := opens()
					go wfs.ReleaseHandle(fh.fh)
					for opens() == before {
						time.Sleep(time.Millisecond)
					}
				}
				if tc.taken {
					fake.store(&filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, Crtime: 9}})
				}
			}
			in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
			code := wfs.Link(make(chan struct{}), in, "final", &fuse.EntryOut{})
			if (code != fuse.OK) != tc.taken {
				t.Fatalf("link: %v", code)
			}
			if tc.open {
				if _, open := wfs.fhMap.FindFileHandle(inode); !open || fh.asyncFlushPending.Load() {
					t.Fatalf("open %v, close flush deferred %v: want the handle open with no close flush", open, fh.asyncFlushPending.Load())
				}
				return
			}
			if !tc.taken || !tc.writeback {
				if _, open := wfs.fhMap.FindFileHandle(inode); open || len(wfs.asyncFlushCh) != 0 {
					t.Fatalf("the file is still open: %v, %d flushes queued", open, len(wfs.asyncFlushCh))
				}
				if !tc.taken {
					wantStored(t, fake, "tmp", 1, 2)
				}
				return
			}
			select {
			case item := <-wfs.asyncFlushCh:
				if item.fh != fh || !fh.dirtyMetadata.Load() {
					t.Fatalf("queued handle %d, dirty %v, want %d with its writes", item.fh.fh, item.fh.dirtyMetadata.Load(), fh.fh)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the flush the close was promised is not queued")
			}
		})
	}
}

// An fsync that fails leaves a close that deferred its flush the mark that
// queues it, whether the close came before the fsync or while it ran. With no
// such close it leaves no mark.
func TestFailedFsyncKeepsAQueuedCloseFlush(t *testing.T) {
	for _, tc := range []struct {
		what           string
		before, during bool
	}{
		{"closed before", true, false},
		{"closed during", false, true},
		{"not closed", false, false},
	} {
		t.Run(tc.what, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.option.FilerMountRootPath, wfs.option.WritebackCache = "/", true
			fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
			startFakeFiler(t, wfs, fake)
			fh, _ := openUnpublishedCreate(t, wfs, "/tmp", nil)
			t.Cleanup(func() { fh.dirtyPages.Destroy() })
			fh.asyncFlushPending.Store(tc.before)
			fake.beforeCreate = func() {
				if tc.during {
					fh.asyncFlushPending.Store(true)
				}
				fake.store(&filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, Crtime: 9}})
			}
			if code := wfs.Fsync(make(chan struct{}), &fuse.FsyncIn{Fh: uint64(fh.fh)}); code == fuse.OK {
				t.Fatal("fsync stored over another file")
			}
			if queued := fh.asyncFlushPending.Load(); queued != (tc.before || tc.during) {
				t.Fatalf("close flush deferred %v after the failed fsync", queued)
			}
		})
	}
}

// Another mount created a file at the name before this one was flushed. The
// link fails, and does not take the other file for this one.
func TestLinkOfAnOpenFileWhoseNameIsTaken(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, fake)
	fh, inode := openUnpublishedCreate(t, wfs, "/tmp", nil)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fake.store(&filer_pb.Entry{Name: "tmp", Chunks: []*filer_pb.FileChunk{linkHandleChunk(7, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, FileSize: 100, Crtime: 9}})
	in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
	if code := wfs.Link(make(chan struct{}), in, "final", &fuse.EntryOut{}); code == fuse.OK {
		t.Fatal("the link of a file that could not be stored succeeded")
	}
	if fake.stored("final") != nil {
		t.Fatal("the other file was linked")
	}
	wantStored(t, fake, "tmp", 1, 0)
}

// The kernel takes the size in the reply to a link as the file's. With writes
// or a truncate not flushed yet only the open handle knows it: the stored size
// had the next append overwrite the writes before it. The count and the ctime
// are the link's, also when another mount's change keeps the handle from
// taking them, and so are the mode and the owner unless they changed here.
func TestLinkReplyHasTheSizeOfTheOpenHandle(t *testing.T) {
	appended := func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize, e.Attributes.Mtime = 200, 5
	}
	private := func(e *filer_pb.Entry) {
		e.Attributes.FileMode, e.Attributes.Uid, e.Attributes.Gid = 0o400, 3000, 30
	}
	type owned struct{ mode, uid, gid uint32 }
	for _, tc := range []struct {
		what         string
		change, peer func(*filer_pb.Entry)
		size, mtime  uint64
		owned        owned
		pending      uint32
	}{
		{"nothing pending", nil, nil, 100, 1, owned{0o600, 1000, 20}, 0},
		{"a write pending", appended, nil, 200, 5, owned{0o600, 1000, 20}, 0},
		{"a truncate pending", func(e *filer_pb.Entry) {
			e.Chunks = nil
			e.Attributes.FileSize, e.Attributes.Mtime = 50, 5
		}, nil, 50, 5, owned{0o600, 1000, 20}, 0},
		{"a write pending, and one of another mount", appended, func(e *filer_pb.Entry) {
			e.Chunks = append(e.Chunks, linkHandleChunk(7, 200))
			e.Attributes.FileSize, e.Attributes.Mtime = 300, 7
		}, 200, 5, owned{0o600, 1000, 20}, 0},
		{"a chmod and chown of another mount", nil, private, 100, 1, owned{0o400, 3000, 30}, 0},
		{"a write pending, a chmod and chown of another mount", appended, private, 200, 5, owned{0o400, 3000, 30}, 0},
		{"a chmod pending, a chmod and chown of another mount", func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o640 }, private, 100, 1, owned{0o640, 3000, 30}, 0},
		{"a chown pending, a chmod and chown of another mount", func(e *filer_pb.Entry) { e.Attributes.Uid, e.Attributes.Gid = 1001, 21 }, private, 100, 1, owned{0o400, 1001, 21}, 0},
		{"a chmod back pending, a chmod and chown of another mount", func(*filer_pb.Entry) {}, private, 100, 1, owned{0o600, 3000, 30}, fuse.FATTR_MODE},
		{"a chown back pending, a chmod and chown of another mount", func(*filer_pb.Entry) {}, private, 100, 1, owned{0o400, 1000, 20}, fuse.FATTR_UID | fuse.FATTR_GID},
	} {
		t.Run(tc.what, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			if tc.change != nil {
				fh.UpdateEntry(tc.change)
				fh.dirtyMetadata.Store(true)
				fh.pendingAttrs = tc.pending
			}
			if tc.peer != nil {
				entry := fake.stored("tmp")
				tc.peer(entry)
				fake.store(entry)
			}
			out := &fuse.EntryOut{}
			in := &fuse.LinkIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Oldnodeid: inode}
			if code := wfs.Link(make(chan struct{}), in, "final", out); code != fuse.OK {
				t.Fatalf("link: %v", code)
			}
			linked := fake.stored("final").Attributes
			if out.NodeId != inode || out.Attr.Size != tc.size || out.Attr.Mtime != tc.mtime || out.Attr.Nlink != 2 ||
				out.Attr.Ctime != uint64(linked.Ctime) || out.Attr.Ctimensec != uint32(linked.CtimeNs) {
				t.Fatalf("the reply has %+v, want size %d, mtime %d, 2 links and ctime %d.%09d", out.Attr, tc.size, tc.mtime, linked.Ctime, linked.CtimeNs)
			}
			if got := (owned{out.Attr.Mode, out.Attr.Uid, out.Attr.Gid}); got != (owned{syscall.S_IFREG | tc.owned.mode, tc.owned.uid, tc.owned.gid}) {
				t.Fatalf("the reply has mode, uid and gid %o, want %o", got, tc.owned)
			}
		})
	}
}

// The temp-file publish pattern: write tmp, link it to its final name, unlink
// tmp, keep appending through the handle. Every fsync must reach the filer
// under the surviving name, and the removed name must stay removed.
func TestUnlinkedAliasKeepsOpenHandlePublishing(t *testing.T) {
	for _, dirty := range []bool{false, true} {
		t.Run(map[bool]string{false: "clean", true: "dirty"}[dirty], func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			if dirty {
				fh.UpdateEntry(func(e *filer_pb.Entry) {
					e.Chunks = append(e.Chunks, linkHandleChunk(9, 100))
					e.Attributes.FileSize = 200
				})
				fh.dirtyMetadata.Store(true)
			}
			unlinkInRoot(t, wfs, "tmp")
			if fh.isDeleted {
				t.Fatal("the handle of a file that still has a name is marked deleted")
			}
			unlinked := fake.stored("final").Attributes
			if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
				t.Fatalf("flush after unlinking the alias: %v", code)
			}
			chunks := 2
			if dirty {
				chunks = 3
			}
			wantStored(t, fake, "final", chunks, 1)
			if got := fake.stored("final").Attributes; got.Ctime != unlinked.Ctime || got.CtimeNs != unlinked.CtimeNs {
				t.Fatalf("the flush moved the ctime from the unlink's %d.%09d back to %d.%09d", unlinked.Ctime, unlinked.CtimeNs, got.Ctime, got.CtimeNs)
			}
			if fake.stored("tmp") != nil {
				t.Fatal("the flush recreated the unlinked name")
			}
		})
	}
}

// The read of the surviving entry right after the delete can fail; the next
// flush has to read it again rather than publish over the stale base forever.
func TestUnlinkedAliasRereadsLostEntryAtFlush(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	failSurvivorReads(fake, true)
	unlinkInRoot(t, wfs, "tmp")
	failSurvivorReads(fake, false)
	if fh.linkRefresh == nil {
		t.Fatal("a failed read of the surviving entry was not left for the next flush")
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after the lost read: %v", code)
	}
	wantStored(t, fake, "final", 2, 1)
	if fh.linkRefresh != nil {
		t.Fatal("the pending read survived a successful flush")
	}
}

// A flush that resolved the alias before the unlink removed it reaches the
// surviving name, and still reads it again when the unlink could not.
func TestFlushResolvedBeforeAliasUnlinkReachesSurvivor(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	failSurvivorReads(fake, true)
	unlinkInRoot(t, wfs, "tmp")
	failSurvivorReads(fake, false)
	lock := wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
	err := wfs.adoptStoredLink(context.Background(), fh, "/tmp", fh.linkRefresh)
	wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	if err != nil || fh.linkRefresh == nil {
		t.Fatalf("reading the removed name dropped the pending read: %v", err)
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
	if err := wfs.flushMetadataToFiler(context.Background(), fh, "/", "tmp", 1000, 20, nil); err != nil {
		t.Fatalf("flush resolved before the unlink: %v", err)
	}
	wantStored(t, fake, "final", 2, 1)
	if fake.stored("tmp") != nil || fh.linkRefresh != nil {
		t.Fatal("the flush recreated the unlinked name or left the read pending")
	}
}

// A flush that picked the alias and waits for its publication lock while the
// alias is unlinked publishes through the surviving name.
func TestFlushWaitingThroughAliasUnlinkReachesSurvivor(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
	table := wfs.metadataPublicationTable()
	held := table.AcquireLock("test", "/tmp", util.SharedLock)
	done := make(chan error, 1)
	go func() { done <- wfs.flushMetadataToFiler(context.Background(), fh, "/", "tmp", 1000, 20, nil) }()
	waitForPublicationWaiter(t, table, "/tmp")
	unlinkInRoot(t, wfs, "tmp")
	table.ReleaseLock("/tmp", held)
	if err := <-done; err != nil {
		t.Fatalf("flush that waited through the unlink: %v", err)
	}
	wantStored(t, fake, "final", 2, 1)
	if fake.stored("tmp") != nil {
		t.Fatal("the flush recreated the unlinked name")
	}
}

// A flush whose name is unlinked during every lock wait gives up with a
// retryable error instead of publishing to a name it has not checked.
func TestFlushWhoseNameKeepsChangingRetries(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	for _, name := range []string{"a", "b", "c", "final"} {
		linkInRoot(t, wfs, inode, name)
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
	table := wfs.metadataPublicationTable()
	current := util.FullPath("/tmp")
	held := table.AcquireLock("test", current, util.SharedLock)
	done := make(chan error, 1)
	go func() { done <- wfs.flushMetadataToFiler(context.Background(), fh, "/", "tmp", 1000, 20, nil) }()
	var removed []string
	for i := 0; i < 4; i++ {
		waitForPublicationWaiter(t, table, current)
		_, name := current.DirAndName()
		unlinkInRoot(t, wfs, name)
		removed = append(removed, name)
		next := fh.FullPath()
		nextHeld := table.AcquireLock("test", next, util.SharedLock)
		table.ReleaseLock(current, held)
		current, held = next, nextHeld
	}
	err := <-done
	table.ReleaseLock(current, held)
	if current != "/final" {
		t.Fatalf("the surviving name is %s, want /final", current)
	}
	if err == nil || !isRetryableFilerError(err) {
		t.Fatalf("flush whose name changed during every lock wait: %v, want a retryable error", err)
	}
	if err := wfs.flushMetadataToFiler(context.Background(), fh, "/", "tmp", 1000, 20, nil); err != nil {
		t.Fatalf("retried flush: %v", err)
	}
	wantStored(t, fake, "final", 2, 1)
	for _, name := range removed {
		if fake.stored(name) != nil {
			t.Fatalf("the flush recreated the unlinked name %s", name)
		}
	}
}

// waitForPublicationWaiter returns once a writer is queued behind the shared
// publication lock the test holds on path.
func waitForPublicationWaiter(t *testing.T, table *util.LockTable[util.FullPath], path util.FullPath) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		probe, free := table.TryAcquireLock("probe", path, util.SharedLock)
		if !free {
			return
		}
		table.ReleaseLock(path, probe)
		if time.Now().After(deadline) {
			t.Fatalf("the flush never waited for the publication lock on %s", path)
		}
	}
}

// A close that waits for the handle while one of the file's two names is
// unlinked runs right after the filer's answer. The other name keeps the
// content, so the close must store it there rather than be skipped.
func TestCloseDuringAliasUnlinkPublishes(t *testing.T) {
	for name, kept := range map[string]string{"tmp": "final", "final": "tmp"} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			linkInRoot(t, wfs, inode, "final")
			fake.deleteEntered, fake.deleteRelease = make(chan struct{}), make(chan struct{})
			fh.UpdateEntry(func(e *filer_pb.Entry) {
				e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
				e.Attributes.FileSize = 200
			})
			fh.dirtyMetadata.Store(true)
			unlinked := make(chan struct{})
			go func() {
				defer close(unlinked)
				unlinkInRoot(t, wfs, name)
			}()
			<-fake.deleteEntered
			closed := make(chan fuse.Status, 1)
			go func() { closed <- wfs.doFlush(context.Background(), fh, 1000, 20, false, 0) }()
			waitAttributeReadFrame(t, "doFlush", "AcquireLock")
			close(fake.deleteRelease)
			<-unlinked
			if code := <-closed; code != fuse.OK {
				t.Fatalf("close during the unlink: %v", code)
			}
			wantStored(t, fake, kept, 2, 1)
			if fake.stored(name) != nil {
				t.Fatal("the close recreated the unlinked name")
			}
		})
	}
}

// renameNewOver creates another file, /new, and renames it over name.
func renameNewOver(t *testing.T, wfs *WFS, fake *hardLinkFiler, name string) {
	t.Helper()
	fake.mu.Lock()
	created := fake.store(&filer_pb.Entry{
		Name:       "new",
		Chunks:     []*filer_pb.FileChunk{linkHandleChunk(50, 0)},
		Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 5, Mtime: 5, Ctime: 5},
	})
	fake.mu.Unlock()
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", created), created.CommitTsNs); err != nil {
		t.Fatalf("cache /new: %v", err)
	}
	wfs.inodeToPath.Lookup("/new", 5, false, false, 77, true)
	if code := renameFile(wfs, 1, 1, "new", name); code != fuse.OK {
		t.Fatalf("rename new over %s: %v", name, code)
	}
}

// A rename here puts another file over one of two names of an open file. The
// file lives on under the other one, with what is written through the handle
// before the rename and after it. The mount shows the link count left at once.
func TestRenameOverAliasKeepsOpenHandlePublishing(t *testing.T) {
	for name, kept := range map[string]string{"tmp": "final", "final": "tmp"} {
		for _, state := range []string{"clean", "dirty", "flushed", "flushed, the filer behind"} {
			t.Run(name+"/"+state, func(t *testing.T) {
				wfs, fake, fh, inode := openLinkTestFile(t)
				if strings.HasSuffix(state, "behind") {
					fake.position = 1
				}
				wfs.readAuth = newReadAuth(wfs)
				wfs.inodeToPath.MarkChildrenCached("/")
				if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fh.GetEntry().GetEntry()), 0); err != nil {
					t.Fatalf("cache /tmp: %v", err)
				}
				linkInRoot(t, wfs, inode, "final")
				chunks := 2
				if state != "clean" {
					fh.UpdateEntry(func(e *filer_pb.Entry) {
						e.Chunks = append(e.Chunks, linkHandleChunk(9, 100))
						e.Attributes.FileSize = 200
					})
					fh.dirtyMetadata.Store(true)
					chunks = 3
				}
				if strings.HasPrefix(state, "flushed") {
					if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
						t.Fatalf("flush before the rename: %v", code)
					}
				}
				renameNewOver(t, wfs, fake, name)
				if fh.isDeleted {
					t.Fatal("the handle of a file that still has a name is marked deleted")
				}
				if got := fh.FullPath(); got != util.FullPath("/"+kept) {
					t.Fatalf("the handle is at %s, want /%s", got, kept)
				}
				if saved := fh.lastKnownPath(); saved != util.FullPath("/"+kept) {
					t.Fatalf("without the table the handle would publish to %s, want /%s", saved, kept)
				}
				if got := wfs.readAuth.paths[linkHandleChunk(1, 0).GetFileIdString()]; got != util.FullPath("/"+kept) {
					t.Fatalf("read tokens of the open file are asked for under %q, want /%s", got, kept)
				}
				if links, cached := fh.GetEntry().GetEntry().HardLinkCounter, cachedLink(t, wfs, util.FullPath("/"+kept)).HardLinkCounter; links != 1 || cached != 1 {
					t.Fatalf("the open file shows %d links, the cached entry %d, want 1", links, cached)
				}
				if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
					t.Fatalf("flush after the rename: %v", code)
				}
				wantStored(t, fake, kept, chunks, 1)
				if taker := fake.stored(name); len(taker.HardLinkId) > 0 || len(taker.Chunks) != 1 || taker.Chunks[0].Fid.FileKey != 50 {
					t.Fatalf("the flush changed the file renamed over %s: %v", name, taker)
				}
			})
		}
	}
}

// Another client put a file over a third name of the file just before a rename
// here takes one, and its event is still to come. The count read after the
// rename is without both names: the event does not take the third off again.
func TestRenameOverAliasCountsAPeersOnce(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.inodeToPath.MarkChildrenCached("/")
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fh.GetEntry().GetEntry()), 0); err != nil {
		t.Fatalf("cache /tmp: %v", err)
	}
	for _, name := range []string{"third", "final", "fourth"} {
		linkInRoot(t, wfs, inode, name)
	}
	fake.mu.Lock()
	fake.stamp++
	fake.position = fake.stamp // before what follows
	taker := fake.store(&filer_pb.Entry{Name: "third", Chunks: []*filer_pb.FileChunk{linkHandleChunk(60, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: 78, FileMode: 0o600, FileSize: 100}})
	event := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp, EventNotification: &filer_pb.EventNotification{
		OldEntry: &filer_pb.Entry{Name: "other"}, NewEntry: taker, NewParentPath: "/"}}
	fake.mu.Unlock()

	renameNewOver(t, wfs, fake, "tmp")
	deliverPeerDelete(t, wfs, event)
	if links := cachedLink(t, wfs, "/final").HardLinkCounter; links != 2 {
		t.Errorf("/final has %d links here, want 2", links)
	}
	if got := cachedLink(t, wfs, "/third"); len(got.HardLinkId) > 0 || got.Attr.Inode != 78 {
		t.Errorf("/third is not the other client's file here: %v", got)
	}
}

// The new file at the name a rename here took changes before the names left are
// read again. What another client wrote to those before that, with the event
// still to come, is not in what is read: they are stored at the rename.
func TestRenameOverAliasHearsAWriteBeforeTheNextChange(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.inodeToPath.MarkChildrenCached("/")
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fh.GetEntry().GetEntry()), 0); err != nil {
		t.Fatalf("cache /tmp: %v", err)
	}
	linkInRoot(t, wfs, inode, "final")
	fake.position = 1
	var write *filer_pb.SubscribeMetadataResponse
	fake.afterRename = func() {
		for {
			if entry, _, err := wfs.metaCache.FindEntry(context.Background(), "/tmp"); err == nil && entry != nil && entry.Attr.Inode == 77 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		fake.mu.Lock()
		file, taker, renamed := fake.resolve("final"), fake.resolve("tmp"), fake.stamp
		fake.mu.Unlock()
		file.Chunks, file.Attributes.FileSize = append(file.Chunks, linkHandleChunk(9, 100)), 200
		write = &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: renamed + 1, EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: "final"}, NewEntry: file, NewParentPath: "/"}}
		change := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: renamed + 2, EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: "tmp"}, NewEntry: taker, NewParentPath: "/"}}
		if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), change, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			t.Errorf("change the new file: %v", err)
		}
	}
	renameNewOver(t, wfs, fake, "tmp")
	deliverPeerDelete(t, wfs, write)
	if size := cachedLink(t, wfs, "/final").Attr.FileSize; size != 200 {
		t.Errorf("/final has %d bytes here, want 200", size)
	}
}

// Renamed over or unlinked here, a file without another name is gone for its
// open handle. One with a name this mount does not know lives on: a flush does
// not acknowledge what is stored nowhere, and stores it once the name is looked
// up.
func TestRemovedOnlyNameStopsTheHandle(t *testing.T) {
	for name, prepare := range map[string]func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle){
		"plain file": func(_ *testing.T, _ *WFS, fake *hardLinkFiler, _ *FileHandle) {
			fake.failKvGets = true // it has no record to ask for
		},
		"other name unknown": func(t *testing.T, wfs *WFS, _ *hardLinkFiler, fh *FileHandle) {
			linkInRoot(t, wfs, fh.inode, "final")
			wfs.inodeToPath.RemovePath("/final", nil)
		},
		"other name gone": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle) {
			linkInRoot(t, wfs, fh.inode, "final")
			peerUnlink(t, wfs, fake, "final")
		},
		"linked by a peer, no event yet": func(_ *testing.T, _ *WFS, fake *hardLinkFiler, _ *FileHandle) {
			linkByPeer(fake, "tmp", "final")
		},
		"linked again by a peer, the cache has the count before": func(t *testing.T, wfs *WFS, fake *hardLinkFiler, fh *FileHandle) {
			linkInRoot(t, wfs, fh.inode, "final")
			unlinkInRoot(t, wfs, "final")
			wfs.inodeToPath.MarkChildrenCached("/")
			cacheStored(t, wfs, fake, "tmp")
			linkByPeer(fake, "tmp", "final")
		},
	} {
		for op, remove := range map[string]func(t *testing.T, wfs *WFS, fake *hardLinkFiler){
			"rename over": func(t *testing.T, wfs *WFS, fake *hardLinkFiler) { renameNewOver(t, wfs, fake, "tmp") },
			"unlink":      func(t *testing.T, wfs *WFS, _ *hardLinkFiler) { unlinkInRoot(t, wfs, "tmp") },
		} {
			t.Run(name+"/"+op, func(t *testing.T) {
				wfs, fake, fh, inode := openLinkTestFile(t)
				prepare(t, wfs, fake, fh)
				remove(t, wfs, fake)
				lives := fake.stored("final") != nil
				want := map[bool]fuse.Status{false: fuse.OK, true: fuse.EIO}[lives]
				if code := appendAndFlush(t, wfs, fh, 3); code != want || fh.isDeleted == lives {
					t.Fatalf("flush after the name is gone: %v, want %v; marked deleted %v", code, want, fh.isDeleted)
				}
				if op == "rename over" {
					wantStored(t, fake, "tmp", 1, 0)
				} else if fake.stored("tmp") != nil {
					t.Fatal("the flush recreated the unlinked name")
				}
				if !lives {
					return
				}
				wantStored(t, fake, "final", 1, 1)
				wfs.inodeToPath.InvalidateChildrenCache("/")
				if got := lookupInRoot(t, wfs, "final"); got != inode {
					t.Fatalf("/final is inode %d, want the open file's %d", got, inode)
				}
				if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
					t.Fatalf("flush once /final is known: %v", code)
				}
				wantStored(t, fake, "final", 2, 1)
			})
		}
	}
}

// Another mount makes the file's first link just before the only name known here
// goes. The event of that link then names the open file.
func TestEventNamesAFileLinkedJustBeforeItsNameWent(t *testing.T) {
	for op, remove := range map[string]func(t *testing.T, wfs *WFS, fake *hardLinkFiler){
		"rename over": func(t *testing.T, wfs *WFS, fake *hardLinkFiler) { renameNewOver(t, wfs, fake, "tmp") },
		"unlink":      func(t *testing.T, wfs *WFS, _ *hardLinkFiler) { unlinkInRoot(t, wfs, "tmp") },
	} {
		t.Run(op, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			events := linkByPeer(fake, "tmp", "final")
			remove(t, wfs, fake)
			if code := appendAndFlush(t, wfs, fh, 3); code != fuse.EIO {
				t.Fatalf("flush before the events: %v, want %v", code, fuse.EIO)
			}
			for _, event := range events {
				applyPeerEvent(t, wfs, event)
			}
			wantInodeAt(t, wfs, "/final", inode)
			if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
				t.Fatalf("flush after the events: %v", code)
			}
			wantStored(t, fake, "final", 2, 1)
		})
	}
}

// Another mount put a different file over one of the other names before the
// unlink here, and its event has not arrived. That name holds the other file
// now: the handle passes it by and goes on under a name it still has.
func TestUnlinkPassesAnOtherNameAPeerReplaced(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	linkInRoot(t, wfs, inode, "third")
	peerDelete(t, fake, "final")
	fake.mu.Lock()
	fake.store(&filer_pb.Entry{
		Name:       "final",
		Chunks:     []*filer_pb.FileChunk{linkHandleChunk(60, 0)},
		Attributes: &filer_pb.FuseAttributes{Inode: 88, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 5, Mtime: 5, Ctime: 5},
	})
	fake.mu.Unlock()

	unlinkInRoot(t, wfs, "tmp")
	if fh.isDeleted || fh.FullPath() != "/third" {
		t.Fatalf("handle at %s, deleted %v, want it at /third", fh.FullPath(), fh.isDeleted)
	}
	if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK {
		t.Fatalf("flush: %v", code)
	}
	wantStored(t, fake, "final", 1, 0)
	wantStored(t, fake, "third", 2, 1)
}

// Another mount took the other name before this one goes here, and its event
// has not arrived. A removed file is gone for its open handle: the filer's
// count says so at once after an unlink, after a rename the event does. A
// renamed one is not, and no flush of it may be skipped: it fails until the
// event brings the name.
func TestRemovedNameWhoseOtherNameAPeerTook(t *testing.T) {
	for _, renamed := range []bool{false, true} {
		for op, remove := range map[string]func(t *testing.T, wfs *WFS, fake *hardLinkFiler){
			"rename over": func(t *testing.T, wfs *WFS, fake *hardLinkFiler) { renameNewOver(t, wfs, fake, "tmp") },
			"unlink":      func(t *testing.T, wfs *WFS, _ *hardLinkFiler) { unlinkInRoot(t, wfs, "tmp") },
			// The count in the filer's answer is then that of another file.
			"unlink of another link's last name": func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
				fake.mu.Lock()
				fake.store(&filer_pb.Entry{Name: "tmp", HardLinkId: []byte("another"), HardLinkCounter: 1,
					Attributes: &filer_pb.FuseAttributes{Inode: 60, FileMode: 0o600, Uid: 2000, Gid: 20, Crtime: 3, Mtime: 3, Ctime: 3}})
				fake.mu.Unlock()
				unlinkInRoot(t, wfs, "tmp")
			},
		} {
			t.Run(fmt.Sprintf("%s, renamed %v", op, renamed), func(t *testing.T) {
				wfs, fake, fh, inode := openLinkTestFile(t)
				wfs.inodeToPath.MarkChildrenCached("/")
				if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fh.GetEntry().GetEntry()), 0); err != nil {
					t.Fatalf("cache /tmp: %v", err)
				}
				linkInRoot(t, wfs, inode, "final")
				var event *filer_pb.SubscribeMetadataResponse
				if renamed {
					fake.mu.Lock()
					moved := fake.resolve("final")
					old := &filer_pb.Entry{Name: "final", HardLinkId: moved.HardLinkId, Attributes: moved.Attributes}
					moved.Name = "moved"
					moved = fake.store(moved)
					delete(fake.records, "final")
					event = &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: fake.stamp, EventNotification: &filer_pb.EventNotification{OldEntry: old, NewEntry: moved, NewParentPath: "/"}}
					fake.mu.Unlock()
				} else {
					event = peerDelete(t, fake, "final")
				}
				remove(t, wfs, fake)

				atOnce := !renamed && op == "unlink"
				if code := appendAndFlush(t, wfs, fh, 3); fh.isDeleted != atOnce || (code == fuse.OK) != atOnce {
					t.Fatalf("before the event: deleted %v, flush %v", fh.isDeleted, code)
				}
				deliverPeerDelete(t, wfs, event)
				if code := wfs.doFlush(context.Background(), fh, 1000, 20, false, metadataFlushTimeout); fh.isDeleted == renamed || code != fuse.OK {
					t.Fatalf("after the event: deleted %v, flush %v", fh.isDeleted, code)
				}
				if renamed {
					wantStored(t, fake, "moved", 2, 1)
				} else if fake.stored("final") != nil {
					t.Fatal("the flush recreated the removed name")
				}
				if op == "rename over" {
					wantStored(t, fake, "tmp", 1, 0)
				} else if fake.stored("tmp") != nil {
					t.Fatal("the flush recreated the unlinked name")
				}
			})
		}
	}
}

// While an unlink here waits to refresh the handle, the event of a peer's
// removal takes away the name the handle went to. The refresh reads the name
// the handle has by then.
func TestPeerUnlinkBeforeTheHandleIsRefreshed(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	fake.position = 1
	wfs.inodeToPath.MarkChildrenCached("/")
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fh.GetEntry().GetEntry()), 0); err != nil {
		t.Fatalf("cache /tmp: %v", err)
	}
	linkInRoot(t, wfs, inode, "second")
	linkInRoot(t, wfs, inode, "third")

	fake.deleteEntered, fake.deleteRelease = make(chan struct{}), make(chan struct{})
	unlinked := make(chan struct{})
	go func() {
		defer close(unlinked)
		unlinkInRoot(t, wfs, "tmp")
	}()
	<-fake.deleteEntered
	locked := make(chan *util.ActiveLock, 1)
	go func() { locked <- wfs.fhLockTable.AcquireLock("event", fh.fh, util.ExclusiveLock) }()
	waitAttributeReadFrame(t, "TestPeerUnlinkBeforeTheHandleIsRefreshed", "AcquireLock")
	close(fake.deleteRelease)
	lock := <-locked
	waitAttributeReadFrame(t, "refreshOtherNames", "AcquireLock")
	fake.deleteEntered = nil
	gone := fh.FullPath()
	if _, err := fake.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Name: gone.Name()}); err != nil {
		t.Fatalf("a peer's unlink of %s: %v", gone, err)
	}
	if !wfs.followSurvivingLink(fh, inode, gone) {
		t.Fatalf("no name left after %s", gone)
	}
	wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	<-unlinked

	if links := fh.GetEntry().GetEntry().HardLinkCounter; fh.isDeleted || links != 1 {
		t.Fatalf("handle at %s: deleted %v, %d links, want 1", fh.FullPath(), fh.isDeleted, links)
	}
	if code := appendAndFlush(t, wfs, fh, 3); code != fuse.OK {
		t.Fatalf("flush: %v", code)
	}
	wantStored(t, fake, fh.FullPath().Name(), 2, 1)
}

// With writeback caching close only queues the flush. Unlinking the alias,
// found in a listed directory, before that flush runs must not drop the
// content the other link keeps.
func TestUnlinkedAliasPublishesQueuedClose(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.inodeToPath.MarkChildrenCached("/")
	linkInRoot(t, wfs, inode, "final")
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
	queueClose(wfs, fh)
	unlinkInRoot(t, wfs, "tmp")
	wantStored(t, fake, "final", 2, 1)
	if fake.stored("tmp") != nil {
		t.Fatal("the queued flush recreated the unlinked name")
	}
}

// With writeback caching the filer create of a new file waits for its queued
// close, so a link made right after the close has to wait for it too.
func TestLinkWaitsForQueuedClose(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.inodeToPath.MarkChildrenCached("/")
	fake.mu.Lock()
	delete(fake.records, "tmp")
	fake.mu.Unlock()
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fh.GetEntry().GetEntry()), 0); err != nil {
		t.Fatalf("cache the local entry: %v", err)
	}
	fh.baseEntry.Store(nil)
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
	queueClose(wfs, fh)
	linkInRoot(t, wfs, inode, "final")
	wantStored(t, fake, "tmp", 2, 2)
	wantStored(t, fake, "final", 2, 2)
}

// Unlinking the last name still stops the handle from writing it back.
func TestUnlinkLastLinkKeepsOpenHandleDeleted(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	unlinkInRoot(t, wfs, "tmp")
	unlinkInRoot(t, wfs, "final")
	if !fh.isDeleted {
		t.Fatal("the handle of a file with no names left is not marked deleted")
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after the last unlink: %v", code)
	}
	for _, name := range []string{"tmp", "final"} {
		if fake.stored(name) != nil {
			t.Fatalf("the flush recreated %s", name)
		}
	}
}

// An unlink the filer refuses must fail and leave the open handle publishing:
// reporting success would drop the handle's later writes although the file
// is still stored.
func TestFailedUnlinkKeepsOpenHandlePublishing(t *testing.T) {
	wfs, fake, fh, _ := openLinkTestFile(t)
	fake.mu.Lock()
	fake.failDeletes = true
	fake.mu.Unlock()
	header := &fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
	if code := wfs.Unlink(make(chan struct{}), header, "tmp"); code == fuse.OK {
		t.Fatal("an unlink the filer refused returned OK")
	}
	if fh.isDeleted {
		t.Fatal("the handle of a file still stored is marked deleted")
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after the failed unlink: %v", code)
	}
	wantStored(t, fake, "tmp", 2, 0)
}

// adoptLinkChange must not paper over a peer's write: a stored entry that
// differs from the base in more than the link fields leaves the base alone.
func TestAdoptLinkChangeKeepsBaseOnPeerWrite(t *testing.T) {
	wfs, _, fh, _ := openLinkTestFile(t)
	base := fh.baseEntry.Load()
	stored := proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromLocalToFiler(stored)
	stored.HardLinkId, stored.HardLinkCounter = []byte("link"), 2
	stored.Chunks = append(stored.Chunks, linkHandleChunk(7, 100))
	version := fh.entryVersionTsNs.Load()
	fh.adoptLinkChange(stored, 99, 0)
	if fh.baseEntry.Load() != base || len(fh.GetEntry().GetEntry().HardLinkId) != 0 {
		t.Fatal("a peer's chunk change was adopted as the handle's base")
	}
	if fh.entryVersionTsNs.Load() != version {
		t.Fatal("the event of a peer's write that was left out would be skipped")
	}
	stored.Chunks = stored.Chunks[:1]
	fh.adoptLinkChange(stored, 99, 0)
	if got := fh.GetEntry().GetEntry(); string(got.HardLinkId) != "link" || got.HardLinkCounter != 2 || fh.entryVersionTsNs.Load() != 99 {
		t.Fatalf("handle did not adopt the link: %v", got)
	}
}

// A link change no newer than what the handle holds must not move its base
// back; one stamped by another filer's clock says nothing about it and lands.
func TestAdoptLinkChangeSkipsOlderVersion(t *testing.T) {
	wfs, _, fh, _ := openLinkTestFile(t)
	base := fh.baseEntry.Load()
	fh.advanceEntryVersion(100, 5)
	stored := proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromLocalToFiler(stored)
	stored.HardLinkId, stored.HardLinkCounter = []byte("link"), 2
	fh.adoptLinkChange(stored, 100, 5)
	if fh.baseEntry.Load() != base || len(fh.GetEntry().GetEntry().HardLinkId) != 0 {
		t.Fatal("a link change older than the handle's version was adopted")
	}
	fh.adoptLinkChange(stored, 99, 7)
	if got := fh.GetEntry().GetEntry(); string(got.HardLinkId) != "link" || got.HardLinkCounter != 2 {
		t.Fatalf("a link change from another filer's clock was not adopted: %v", got)
	}
}

// CacheRemoteObjectToLocalCluster gives a remote-only entry one local chunk.
func (s *hardLinkFiler) CacheRemoteObjectToLocalCluster(ctx context.Context, r *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.beforeCache != nil {
		s.beforeCache()
	}
	entry := s.resolve(r.Name)
	if entry == nil {
		return nil, status.Error(codes.NotFound, r.Name)
	}
	if entry.IsInRemoteOnly() {
		entry.Chunks = []*filer_pb.FileChunk{linkHandleChunk(1, 0)}
		entry = s.store(entry)
	}
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: entry, LogTsNs: entry.CommitTsNs}, nil
}

// A remote-only file open on a handle gets a second name. The link caches the
// file through the handle, so a write through it still publishes.
func TestLinkCachesARemoteOnlyFileThroughItsOpenHandle(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, fake)
	stored := fake.store(&filer_pb.Entry{
		Name:        "tmp",
		RemoteEntry: &filer_pb.RemoteEntry{StorageName: "cloud1", RemoteMtime: 1, RemoteSize: 100},
		Attributes:  &filer_pb.FuseAttributes{Inode: 42, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 1, Mtime: 1, Ctime: 1},
	})
	inode := wfs.inodeToPath.Lookup("/tmp", 1, false, false, 42, true)
	wfs.mapPbIdFromFilerToLocal(stored)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, stored, stored.CommitTsNs, 0)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.RememberPath("/tmp")

	linkInRoot(t, wfs, inode, "final")
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after link: %v", code)
	}
	wantStored(t, fake, "tmp", 2, 2)
	wantStored(t, fake, "final", 2, 2)
}

// With writeback caching close only queues the flush. An unlink the filer
// refuses must leave that flush publishing what close accepted.
func TestFailedUnlinkPublishesQueuedClose(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	// A listed directory answers the unlink's lookup from the cache, which
	// does not wait for the queued flush.
	wfs.inodeToPath.MarkChildrenCached("/")
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fh.GetEntry().GetEntry()), 0); err != nil {
		t.Fatalf("cache the local entry: %v", err)
	}
	fake.mu.Lock()
	fake.failDeletes = true
	fake.mu.Unlock()
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
	queueClose(wfs, fh)
	header := &fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
	if code := wfs.Unlink(make(chan struct{}), header, "tmp"); code == fuse.OK {
		t.Fatal("an unlink the filer refused returned OK")
	}
	wfs.waitForPendingAsyncFlush(context.Background(), inode)
	wantStored(t, fake, "tmp", 2, 0)
}

// A close that lands while the filer is still deciding the delete must wait
// for the answer: skipped as unlinked, its writes are gone when the delete
// is refused.
func TestCloseDuringFailedUnlinkPublishes(t *testing.T) {
	wfs, fake, fh, _ := openLinkTestFile(t)
	fake.failDeletes = true
	fake.deleteEntered, fake.deleteRelease = make(chan struct{}), make(chan struct{})
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
	unlinked := make(chan fuse.Status, 1)
	go func() {
		header := &fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
		unlinked <- wfs.Unlink(make(chan struct{}), header, "tmp")
	}()
	<-fake.deleteEntered
	closed := make(chan fuse.Status, 1)
	go func() {
		code := wfs.doFlush(context.Background(), fh, 1000, 20, false, 0)
		wfs.ReleaseHandle(fh.fh)
		closed <- code
	}()
	waitAttributeReadFrame(t, "doFlush", "AcquireLock")
	close(fake.deleteRelease)
	if code := <-unlinked; code == fuse.OK {
		t.Fatal("an unlink the filer refused returned OK")
	}
	if code := <-closed; code != fuse.OK {
		t.Fatalf("close during the failed unlink: %v", code)
	}
	wantStored(t, fake, "tmp", 2, 0)
}

// A close queued before an unlink drains while the delete is in flight: it
// reads the unlink mark under the handle lock (go test -race), and once the
// delete went through it leaves the name gone.
func TestQueuedCloseDuringUnlinkStaysUnlinked(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.inodeToPath.MarkChildrenCached("/")
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fh.GetEntry().GetEntry()), 0); err != nil {
		t.Fatalf("cache the local entry: %v", err)
	}
	fake.deleteEntered, fake.deleteRelease = make(chan struct{}), make(chan struct{})
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, linkHandleChunk(2, 100))
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
	fh.asyncFlushPending.Store(true)
	wfs.pendingAsyncFlush = map[uint64]chan struct{}{}
	wfs.asyncFlushCh = make(chan *asyncFlushItem, 1)
	wfs.ReleaseHandle(fh.fh)
	item := <-wfs.asyncFlushCh
	unlinked := make(chan fuse.Status, 1)
	go func() {
		header := &fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}
		unlinked <- wfs.Unlink(make(chan struct{}), header, "tmp")
	}()
	<-fake.deleteEntered
	go wfs.processAsyncFlushItem(item)
	waitAttributeReadFrame(t, "processAsyncFlushItem", "AcquireLock")
	close(fake.deleteRelease)
	if code := <-unlinked; code != fuse.OK {
		t.Fatalf("unlink: %v", code)
	}
	wfs.waitForPendingAsyncFlush(context.Background(), inode)
	if fake.stored("tmp") != nil {
		t.Fatal("the queued close recreated the unlinked file")
	}
}

// A rename over one name of a file waits for an unlink of another name that
// started first, and counts from what that unlink left. A sibling whose lookup
// fails then gets the count the filer holds.
func TestRenameOverAliasCountsAfterAConcurrentUnlink(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	wfs.inodeToPath.MarkChildrenCached("/")
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", fh.GetEntry().GetEntry()), 0); err != nil {
		t.Fatalf("cache /tmp: %v", err)
	}
	linkInRoot(t, wfs, inode, "final")
	linkInRoot(t, wfs, inode, "third")
	fake.mu.Lock()
	fake.failName, fake.failLookups = "third", 1<<30
	created := fake.store(&filer_pb.Entry{
		Name:       "new",
		Chunks:     []*filer_pb.FileChunk{linkHandleChunk(50, 0)},
		Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, Uid: 2000, Gid: 20, FileSize: 100, Crtime: 5, Mtime: 5, Ctime: 5},
	})
	fake.mu.Unlock()
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", created), created.CommitTsNs); err != nil {
		t.Fatalf("cache /new: %v", err)
	}
	wfs.inodeToPath.Lookup("/new", 5, false, false, 77, true)

	fake.deleteEntered, fake.deleteRelease = make(chan struct{}), make(chan struct{})
	unlinked := make(chan struct{})
	go func() {
		defer close(unlinked)
		unlinkInRoot(t, wfs, "final")
	}()
	<-fake.deleteEntered
	renamed := make(chan fuse.Status, 1)
	go func() { renamed <- renameFile(wfs, 1, 1, "new", "tmp") }()
	waitAttributeReadFrame(t, "Rename", "AcquireLock")
	close(fake.deleteRelease)
	<-unlinked
	if code := <-renamed; code != fuse.OK {
		t.Fatalf("rename new over tmp: %v", code)
	}
	if got := cachedLink(t, wfs, "/third").HardLinkCounter; got != 1 {
		t.Fatalf("/third shows %d links, want 1", got)
	}
}

// A rename over a name that holds another hard link at every read takes the
// link lock a few times at most, and goes on.
func TestRenameOverANameWhoseLinkKeepsChanging(t *testing.T) {
	wfs, fake, _, _ := openLinkTestFile(t)
	fake.mu.Lock()
	for _, entry := range []*filer_pb.Entry{
		{Name: "dest", HardLinkId: []byte("link-0"), HardLinkCounter: 2, Attributes: &filer_pb.FuseAttributes{Inode: 60, FileMode: 0o600, Uid: 123, Gid: 456, Crtime: 3, Mtime: 3, Ctime: 3}},
		{Name: "new", Chunks: []*filer_pb.FileChunk{linkHandleChunk(50, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, Uid: 123, Gid: 456, FileSize: 100, Crtime: 5, Mtime: 5, Ctime: 5}},
	} {
		fake.store(entry)
	}
	fake.mu.Unlock()
	wfs.inodeToPath.Lookup("/new", 5, false, false, 77, true)
	lookups := 0
	fake.onLookup(func(ctx context.Context, name string) {
		if name != "dest" {
			return
		}
		fake.mu.Lock()
		defer fake.mu.Unlock()
		if lookups++; lookups < 50 {
			fake.store(&filer_pb.Entry{Name: "dest", HardLinkId: []byte(fmt.Sprintf("link-%d", lookups)), HardLinkCounter: 2, Attributes: &filer_pb.FuseAttributes{Inode: 60, FileMode: 0o600, Uid: 123, Gid: 456, Crtime: 3, Mtime: 3, Ctime: 3}})
		}
	})
	if code := renameFile(wfs, 1, 1, "new", "dest"); code != fuse.OK {
		t.Fatalf("rename new over dest: %v", code)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if lookups > 5 {
		t.Fatalf("the rename read dest %d times", lookups)
	}
}

// A rename that went on without the link's lock read a count of one at the
// name. A link here since gave the file another name, which the open handle
// goes on under.
func TestRenameOverANameLinkedAfterAnUnlockedRead(t *testing.T) {
	wfs, fake, fh, inode := openLinkTestFile(t)
	linkInRoot(t, wfs, inode, "final")
	unlinkInRoot(t, wfs, "final")
	group := fake.stored("tmp").HardLinkId
	lookups := 0
	fake.onLookup(func(ctx context.Context, name string) {
		if name != "tmp" {
			return
		}
		fake.mu.Lock()
		defer fake.mu.Unlock()
		switch lookups++; {
		case lookups < 4:
			id := []byte(fmt.Sprintf("other-%d", lookups))
			fake.blobs[string(id)] = &filer_pb.Entry{Name: "tmp", HardLinkId: id, HardLinkCounter: 2, Attributes: &filer_pb.FuseAttributes{Inode: 60, FileMode: 0o600, Uid: 2000, Gid: 20, Crtime: 3, Mtime: 3, Ctime: 3}}
			fake.records["tmp"] = &filer_pb.Entry{Name: "tmp", HardLinkId: id}
		case lookups == 4:
			fake.records["tmp"] = &filer_pb.Entry{Name: "tmp", HardLinkId: group}
		}
	})
	fake.beforeRename = func() {
		fake.records["final"] = &filer_pb.Entry{Name: "final", HardLinkId: group}
		fake.blobs[string(group)].HardLinkCounter++
		wfs.inodeToPath.Lookup("/final", 1, false, true, inode, true)
	}
	renameNewOver(t, wfs, fake, "tmp")
	if lookups != 4 {
		t.Fatalf("the rename read tmp %d times, want 4", lookups)
	}
	if fh.isDeleted {
		t.Fatal("the handle of a file that still has a name is marked deleted")
	}
	if code := appendAndFlush(t, wfs, fh, 2); code != fuse.OK {
		t.Fatalf("flush after the rename: %v", code)
	}
	wantStored(t, fake, "final", 2, 1)
}

// The rename read another user's hard link at the name in a sticky directory,
// and the reread under the link's lock found the name empty. The first read
// still refuses the rename: the filer replaces whatever the name holds then.
func TestRenameOverAProtectedNameThatEmptiedStaysRefused(t *testing.T) {
	wfs, fake, _, _ := openLinkTestFile(t)
	wfs.option.MountMode, wfs.option.MountUid = 0o1777, 0
	fake.mu.Lock()
	for _, entry := range []*filer_pb.Entry{
		{Name: "dest", HardLinkId: []byte("theirs"), HardLinkCounter: 2, Attributes: &filer_pb.FuseAttributes{Inode: 60, FileMode: 0o600, Uid: 999, Gid: 999, Crtime: 3, Mtime: 3, Ctime: 3}},
		{Name: "new", Chunks: []*filer_pb.FileChunk{linkHandleChunk(50, 0)}, Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, Uid: 123, Gid: 456, FileSize: 100, Crtime: 5, Mtime: 5, Ctime: 5}},
	} {
		fake.store(entry)
	}
	fake.mu.Unlock()
	wfs.inodeToPath.Lookup("/new", 5, false, false, 77, true)
	lookups := 0
	fake.onLookup(func(ctx context.Context, name string) {
		if name != "dest" {
			return
		}
		fake.mu.Lock()
		defer fake.mu.Unlock()
		if lookups++; lookups == 2 {
			delete(fake.records, "dest")
		}
	})
	if code := renameFile(wfs, 1, 1, "new", "dest"); code != fuse.EPERM {
		t.Fatalf("rename new over another user's dest in a sticky directory: %v, want EPERM", code)
	}
	if fake.stored("new") == nil {
		t.Fatal("the refused rename moved new")
	}
}
