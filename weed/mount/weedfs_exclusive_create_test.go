package mount

import (
	"bytes"
	"context"
	"sync"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// exclusiveCreateFiler is one filer shared by several mounts. Like the real
// filer, it refuses an OExcl create or an IF_NOT_EXISTS publish of a name it
// already stores, and otherwise replaces the stored entry.
type exclusiveCreateFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	entries map[util.FullPath]*filer_pb.Entry
	creates int
}

func newExclusiveCreateFiler() *exclusiveCreateFiler {
	return &exclusiveCreateFiler{entries: map[util.FullPath]*filer_pb.Entry{}}
}

func (s *exclusiveCreateFiler) CreateEntry(_ context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.creates++
	p := util.NewFullPath(r.Directory, r.Entry.Name)
	stored := s.entries[p]
	if stored != nil && r.OExcl {
		return &filer_pb.CreateEntryResponse{Error: "entry already exists", ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	for _, c := range r.GetCondition().GetClauses() {
		if c.Kind == filer_pb.WriteCondition_IF_NOT_EXISTS && stored != nil ||
			c.Kind == filer_pb.WriteCondition_IF_ENTRY_EQUAL && !proto.Equal(c.ExpectedEntry, stored) {
			return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
		}
	}
	s.entries[p] = proto.Clone(r.Entry).(*filer_pb.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *exclusiveCreateFiler) LookupDirectoryEntry(_ context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored := s.entries[util.NewFullPath(r.Directory, r.Name)]
	if stored == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(stored).(*filer_pb.Entry)}, nil
}

func (s *exclusiveCreateFiler) stored(p util.FullPath) *filer_pb.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.entries[p]
}

// peerMount is a mount of the shared filer whose cached root listing does not
// show what other mounts created yet, as before their events arrive.
func peerMount(t *testing.T, fake *exclusiveCreateFiler) *WFS {
	t.Helper()
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	return wfs
}

func createIn(flags uint32) *fuse.CreateIn {
	return &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Flags:    flags,
		Mode:     0o644,
	}
}

func storePeerFile(t *testing.T, fake *exclusiveCreateFiler, name string, size uint64) {
	t.Helper()
	fake.mu.Lock()
	defer fake.mu.Unlock()
	fake.entries[util.FullPath("/").Child(name)] = &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, FileSize: size, Inode: 777, Crtime: 1, Mtime: 1, Uid: 123, Gid: 456},
	}
}

// A file created at the filer replaces nothing a peer stored there: open
// without O_EXCL opens the peer's file, and mknod fails.
func TestCreateAtFilerKeepsPeerFile(t *testing.T) {
	fake := newExclusiveCreateFiler()
	storePeerFile(t, fake, "shared", 5)

	wfs := peerMount(t, fake)
	wfs.option.EagerFilerCreate = true
	out := &fuse.CreateOut{}
	if st := wfs.Create(make(chan struct{}), createIn(syscall.O_WRONLY|syscall.O_CREAT), "shared", out); st != fuse.OK {
		t.Fatalf("Create = %v, want OK on the peer's file", st)
	}
	if out.Attr.Size != 5 {
		t.Fatalf("opened size = %d, want the peer's 5", out.Attr.Size)
	}
	if got := fake.stored("/shared"); got.GetAttributes().GetFileSize() != 5 {
		t.Fatalf("stored size = %d, want the peer's file kept", got.GetAttributes().GetFileSize())
	}

	storePeerFile(t, fake, "node", 3)
	if st := wfs.Mknod(make(chan struct{}), &fuse.MknodIn{
		InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Mode:     syscall.S_IFREG | 0o644,
	}, "node", &fuse.EntryOut{}); st != fuse.Status(syscall.EEXIST) {
		t.Fatalf("Mknod = %v, want EEXIST", st)
	}
	if got := fake.stored("/node"); got.GetAttributes().GetFileSize() != 3 {
		t.Fatalf("stored size = %d, want the peer's file kept", got.GetAttributes().GetFileSize())
	}
}

// Two mounts open the same new name with O_CREAT|O_EXCL before either closes:
// the first one stores the file at open, so the second is refused there.
func TestExclusiveCreateFailsOnNameAnotherMountCreated(t *testing.T) {
	fake := newExclusiveCreateFiler()
	a, b := peerMount(t, fake), peerMount(t, fake)
	excl := uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_EXCL)

	outA := &fuse.CreateOut{}
	if st := a.Create(make(chan struct{}), createIn(excl), "lock", outA); st != fuse.OK {
		t.Fatalf("first Create = %v, want OK", st)
	}
	if fake.stored("/lock") == nil {
		t.Fatal("an exclusive create should be stored at open")
	}
	if fh := a.GetHandle(FileHandleId(outA.Fh)); fh == nil || fh.dirtyMetadata.Load() || fh.baseEntry.Load() == nil {
		t.Fatal("the stored create should leave a clean handle over the stored entry")
	}
	if st := b.Create(make(chan struct{}), createIn(excl), "lock", &fuse.CreateOut{}); st != fuse.Status(syscall.EEXIST) {
		t.Fatalf("second Create = %v, want EEXIST", st)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.creates != 2 {
		t.Fatalf("CreateEntry calls = %d, want 2", fake.creates)
	}
}

// UpdateEntry stores the entry, as the filer does for the source of a link.
func (s *exclusiveCreateFiler) UpdateEntry(_ context.Context, r *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[util.NewFullPath(r.Directory, r.Entry.Name)] = proto.Clone(r.Entry).(*filer_pb.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

// symlink(2) on a name another mount created, which this mount has not seen,
// fails: the peer's file stays, and the next lookup reads the name again.
func TestSymlinkFailsOnNameAnotherMountCreated(t *testing.T) {
	fake := newExclusiveCreateFiler()
	storePeerFile(t, fake, "shared", 5)
	wfs := peerMount(t, fake)

	st := wfs.Symlink(make(chan struct{}), &fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}}, "target", "shared", &fuse.EntryOut{})
	if st != fuse.Status(syscall.EEXIST) {
		t.Fatalf("Symlink = %v, want EEXIST", st)
	}
	if got := fake.stored("/shared"); got.GetAttributes().GetFileSize() != 5 || got.GetAttributes().GetSymlinkTarget() != "" {
		t.Fatalf("stored %v, want the peer's file kept", got)
	}
	if wfs.inodeToPath.IsChildrenCached("/") {
		t.Fatal("the parent's cached listing should be dropped, so a lookup finds the peer's file")
	}
}

// Files created at one path within a second, by mounts that know nothing of
// each other's, have inode numbers of their own: expected_inode, and the mounts,
// tell files apart by them.
func TestFilesCreatedAtOnePathHaveTheirOwnInodes(t *testing.T) {
	owner := fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}}
	for name, create := range map[string]func(wfs *WFS) fuse.Status{
		"create": func(wfs *WFS) fuse.Status {
			return wfs.Create(nil, createIn(syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL), "x", &fuse.CreateOut{})
		},
		"mknod": func(wfs *WFS) fuse.Status {
			return wfs.Mknod(nil, &fuse.MknodIn{InHeader: owner, Mode: syscall.S_IFREG | 0o644}, "x", &fuse.EntryOut{})
		},
		"mkdir": func(wfs *WFS) fuse.Status { return wfs.Mkdir(nil, mkdirIn(), "x", &fuse.EntryOut{}) },
		"symlink": func(wfs *WFS) fuse.Status {
			return wfs.Symlink(nil, &owner, "target", "x", &fuse.EntryOut{})
		},
	} {
		t.Run(name, func(t *testing.T) {
			seen := map[uint64]bool{}
			for range 3 { // two of them in the same second
				fake := newExclusiveCreateFiler()
				if st := create(peerMount(t, fake)); st != fuse.OK {
					t.Fatalf("create = %v", st)
				}
				inode := fake.stored("/x").GetAttributes().GetInode()
				if seen[inode] {
					t.Fatalf("two files have the inode number %d", inode)
				}
				seen[inode] = true
			}
		})
	}
}

// linkSource stores a plain file at name and makes it known to wfs the way a
// kernel lookup does, returning its node id.
func linkSource(t *testing.T, wfs *WFS, fake *exclusiveCreateFiler, name string) uint64 {
	t.Helper()
	_, inode := linkTestSource(t, wfs, name, 4242)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	fake.entries[util.FullPath("/").Child(name)] = &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, FileSize: 12, Inode: 4242, Crtime: 1, Mtime: 1, Uid: 99, Gid: 100},
	}
	return inode
}

func linkAs(wfs *WFS, oldNodeId uint64, name string) fuse.Status {
	return wfs.Link(make(chan struct{}), &fuse.LinkIn{
		InHeader:  fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 99, Gid: 100}}},
		Oldnodeid: oldNodeId,
	}, name, &fuse.EntryOut{})
}

// linkedTo reports whether the filer stores src as a link counted twice, and
// the link at name, when given, as a name of the same file.
func linkedTo(fake *exclusiveCreateFiler, src, name util.FullPath) bool {
	s := fake.stored(src)
	if len(s.GetHardLinkId()) == 0 || s.GetHardLinkCounter() != 2 {
		return false
	}
	return name == "" || bytes.Equal(fake.stored(name).GetHardLinkId(), s.GetHardLinkId())
}

// link(2) on a name another mount created fails, keeps the peer's file, and
// takes back the count the source was given for the new name.
func TestLinkFailsOnNameAnotherMountCreated(t *testing.T) {
	fake := newExclusiveCreateFiler()
	storePeerFile(t, fake, "shared", 5)
	wfs := peerMount(t, fake)
	src := linkSource(t, wfs, fake, "src")

	if st := linkAs(wfs, src, "shared"); st != fuse.Status(syscall.EEXIST) {
		t.Fatalf("Link = %v, want EEXIST", st)
	}
	if got := fake.stored("/shared"); got.GetAttributes().GetFileSize() != 5 || len(got.GetHardLinkId()) != 0 {
		t.Fatalf("stored %v, want the peer's file kept", got)
	}
	if got := fake.stored("/src"); len(got.GetHardLinkId()) != 0 || got.GetHardLinkCounter() != 0 {
		t.Fatalf("source stored as link %x counted %d, want the plain file back", got.GetHardLinkId(), got.GetHardLinkCounter())
	}
	// No subscription runs here, as none brings back the mount's own events
	// under -writebackCache: the rollback itself has to reach the cache.
	if cached, _, err := wfs.metaCache.FindEntry(context.Background(), "/src"); err != nil || len(cached.HardLinkId) != 0 || cached.HardLinkCounter != 0 {
		t.Fatalf("cached source %v (err %v), want the plain file back", cached, err)
	}
	if wfs.inodeToPath.IsChildrenCached("/") {
		t.Fatal("the parent's cached listing should be dropped, so a lookup finds the peer's file")
	}
}

// lostLinkAnswer stores a create of name, then answers it with err. A late
// create is stored only once name has been looked up. The create sent again is
// answered with then, if set. A failing lookup of name answers lookupErr instead
// of the entry.
type lostLinkAnswer struct {
	*exclusiveCreateFiler
	name      string
	store     bool
	late      bool
	err       error
	then      error
	lookupErr error
	renders   bool // stream replies carry a failure as text, as a filer's do
	answered  bool
	pending   *filer_pb.CreateEntryRequest
	lookups   int
}

func (s *lostLinkAnswer) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	first := r.Entry.Name == s.name && !s.answered
	if first {
		s.answered = true
		if s.late {
			s.pending = proto.Clone(r).(*filer_pb.CreateEntryRequest)
		}
	}
	s.mu.Unlock()
	if !first {
		if r.Entry.Name == s.name && s.then != nil {
			return nil, s.then
		}
		return s.exclusiveCreateFiler.CreateEntry(ctx, r)
	}
	if s.store {
		if _, err := s.exclusiveCreateFiler.CreateEntry(ctx, r); err != nil {
			return nil, err
		}
	}
	return nil, s.err
}

func (s *lostLinkAnswer) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if r.Name != s.name {
		return s.exclusiveCreateFiler.LookupDirectoryEntry(ctx, r)
	}
	s.mu.Lock()
	s.lookups++
	pending := s.pending
	s.pending = nil
	s.mu.Unlock()
	if s.lookupErr != nil {
		return nil, s.lookupErr
	}
	resp, err := s.exclusiveCreateFiler.LookupDirectoryEntry(ctx, r)
	if pending != nil {
		s.exclusiveCreateFiler.CreateEntry(ctx, pending)
	}
	return resp, err
}

// StreamMutateEntry serves the two changes of a link. One without an answer ends
// the stream.
func (s *lostLinkAnswer) StreamMutateEntry(stream filer_pb.SeaweedFiler_StreamMutateEntryServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		resp := &filer_pb.StreamMutateEntryResponse{RequestId: req.RequestId, IsLast: true}
		if update := req.GetUpdateRequest(); update != nil {
			updated, err := s.UpdateEntry(stream.Context(), update)
			if err != nil {
				return err
			}
			resp.Response = &filer_pb.StreamMutateEntryResponse_UpdateResponse{UpdateResponse: updated}
		} else {
			created, err := s.CreateEntry(stream.Context(), req.GetCreateRequest())
			if err != nil && s.renders {
				created = &filer_pb.CreateEntryResponse{Error: err.Error()}
				resp.Error, resp.Errno = created.Error, int32(syscall.EIO)
			} else if err != nil {
				return err
			}
			resp.Response = &filer_pb.StreamMutateEntryResponse_CreateResponse{CreateResponse: created}
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

// The link's create stores the name, its answer is lost, and the retry is
// refused over that name: the link stands, and the source keeps its count.
func TestLinkWhoseAnswerWasLostKeepsItsCount(t *testing.T) {
	// An Unavailable that carries details keeps the cached channel, as a
	// lost answer does, and is retried on it.
	lost, _ := status.New(codes.Unavailable, "answer lost after commit").WithDetails(&errdetails.ErrorInfo{Reason: "ANSWER_LOST"})
	fake := &lostLinkAnswer{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "lnk", store: true, err: lost.Err()}
	wfs := peerMount(t, fake.exclusiveCreateFiler)
	startFakeFiler(t, wfs, fake)
	src := linkSource(t, wfs, fake.exclusiveCreateFiler, "src")

	if st := linkAs(wfs, src, "lnk"); st != fuse.OK {
		t.Fatalf("Link = %v, want OK: the name holds the link", st)
	}
	if !linkedTo(fake.exclusiveCreateFiler, "/src", "/lnk") {
		t.Fatalf("stored src %v, lnk %v: want both names of one file counted twice", fake.stored("/src"), fake.stored("/lnk"))
	}
	if paths := wfs.inodeToPath.GetAllPaths(src); len(paths) != 2 {
		t.Fatalf("source node has paths %v, want src and lnk", paths)
	}
}

// So it does when a filer cannot tell whether its store has the name, and the
// next filer refuses the link over it.
func TestLinkStoredByAFilerThatCannotTell(t *testing.T) {
	fake := &lostLinkAnswer{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "lnk", store: true, err: status.Error(codes.Unknown, "commit result undetermined")}
	wfs := peerMount(t, fake.exclusiveCreateFiler)
	startFakeFiler(t, wfs, fake)
	wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, listenFiler(t, fake))
	src := linkSource(t, wfs, fake.exclusiveCreateFiler, "src")

	if st := linkAs(wfs, src, "lnk"); st != fuse.OK {
		t.Fatalf("Link = %v, want OK: the name holds the link", st)
	}
	if !linkedTo(fake.exclusiveCreateFiler, "/src", "/lnk") {
		t.Fatalf("stored src %v, lnk %v: want both names of one file counted twice", fake.stored("/src"), fake.stored("/lnk"))
	}
}

// A create that fails with an open outcome is read back before the source's
// count goes back: a name holding the link stands, and an empty name takes the
// count back, unless the filer never answered and can still store it. That keeps
// the count, as does a name that cannot be read. A definite refusal takes the
// count back without the read.
func TestLinkReadsTheNameBackBeforeTakingTheCountBack(t *testing.T) {
	undetermined := status.Error(codes.Unknown, "commit result undetermined")
	unanswered := status.Error(codes.Canceled, "context canceled")
	lost, _ := status.New(codes.Unavailable, "answer lost after commit").WithDetails(&errdetails.ErrorInfo{Reason: "ANSWER_LOST"})
	unreadable := status.Error(codes.Internal, "store read failed")
	refused := status.Error(codes.PermissionDenied, "no hard link here")
	cases := []struct {
		name       string
		err        error
		store      bool
		late       bool
		then       error
		lookupErr  error
		want       fuse.Status
		wantLinked bool
		wantRead   bool
	}{
		{"stored", undetermined, true, false, nil, nil, fuse.OK, true, true},
		{"not stored", undetermined, false, false, nil, nil, fuse.EIO, false, true},
		{"unreadable", undetermined, true, false, nil, unreadable, fuse.EIO, true, true},
		{"refused over its own name, unreadable", lost.Err(), true, false, nil, unreadable, fuse.EIO, true, true},
		{"refused for good", refused, false, false, nil, nil, fuse.EPERM, false, false},
		{"unanswered, not stored", unanswered, false, false, nil, nil, fuse.EIO, true, true},
		{"unanswered, stored later", unanswered, false, true, nil, nil, fuse.EIO, true, true},
		{"unanswered, then refused for good, stored later", lost.Err(), false, true, refused, nil, fuse.EIO, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &lostLinkAnswer{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "lnk", store: tc.store, late: tc.late, err: tc.err, then: tc.then, lookupErr: tc.lookupErr}
			wfs := peerMount(t, fake.exclusiveCreateFiler)
			startFakeFiler(t, wfs, fake)
			src := linkSource(t, wfs, fake.exclusiveCreateFiler, "src")

			if st := linkAs(wfs, src, "lnk"); st != tc.want {
				t.Fatalf("Link = %v, want %v", st, tc.want)
			}
			fake.mu.Lock()
			read := fake.lookups > 0
			fake.mu.Unlock()
			if read != tc.wantRead {
				t.Fatalf("name read back: %v, want %v", read, tc.wantRead)
			}
			if got := linkedTo(fake.exclusiveCreateFiler, "/src", ""); got != tc.wantLinked {
				s := fake.stored("/src")
				t.Fatalf("source stored as link %x counted %d, want linked=%v", s.GetHardLinkId(), s.GetHardLinkCounter(), tc.wantLinked)
			}
			if tc.late && !linkedTo(fake.exclusiveCreateFiler, "/src", "/lnk") {
				t.Fatalf("stored src %v, lnk %v: want two names of one file", fake.stored("/src"), fake.stored("/lnk"))
			}
			if tc.want == fuse.EIO && tc.wantLinked && wfs.inodeToPath.IsChildrenCached("/") {
				t.Fatal("the parent's cached listing should be dropped: the name may hold the link")
			}
		})
	}
}

// A create whose answer the stream lost can be stored later too, when the filer
// has refused the one sent in its place.
func TestLinkLostOnTheStreamKeepsItsCount(t *testing.T) {
	fake := &lostLinkAnswer{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "lnk", late: true,
		err: status.Error(codes.Unavailable, "filer restarting"), then: status.Error(codes.PermissionDenied, "no hard link here")}
	wfs := peerMount(t, fake.exclusiveCreateFiler)
	startFakeFiler(t, wfs, fake)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	src := linkSource(t, wfs, fake.exclusiveCreateFiler, "src")

	if st := linkAs(wfs, src, "lnk"); st != fuse.EIO {
		t.Fatalf("Link = %v, want EIO: the name may hold the link", st)
	}
	if !linkedTo(fake.exclusiveCreateFiler, "/src", "/lnk") {
		t.Fatalf("stored src %v, lnk %v: want two names of one file", fake.stored("/src"), fake.stored("/lnk"))
	}
}

// A filer that is not the name's write owner refuses the link before storing
// it. The stream reply carries that refusal as text: it takes the count back
// all the same.
func TestLinkNotWriteOwnerOnTheStreamTakesTheCountBack(t *testing.T) {
	notOwner, _ := status.New(codes.Unavailable, "not the write owner of /lnk: 127.0.0.1:18889 is").WithDetails(&errdetails.ErrorInfo{Reason: filer_pb.NotWriteOwnerReason, Domain: "seaweedfs"})
	fake := &lostLinkAnswer{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "lnk", renders: true, err: notOwner.Err(), then: notOwner.Err()}
	wfs := peerMount(t, fake.exclusiveCreateFiler)
	startFakeFiler(t, wfs, fake)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	src := linkSource(t, wfs, fake.exclusiveCreateFiler, "src")

	if st := linkAs(wfs, src, "lnk"); st == fuse.OK {
		t.Fatalf("Link = %v, want the refusal", st)
	}
	if s := fake.stored("/src"); len(s.GetHardLinkId()) != 0 || s.GetHardLinkCounter() != 0 {
		t.Fatalf("source stored as link %x counted %d, want the plain file back", s.GetHardLinkId(), s.GetHardLinkCounter())
	}
}

// A refusal takes the count back and is EPERM, which programs fall back on,
// however often the link is sent: the mount asks its next filer too, and a
// stream that takes no request leaves the send to a call of its own.
func TestLinkRefusedByEverySend(t *testing.T) {
	refused := status.Error(codes.PermissionDenied, "no hard link here")
	for name, prepare := range map[string]func(t *testing.T, wfs *WFS, fake *lostLinkAnswer){
		"by two filers": func(t *testing.T, wfs *WFS, fake *lostLinkAnswer) {
			wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, listenFiler(t, fake))
		},
		"after a closed stream": func(_ *testing.T, wfs *WFS, _ *lostLinkAnswer) {
			wfs.streamMutate = newStreamMutateMux(wfs)
			wfs.streamMutate.Close()
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &lostLinkAnswer{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "lnk", err: refused, then: refused}
			wfs := peerMount(t, fake.exclusiveCreateFiler)
			startFakeFiler(t, wfs, fake)
			prepare(t, wfs, fake)
			src := linkSource(t, wfs, fake.exclusiveCreateFiler, "src")

			if st := linkAs(wfs, src, "lnk"); st != fuse.EPERM {
				t.Fatalf("Link = %v, want EPERM", st)
			}
			if s := fake.stored("/src"); len(s.GetHardLinkId()) != 0 || s.GetHardLinkCounter() != 0 {
				t.Fatalf("source stored as link %x counted %d, want the plain file back", s.GetHardLinkId(), s.GetHardLinkCounter())
			}
		})
	}
}
