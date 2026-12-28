package mount

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// lostExclusiveCreate stores the first exclusive create of name, then loses
// its answer as an Unavailable that keeps the cached channel, so the mount
// sends the create again and the filer refuses it over the entry it stored.
// afterStore runs right after, for another client's change.
type lostExclusiveCreate struct {
	*exclusiveCreateFiler
	name        string
	lost        bool
	afterStore  func(f *lostExclusiveCreate, stored *filer_pb.Entry)
	lookupFails bool
	// refused answers the first send with the refusal instead of losing it,
	// as when another create stored the same entry first.
	refused bool
	// lookupStalls holds every read of name after the create until the
	// caller gives up.
	lookupStalls bool
}

func (s *lostExclusiveCreate) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, err := s.exclusiveCreateFiler.CreateEntry(ctx, r)
	if err != nil || resp.GetError() != "" || r.Entry.Name != s.name {
		return resp, err
	}
	s.mu.Lock()
	first := !s.lost
	s.lost = true
	s.mu.Unlock()
	if !first {
		return resp, nil
	}
	if s.afterStore != nil {
		s.afterStore(s, s.stored(util.FullPath("/").Child(s.name)))
	}
	if s.refused {
		return &filer_pb.CreateEntryResponse{Error: "entry already exists", ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	st, _ := status.New(codes.Unavailable, "answer lost after commit").WithDetails(&errdetails.ErrorInfo{Reason: "ANSWER_LOST"})
	return nil, st.Err()
}

func (s *lostExclusiveCreate) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if s.lookupFails && r.Name == s.name {
		return nil, status.Error(codes.Internal, "store read failed")
	}
	if s.lookupStalls && r.Name == s.name {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.exclusiveCreateFiler.LookupDirectoryEntry(ctx, r)
}

// put replaces what the filer stores at name, as another client's write does.
func (s *lostExclusiveCreate) put(entry *filer_pb.Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[util.FullPath("/").Child(entry.Name)] = proto.Clone(entry).(*filer_pb.Entry)
}

func lostExclusiveCreateMount(t *testing.T, fake *lostExclusiveCreate) *WFS {
	t.Helper()
	wfs := peerMount(t, fake.exclusiveCreateFiler)
	wfs.filerCallTimeout = 200 * time.Millisecond
	startFakeFiler(t, wfs, fake)
	return wfs
}

func mkdirIn() *fuse.MkdirIn {
	return &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}}, Mode: 0o755}
}

// The mkdir is stored and its answer lost, and the retry is refused over the
// directory it stored: the mkdir succeeds. The directory is not taken for
// empty, as others may have put entries in it meanwhile.
func TestMkdirWhoseAnswerWasLostIsNotRefusedOverItsOwnDirectory(t *testing.T) {
	fake := &lostExclusiveCreate{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "out"}
	wfs := lostExclusiveCreateMount(t, fake)

	out := &fuse.EntryOut{}
	if st := wfs.Mkdir(make(chan struct{}), mkdirIn(), "out", out); st != fuse.OK {
		t.Fatalf("Mkdir = %v, want OK: the directory is this mkdir's own", st)
	}
	fake.mu.Lock()
	lost := fake.lost
	fake.mu.Unlock()
	if out.NodeId == 0 || !lost {
		t.Fatalf("NodeId %d, answer lost %v", out.NodeId, lost)
	}
	if entry, _, st := wfs.maybeLoadEntry(context.Background(), "/out"); st != fuse.OK || !entry.IsDirectory {
		t.Fatalf("the directory is not in the mount's view: %v %v", entry, st)
	}
	if local, _, err := wfs.metaCache.FindEntry(context.Background(), "/out"); err != nil || local.Inode != fake.stored("/out").GetAttributes().GetInode() {
		t.Fatalf("cached /out = %v (%v), want the stored directory", local, err)
	}
	if wfs.inodeToPath.IsChildrenCached("/out") {
		t.Fatal("a directory stored before its answer was lost is not known to be empty")
	}
}

// The same for an exclusive create: open succeeds over the file it stored,
// and its handle starts clean over that entry, as one whose answer came does.
func TestExclusiveCreateWhoseAnswerWasLostIsNotRefusedOverItsOwnFile(t *testing.T) {
	fake := &lostExclusiveCreate{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "index.lock"}
	wfs := lostExclusiveCreateMount(t, fake)

	out := &fuse.CreateOut{}
	if st := wfs.Create(make(chan struct{}), createIn(syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL), "index.lock", out); st != fuse.OK {
		t.Fatalf("Create = %v, want OK: the file is this create's own", st)
	}
	fh := wfs.GetHandle(FileHandleId(out.Fh))
	if fh == nil || fh.dirtyMetadata.Load() || fh.baseEntry.Load() == nil {
		t.Fatal("the create should leave a clean handle over the stored entry")
	}
	if got := fh.baseEntry.Load().GetAttributes().GetInode(); got != fake.stored("/index.lock").GetAttributes().GetInode() {
		t.Fatalf("handle base inode %d, want the stored one", got)
	}
	// The event was made up here: it does not tell whether the filer sends any.
	if wfs.answersTell.Load() {
		t.Error("an answer that was lost counts as one with an event")
	}
}

// mknod goes to the filer as an exclusive create too.
func TestMknodWhoseAnswerWasLostIsNotRefusedOverItsOwnNode(t *testing.T) {
	fake := &lostExclusiveCreate{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "node"}
	wfs := lostExclusiveCreateMount(t, fake)

	if st := wfs.Mknod(make(chan struct{}), &fuse.MknodIn{
		InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Mode:     syscall.S_IFREG | 0o644,
	}, "node", &fuse.EntryOut{}); st != fuse.OK {
		t.Fatalf("Mknod = %v, want OK: the node is this mknod's own", st)
	}
	if fake.stored("/node") == nil {
		t.Fatal("the node is not stored")
	}
}

// What the retry is refused over is not the create's own entry: another
// create of the same name in the same second (same inode and creation time,
// its own nanoseconds), one made without the nanosecond stamp, an entry
// changed since, one of the other type, or nothing the filer would show. The
// create keeps EEXIST.
func TestExclusiveCreateWhoseAnswerWasLostIsRefusedOverAnotherEntry(t *testing.T) {
	otherNs := func(ns int32) func(f *lostExclusiveCreate, stored *filer_pb.Entry) {
		return func(f *lostExclusiveCreate, stored *filer_pb.Entry) {
			other := proto.Clone(stored).(*filer_pb.Entry)
			other.Attributes.MtimeNs, other.Attributes.CtimeNs = ns, ns
			if ns == stored.Attributes.MtimeNs {
				other.Attributes.MtimeNs++
			}
			f.put(other)
		}
	}
	changed := func(f *lostExclusiveCreate, stored *filer_pb.Entry) {
		other := proto.Clone(stored).(*filer_pb.Entry)
		other.Attributes.Mtime++
		f.put(other)
	}
	otherType := func(f *lostExclusiveCreate, stored *filer_pb.Entry) {
		other := proto.Clone(stored).(*filer_pb.Entry)
		other.IsDirectory = !stored.IsDirectory
		if other.IsDirectory {
			other.Attributes.FileMode = uint32(os.ModeDir | 0o755)
		} else {
			other.Attributes.FileMode = 0o644
		}
		f.put(other)
	}
	for _, tc := range []struct {
		name        string
		afterStore  func(f *lostExclusiveCreate, stored *filer_pb.Entry)
		lookupFails bool
	}{
		{"another create of the same second", otherNs(12345), false},
		{"an entry without the stamp", otherNs(0), false},
		{"changed since", changed, false},
		{"of the other type", otherType, false},
		{"unreadable", nil, true},
	} {
		t.Run("mkdir "+tc.name, func(t *testing.T) {
			fake := &lostExclusiveCreate{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "out", afterStore: tc.afterStore, lookupFails: tc.lookupFails}
			wfs := lostExclusiveCreateMount(t, fake)
			if st := wfs.Mkdir(make(chan struct{}), mkdirIn(), "out", &fuse.EntryOut{}); st != fuse.Status(syscall.EEXIST) {
				t.Fatalf("Mkdir = %v, want EEXIST", st)
			}
		})
		t.Run("create "+tc.name, func(t *testing.T) {
			fake := &lostExclusiveCreate{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "index.lock", afterStore: tc.afterStore, lookupFails: tc.lookupFails}
			wfs := lostExclusiveCreateMount(t, fake)
			if st := wfs.Create(make(chan struct{}), createIn(syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL), "index.lock", &fuse.CreateOut{}); st != fuse.Status(syscall.EEXIST) {
				t.Fatalf("Create = %v, want EEXIST", st)
			}
		})
	}
}

// A refusal of the create's only send is the filer's answer: what holds the
// name is another create's, however alike, and the create keeps EEXIST.
func TestExclusiveCreateRefusedOnItsOnlySendKeepsEEXIST(t *testing.T) {
	t.Run("mkdir", func(t *testing.T) {
		fake := &lostExclusiveCreate{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "out", refused: true}
		wfs := lostExclusiveCreateMount(t, fake)
		if st := wfs.Mkdir(make(chan struct{}), mkdirIn(), "out", &fuse.EntryOut{}); st != fuse.Status(syscall.EEXIST) {
			t.Fatalf("Mkdir = %v, want EEXIST", st)
		}
	})
	t.Run("create", func(t *testing.T) {
		fake := &lostExclusiveCreate{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "index.lock", refused: true}
		wfs := lostExclusiveCreateMount(t, fake)
		if st := wfs.Create(make(chan struct{}), createIn(syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL), "index.lock", &fuse.CreateOut{}); st != fuse.Status(syscall.EEXIST) {
			t.Fatalf("Create = %v, want EEXIST", st)
		}
	})
}

// A filer that refused the retry and then stops answering reads does not
// hold the mkdir past one filer call: it keeps EEXIST.
func TestMkdirWhoseAnswerWasLostDoesNotWaitOnAStalledRead(t *testing.T) {
	fake := &lostExclusiveCreate{exclusiveCreateFiler: newExclusiveCreateFiler(), name: "out", lookupStalls: true}
	wfs := lostExclusiveCreateMount(t, fake)
	start := time.Now()
	if st := wfs.Mkdir(make(chan struct{}), mkdirIn(), "out", &fuse.EntryOut{}); st != fuse.Status(syscall.EEXIST) {
		t.Fatalf("Mkdir = %v, want EEXIST", st)
	}
	if took := time.Since(start); took > 10*wfs.filerRPCWait() {
		t.Fatalf("Mkdir took %v behind a stalled read, want about one filer call (%v)", took, wfs.filerRPCWait())
	}
}

// A create's stamp is never 0, which is how an entry made without one looks.
func TestCreateStampNsIsNeverZero(t *testing.T) {
	if got := createStampNs(time.Unix(1700000000, 0)); got == 0 {
		t.Fatal("createStampNs gave 0 for a whole second")
	}
	if got := createStampNs(time.Unix(1700000000, 42)); got != 42 {
		t.Fatalf("createStampNs = %d, want 42", got)
	}
}
