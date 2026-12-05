package mount

import (
	"context"
	"runtime"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// staleStatus is the answer for an inode whose name is gone: ESTALE, which has
// Linux walk the path again; elsewhere ENOENT (see pathlessInodeStatus).
func staleStatus() fuse.Status {
	if runtime.GOOS != "linux" {
		return fuse.ENOENT
	}
	return fuse.Status(syscall.ESTALE)
}

// vanishedNameFiler has the directory /dir and nothing in it. duringLookup,
// when set, runs inside a lookup that finds nothing, before it answers.
type vanishedNameFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	duringLookup func()
}

func (s *vanishedNameFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if r.Directory == "/" && r.Name == "dir" {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(0o777) | 1<<31}}}, nil
	}
	if s.duringLookup != nil {
		s.duringLookup()
	}
	return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
}

func (s *vanishedNameFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *vanishedNameFiler) UpdateEntry(ctx context.Context, r *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	return &filer_pb.UpdateEntryResponse{}, nil
}

// A job retried a failed round by opening its tmp name again, which the
// kernel still resolved to the failed round's inode. The filer had no such
// file, and the open failed with ENOENT, O_CREAT notwithstanding. ESTALE has
// the kernel look the name up again and create it, and the name stops mapping
// to the old inode.
func TestOpenOfVanishedNameAnswersEstale(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	startFakeFiler(t, wfs, &vanishedNameFiler{})
	dirInode := wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, true)
	const stale = uint64(197923552737547634)
	wfs.inodeToPath.Lookup("/dir/0115.json.tmp-7", 1796393673, false, false, stale, true)

	caller := fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}
	var opened fuse.OpenOut
	code := wfs.Open(make(chan struct{}), &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: stale, Caller: caller}, Flags: syscall.O_WRONLY}, &opened)
	if code != staleStatus() {
		t.Fatalf("open of the vanished name's inode: %v, want %v", code, staleStatus())
	}
	if _, found := wfs.inodeToPath.GetInode("/dir/0115.json.tmp-7"); found {
		t.Fatal("the vanished name still maps to the stale inode")
	}
	if !wfs.inodeToPath.HasInode(stale) {
		t.Fatal("the inode the kernel holds was dropped before its forget")
	}
	var attr fuse.AttrOut
	if code := wfs.GetAttr(make(chan struct{}), &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: stale}}, &attr); code != staleStatus() {
		t.Fatalf("getattr of the stale inode: %v, want %v", code, staleStatus())
	}

	// The kernel looks the name up again, finds nothing and creates it: the
	// new file gets an inode of its own.
	var out fuse.CreateOut
	if code := wfs.Create(make(chan struct{}), &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: dirInode, Caller: caller}, Flags: syscall.O_WRONLY | syscall.O_CREAT | syscall.O_TRUNC, Mode: 0o644}, "0115.json.tmp-7", &out); code != fuse.OK {
		t.Fatalf("create after ESTALE: %v", code)
	}
	if out.NodeId == stale {
		t.Fatal("the new file took the vanished one's inode")
	}
	fh := wfs.GetHandle(FileHandleId(out.Fh))
	if got := fh.GetEntry().GetEntry().GetAttributes().GetInode(); got != out.NodeId {
		t.Fatalf("new file's entry names inode %d, the kernel knows it as %d", got, out.NodeId)
	}
	wfs.ReleaseHandle(fh.fh)
}

// A stat of the inode, as the first request after the file went away, gets
// ESTALE and drops the name too.
func TestGetAttrOfVanishedNameAnswersEstale(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	startFakeFiler(t, wfs, &vanishedNameFiler{})
	wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, true)
	const stale = uint64(197923552737547634)
	wfs.inodeToPath.Lookup("/dir/0115.json.tmp-7", 1796393673, false, false, stale, true)

	var attr fuse.AttrOut
	if code := wfs.GetAttr(make(chan struct{}), &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: stale}}, &attr); code != staleStatus() {
		t.Fatalf("getattr of the vanished name's inode: %v, want %v", code, staleStatus())
	}
	if _, found := wfs.inodeToPath.GetInode("/dir/0115.json.tmp-7"); found {
		t.Fatal("the vanished name still maps to the stale inode")
	}
}

// An open handle owns its inode's name: a lookup that finds the name gone on
// the filer leaves it mapped while a handle holds the inode.
func TestVanishedNameStaysWhileAHandleHoldsIt(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	startFakeFiler(t, wfs, &vanishedNameFiler{})
	wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, true)
	inode := wfs.inodeToPath.Lookup("/dir/open.json", 1, false, false, 777, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, &filer_pb.Entry{Name: "open.json", Attributes: &filer_pb.FuseAttributes{Inode: 777, FileMode: 0100644}}, 0, 0)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	if _, _, code := wfs.lookupEntry(context.Background(), "/dir/open.json"); code != fuse.ENOENT {
		t.Fatalf("lookup: %v, want ENOENT", code)
	}
	if got, found := wfs.inodeToPath.GetInode("/dir/open.json"); !found || got != inode {
		t.Fatalf("name mapped to %d (%v), want the open handle's %d kept", got, found, inode)
	}
}

// A rename that gives the name to another inode while the lookup is in flight
// leaves that inode's name alone: the filer's not-found answer was about the
// name as it was.
func TestVanishedNameKeepsAnInodeRenamedInMeanwhile(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	fake := &vanishedNameFiler{}
	startFakeFiler(t, wfs, fake)
	wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, true)
	const stale, movedIn = uint64(197923552737547634), uint64(4242)
	wfs.inodeToPath.Lookup("/dir/0115.json.tmp-7", 1796393673, false, false, stale, true)
	wfs.inodeToPath.Lookup("/dir/other", 1796393673, true, false, movedIn, true)
	fake.duringLookup = func() {
		fake.duringLookup = nil
		wfs.inodeToPath.MovePath("/dir/other", "/dir/0115.json.tmp-7")
	}
	if _, _, code := wfs.lookupEntry(context.Background(), "/dir/0115.json.tmp-7"); code != fuse.ENOENT {
		t.Fatalf("lookup: %v, want ENOENT", code)
	}
	if got, found := wfs.inodeToPath.GetInode("/dir/0115.json.tmp-7"); !found || got != movedIn {
		t.Fatalf("name mapped to %d (%v), want the inode renamed in meanwhile, %d", got, found, movedIn)
	}
}
