//go:build !freebsd

package mount

import (
	"context"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// slowAnswer has a filer take a moment to answer a request, during which the
// program that made it gets a signal.
type slowAnswer struct {
	cancel chan struct{}
}

func (s slowAnswer) wait(ctx context.Context) {
	select {
	case <-s.cancel:
	default:
		close(s.cancel)
	}
	select {
	case <-ctx.Done():
	case <-time.After(20 * time.Millisecond):
	}
}

// slowFiler looks names up, slowly.
type slowFiler struct {
	*hardLinkFiler
	slowAnswer
}

func (f *slowFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.wait(ctx)
	return f.hardLinkFiler.LookupDirectoryEntry(ctx, req)
}

// slowListingFilerServer lists names, slowly.
type slowListingFilerServer struct {
	listingFilerServer
	slowAnswer
}

func (s *slowListingFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	s.wait(stream.Context())
	return s.listingFilerServer.ListEntries(req, stream)
}

// A program goes on after a signal that it handles, and few try a file operation
// again that failed with EINTR: most are not documented to. A signal that comes
// while the filer answers must not fail any.
func TestSignalFailsNoRequest(t *testing.T) {
	const file, link = 43, 44
	at := func(inode uint64) fuse.InHeader {
		header := rootCaller()
		header.NodeId = inode
		return header
	}
	for name, request := range map[string]func(wfs *WFS, cancel <-chan struct{}) fuse.Status{
		"look up": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			header := rootCaller()
			return wfs.Lookup(cancel, &header, "file", &fuse.EntryOut{})
		},
		"stat": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			return wfs.GetAttr(cancel, &fuse.GetAttrIn{InHeader: at(file)}, &fuse.AttrOut{})
		},
		"access": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			return wfs.Access(cancel, &fuse.AccessIn{InHeader: at(file), Mask: fuse.R_OK})
		},
		"open": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			var out fuse.OpenOut
			defer func() { wfs.ReleaseHandle(FileHandleId(out.Fh)) }()
			return wfs.Open(cancel, &fuse.OpenIn{InHeader: at(file), Flags: syscall.O_RDONLY}, &out)
		},
		"chmod": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			return wfs.SetAttr(cancel, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: at(file), Valid: fuse.FATTR_MODE, Mode: 0o640}}, &fuse.AttrOut{})
		},
		"list the attributes": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			header := at(file)
			_, code := wfs.ListXAttr(cancel, &header, make([]byte, 100))
			return code
		},
		"read a symlink": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			header := at(link)
			_, code := wfs.Readlink(cancel, &header)
			return code
		},
		"link": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			return wfs.Link(cancel, &fuse.LinkIn{InHeader: rootCaller(), Oldnodeid: file}, "hard link", &fuse.EntryOut{})
		},
		"rename": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			return wfs.Rename(cancel, &fuse.RenameIn{InHeader: rootCaller(), Newdir: 1}, "file", "renamed")
		},
		"unlink": func(wfs *WFS, cancel <-chan struct{}) fuse.Status {
			header := rootCaller()
			return wfs.Unlink(cancel, &header, "file")
		},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, store, _, _ := openPeerUnlinkTestFile(t)
			wfs.openMtimeCache = map[uint64][2]int64{}
			attributes := func(inode uint64, mode uint32, target string) *filer_pb.FuseAttributes {
				return &filer_pb.FuseAttributes{Inode: inode, FileMode: mode, SymlinkTarget: target, Uid: 2000, Gid: 20, Crtime: 1}
			}
			store.mu.Lock()
			store.store(&filer_pb.Entry{Name: "file", Attributes: attributes(file, 0o600, "")})
			store.store(&filer_pb.Entry{Name: "link", Attributes: attributes(link, uint32(os.ModeSymlink|0o777), "file")})
			store.mu.Unlock()
			wfs.inodeToPath.Lookup("/file", 1, false, false, file, true)
			wfs.inodeToPath.Lookup("/link", 1, false, false, link, true)
			fake := &slowFiler{store, slowAnswer{cancel: make(chan struct{})}}
			startFakeFiler(t, wfs, fake)

			if code := request(wfs, fake.cancel); code != fuse.OK {
				t.Errorf("%s: %v", name, code)
			}
			select {
			case <-fake.cancel:
			default:
				t.Error("the filer was not asked, so no signal came")
			}
		})
	}
	t.Run("list a directory", func(t *testing.T) {
		wfs := newPagingWFS(t, "/d", nil, 0)
		fake := &slowListingFilerServer{listingFilerServer{names: []string{"a", "b"}}, slowAnswer{cancel: make(chan struct{})}}
		startFakeFiler(t, wfs, fake)
		dir, _ := wfs.inodeToPath.GetInode("/d")
		wfs.inodeToPath.MarkDirectoryReadThrough("/d", time.Now())
		id, _ := wfs.AcquireDirectoryHandle()
		defer wfs.ReleaseDirectoryHandle(id)
		list := fuse.NewDirEntryList(make([]byte, 4096), 0)
		if code := wfs.ReadDir(fake.cancel, &fuse.ReadIn{InHeader: at(dir), Fh: uint64(id), Size: 4096}, list); code != fuse.OK {
			t.Errorf("list: %v", code)
		}
	})
	t.Run("statfs", func(t *testing.T) {
		wfs := newPagingWFS(t, "/", nil, 0)
		fake := &statsFiler{total: 1 << 30, release: make(chan struct{})}
		startFakeFiler(t, wfs, fake)
		cancel, answered := make(chan struct{}), make(chan fuse.Status, 1)
		var out fuse.StatfsOut
		go func() { answered <- wfs.StatFs(cancel, &fuse.InHeader{}, &out) }()
		waitUntil(t, "statfs to ask the filer", func() bool { return fake.calls.Load() > 0 })
		close(cancel)
		time.Sleep(20 * time.Millisecond)
		close(fake.release)
		if code := <-answered; code != fuse.OK || out.Blocks != (1<<30)/blockSize {
			t.Errorf("statfs: %v with %d blocks", code, out.Blocks)
		}
	})
}

// lockFiler answers calls for a lock, slowly.
type lockFiler struct {
	*hardLinkFiler
	slowAnswer
	granted bool
	calls   atomic.Int32
}

func (f *lockFiler) PosixLock(ctx context.Context, _ *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
	f.calls.Add(1)
	f.wait(ctx)
	return &filer_pb.PosixLockResponse{Granted: f.granted}, nil
}

// A lock that the filer grants is the program's, although a signal came while
// the filer did so. Given up on, it would stay with the filer, held by nobody.
func TestSignalDuringALockCall(t *testing.T) {
	for _, c := range []struct {
		name    string
		granted bool
		request func(wfs *WFS, cancel <-chan struct{}, in *fuse.LkIn) fuse.Status
		want    fuse.Status
	}{
		{"asked for", false, func(wfs *WFS, cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
			return wfs.routedGetLk(cancel, in, &fuse.LkOut{})
		}, fuse.OK},
		{"tried and granted", true, (*WFS).routedSetLk, fuse.OK},
		{"tried and refused", false, (*WFS).routedSetLk, fuse.EAGAIN},
		{"waited for and granted", true, (*WFS).routedSetLkw, fuse.OK},
		{"waited for and refused", false, (*WFS).routedSetLkw, fuse.EINTR},
	} {
		t.Run(c.name, func(t *testing.T) {
			wfs, store, _, inode := openPeerUnlinkTestFile(t)
			wfs.posixHint, wfs.posixOwn = newPosixLockHint(), posixlock.NewManager()
			fake := &lockFiler{hardLinkFiler: store, slowAnswer: slowAnswer{cancel: make(chan struct{})}, granted: c.granted}
			startFakeFiler(t, wfs, fake)
			in := &fuse.LkIn{InHeader: rootCaller(), Owner: 7, Lk: fuse.FileLock{End: 99, Typ: f_WRLCK, Pid: 7}}
			in.NodeId = inode
			if got := c.request(wfs, fake.cancel, in); got != c.want {
				t.Errorf("%v, want %v", got, c.want)
			}
			if calls := fake.calls.Load(); calls != 1 {
				t.Errorf("%d calls, want 1", calls)
			}
			if held := wfs.posixHint.has(inode, 7); held != (c.granted && c.want == fuse.OK) {
				t.Errorf("the mount holds the lock: %v", held)
			}
		})
	}
}

// A request that is stuck still ends some time after its program was interrupted,
// which may have been to end it.
func TestInterruptedRequestEndsAfterTheGrace(t *testing.T) {
	const grace = 100 * time.Millisecond
	endInterrupted(t, grace)
	wfs := newPagingWFS(t, "/", nil, 0)
	fake := &statsFiler{release: make(chan struct{})}
	startFakeFiler(t, wfs, fake)
	defer close(fake.release)
	cancel, ended := make(chan struct{}), make(chan fuse.Status, 1)
	ctx, done := ctxFromCancel(cancel)
	defer done()
	go func() { ended <- wfs.StatFs(cancel, &fuse.InHeader{}, &fuse.StatfsOut{}) }()
	select {
	case <-ctx.Done():
		t.Fatal("the request ended before it was interrupted")
	case code := <-ended:
		t.Fatalf("statfs without an answer: %v", code)
	case <-time.After(2 * grace):
	}
	start := time.Now()
	close(cancel)
	for range 2 {
		select {
		case <-ctx.Done():
			ctx = context.Background()
		case code := <-ended:
			if code != fuse.EINTR {
				t.Errorf("statfs: %v, want EINTR", code)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("the request goes on")
		}
		if took := time.Since(start); took < grace {
			t.Errorf("the request ended %v after the interrupt, want %v", took, grace)
		}
	}
}

// stuckLockFiler answers no call for a lock.
type stuckLockFiler struct {
	*hardLinkFiler
	asked chan struct{}
}

func (f *stuckLockFiler) PosixLock(ctx context.Context, _ *filer_pb.PosixLockRequest) (*filer_pb.PosixLockResponse, error) {
	close(f.asked)
	<-ctx.Done()
	return nil, ctx.Err()
}

// A call for a lock that the filer does not answer ends with EINTR once its
// program was interrupted, as the wait for a lock does.
func TestStuckLockCallEndsInterrupted(t *testing.T) {
	endInterrupted(t, 0)
	for name, request := range map[string]func(wfs *WFS, cancel <-chan struct{}, in *fuse.LkIn) fuse.Status{
		"asked for": func(wfs *WFS, cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
			return wfs.routedGetLk(cancel, in, &fuse.LkOut{})
		},
		"tried": (*WFS).routedSetLk,
	} {
		t.Run(name, func(t *testing.T) {
			wfs, store, _, inode := openPeerUnlinkTestFile(t)
			wfs.posixHint, wfs.posixOwn = newPosixLockHint(), posixlock.NewManager()
			fake := &stuckLockFiler{hardLinkFiler: store, asked: make(chan struct{})}
			startFakeFiler(t, wfs, fake)
			in := &fuse.LkIn{InHeader: rootCaller(), Owner: 7, Lk: fuse.FileLock{End: 99, Typ: f_WRLCK, Pid: 7}}
			in.NodeId = inode
			cancel := make(chan struct{})
			go func() {
				<-fake.asked
				close(cancel)
			}()
			if got := request(wfs, cancel, in); got != fuse.EINTR {
				t.Errorf("%v, want EINTR", got)
			}
		})
	}
}
