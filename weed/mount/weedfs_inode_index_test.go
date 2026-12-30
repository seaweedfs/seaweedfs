//go:build !freebsd

package mount

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// inodeIndexFiler is hardLinkFiler with the calls of the inode index.
type inodeIndexFiler struct {
	*hardLinkFiler
	old        bool // does not have the calls
	needBucket bool // does not have indexed_from_root
	failLookup error
	indexed    chan *filer_pb.IndexInodesRequest_Item
	fromRoot   atomic.Bool // of the last IndexInodes
}

func (s *inodeIndexFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	resp := &filer_pb.GetFilerConfigurationResponse{}
	if !s.old {
		resp.Capabilities = []string{filer_pb.OfEveryFiler(filer_pb.CapabilityInodeIndex)}
		if !s.needBucket {
			resp.Capabilities = append(resp.Capabilities, filer_pb.OfEveryFiler(filer_pb.CapabilityInodeIndexFromRoot))
		}
	}
	return resp, nil
}

func (s *inodeIndexFiler) IndexInodes(_ context.Context, r *filer_pb.IndexInodesRequest) (*filer_pb.IndexInodesResponse, error) {
	s.fromRoot.Store(r.FromRoot)
	for _, item := range r.Items {
		s.indexed <- item
	}
	return &filer_pb.IndexInodesResponse{}, nil
}

func (s *inodeIndexFiler) LookupInode(_ context.Context, r *filer_pb.LookupInodeRequest) (*filer_pb.LookupInodeResponse, error) {
	if s.old {
		return nil, status.Error(codes.Unimplemented, "unknown method LookupInode")
	}
	if s.failLookup != nil {
		return nil, s.failLookup
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for name := range s.records {
		if entry := s.resolve(name); entry.Attributes.Inode == r.Inode {
			return &filer_pb.LookupInodeResponse{Directory: r.Under, Entry: entry}, nil
		}
	}
	return nil, status.Error(codes.NotFound, "no such inode")
}

func newInodeIndexMount(t *testing.T, export, old bool) (*WFS, *inodeIndexFiler) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerMountRootPath = "/"
	wfs.option.NfsExport, wfs.option.MountMode = export, 0o777
	fake := &inodeIndexFiler{
		hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}},
		old:           old,
		indexed:       make(chan *filer_pb.IndexInodesRequest_Item, 16),
	}
	startFakeFiler(t, wfs, fake)
	wfs.inodeIndexer = &inodeIndexer{send: wfs.sendInodesToIndex}
	return wfs, fake
}

func TestExportedMountIndexesWhatItCreates(t *testing.T) {
	for _, c := range []struct{ export, old, needBucket, want, fromRoot bool }{
		{export: true, want: true, fromRoot: true},
		{export: true, needBucket: true, want: true},
		{export: true, old: true},
		{},
	} {
		wfs, fake := newInodeIndexMount(t, c.export, c.old)
		fake.needBucket = c.needBucket
		root := fuse.InHeader{NodeId: 1}
		if code := wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: root, Mode: 0o755}, "dir", &fuse.EntryOut{}); code != fuse.OK {
			t.Fatalf("mkdir: %v", code)
		}
		if code := wfs.Mknod(nil, &fuse.MknodIn{InHeader: root, Mode: syscall.S_IFREG | 0o644}, "file", &fuse.EntryOut{}); code != fuse.OK {
			t.Fatalf("mknod: %v", code)
		}
		if code := wfs.Symlink(nil, &root, "file", "link", &fuse.EntryOut{}); code != fuse.OK {
			t.Fatalf("symlink: %v", code)
		}
		for _, name := range []string{"dir", "file", "link"} {
			if got := fake.stored(name).Attributes; got.Indexed != c.want || got.IndexedFromRoot != c.fromRoot {
				t.Errorf("%+v: %s indexed %v, from root %v", c, name, got.Indexed, got.IndexedFromRoot)
			}
		}
	}
}

func TestExportedMountIndexesWhatItLooksUp(t *testing.T) {
	names := []string{"from-root", "indexed", "old"}
	for _, c := range []struct {
		root       string
		needBucket bool
		want       []string
	}{{"/", false, names[1:]}, {"/", true, names[2:]}, {"/buckets/b", false, names[2:]}} {
		wfs, fake := newInodeIndexMount(t, true, false)
		wfs.option.FilerMountRootPath, fake.needBucket = c.root, c.needBucket
		for i, name := range names {
			fake.store(&filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Inode: uint64(42 + i), FileMode: 0o600, Crtime: 1, Mtime: 1, Indexed: i < 2, IndexedFromRoot: i < 1}})
			if code := wfs.Lookup(nil, &fuse.InHeader{NodeId: 1}, name, &fuse.EntryOut{}); code != fuse.OK {
				t.Fatalf("lookup %s: %v", name, code)
			}
		}
		for _, want := range c.want {
			select {
			case item := <-fake.indexed:
				if item.Directory != "/" || item.Name != want || item.Inode != uint64(42+slices.Index(names, want)) {
					t.Fatalf("mount of %s: the filer was asked to index %v, want %s", c.root, item, want)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("mount of %s: the filer was not asked to index %s", c.root, want)
			}
		}
		if got, want := fake.fromRoot.Load(), c.root == "/" && !c.needBucket; got != want {
			t.Errorf("mount of %s: indexed from root %v, want %v", c.root, got, want)
		}
	}
}

func TestHandleFromTheInodeIndex(t *testing.T) {
	wfs, fake := newInodeIndexMount(t, true, false)
	fake.store(&filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: 0o600, Crtime: 1, Mtime: 1, Indexed: true}})
	kv := &fakeKv{values: map[string][]byte{}}
	earlier := newExportedHandlesForTest(kv, 9, time.Minute)
	earlier.AcquireHandle(7, "/recorded")
	kv.waitFor(t, 7, "/recorded")
	wfs.exportedHandles = newExportedHandlesForTest(kv, 1, time.Minute)

	var out fuse.EntryOut
	if code := wfs.Lookup(nil, &fuse.InHeader{NodeId: 42}, ".", &out); code != fuse.OK || out.NodeId != 42 {
		t.Fatalf("indexed file: node %d, %v", out.NodeId, code)
	}
	// what a mount of the last release recorded is still found
	if path, code := wfs.exportedPath(context.Background(), 7); code != fuse.OK || path != "/recorded" {
		t.Fatalf("recorded file: %q, %v", path, code)
	}
	if code := wfs.Lookup(nil, &fuse.InHeader{NodeId: 8}, ".", &out); code != fuse.Status(syscall.ESTALE) {
		t.Fatalf("unknown file: %v, want ESTALE", code)
	}
	fake.failLookup = status.Error(codes.Internal, "store unavailable")
	if code := wfs.Lookup(nil, &fuse.InHeader{NodeId: 8}, ".", &out); code != fuse.Status(syscall.ETIMEDOUT) {
		t.Fatalf("filer failure: %v, want ETIMEDOUT", code)
	}
	fake.old = true
	if path, code := wfs.exportedPath(context.Background(), 7); code != fuse.OK || path != "/recorded" {
		t.Fatalf("recorded file of an older filer: %q, %v", path, code)
	}
}

// Of two filers with stores of their own, the one asked first does not have the
// file yet: the handle is good, as the other one finds it.
func TestHandleOfAFileThatOneFilerDoesNotHaveYet(t *testing.T) {
	wfs, behind := newInodeIndexMount(t, true, false)
	ahead := &inodeIndexFiler{hardLinkFiler: &hardLinkFiler{records: map[string]*filer_pb.Entry{}, blobs: map[string]*filer_pb.Entry{}}}
	ahead.store(&filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: 0o600, Crtime: 1, Mtime: 1, Indexed: true}})
	behind.failLookup = status.Error(codes.NotFound, "no indexed file below / has inode 42")
	wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, listenFiler(t, ahead))
	if path, code := wfs.exportedPath(context.Background(), 42); code != fuse.OK || path != "/f" {
		t.Fatalf("file that the other filer has: %q, %v", path, code)
	}
	if _, code := wfs.exportedPath(context.Background(), 8); code != fuse.Status(syscall.ESTALE) {
		t.Fatalf("file that no filer has: %v, want ESTALE", code)
	}
}

// A handle the mount remembers at a name that went stale, as for a file below a
// directory renamed elsewhere, is found again through the index, also when
// another file has the name now and the mount forgot that one there too.
func TestHandleOfARememberedFileMovedAway(t *testing.T) {
	for _, replacement := range []string{"none", "stored", "forgotten"} {
		wfs, fake := newInodeIndexMount(t, true, false)
		wfs.inodeToPath.RetainForgotten(nfsExportForgottenInodes)
		fake.store(&filer_pb.Entry{Name: "moved", Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: 0o600, Crtime: 1, Mtime: 1, Indexed: true}})
		if replacement != "none" {
			fake.store(&filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Inode: 43, FileMode: 0o600, Crtime: 1, Mtime: 1, Indexed: true}})
		}
		inode := wfs.inodeToPath.Lookup("/dir/f", 1, false, false, 42, true)
		wfs.inodeToPath.Forget(inode, 1, nil, nil)
		if replacement == "forgotten" {
			wfs.inodeToPath.Forget(wfs.inodeToPath.Lookup("/dir/f", 1, false, false, 43, true), 1, nil, nil)
		}

		var out fuse.EntryOut
		if code := wfs.Lookup(nil, &fuse.InHeader{NodeId: 42}, ".", &out); code != fuse.OK || out.NodeId != 42 {
			t.Fatalf("replacement %s: node %d, %v", replacement, out.NodeId, code)
		}
		if path, code := wfs.inodeToPath.GetPath(42); code != fuse.OK || path != "/moved" {
			t.Fatalf("replacement %s: path %q, %v", replacement, path, code)
		}
		if replacement == "forgotten" {
			if path, _ := wfs.inodeToPath.GetForgottenPath(43); path != "/dir/f" {
				t.Fatalf("replacement %s: inode 43 retained at %q", replacement, path)
			}
		}
	}
}

// An NFS client's handle of a hard-linked file outlives the only name of it that
// the mount knew.
func TestHandleOfAFileWithAnotherName(t *testing.T) {
	for _, c := range []struct{ export, open bool }{{true, false}, {true, true}, {false, true}} {
		t.Run(fmt.Sprintf("export %v open %v", c.export, c.open), func(t *testing.T) {
			wfs, fake := newInodeIndexMount(t, c.export, false)
			id := []byte("0123456789abcdef\x01")
			for _, name := range []string{"known", "other"} {
				fake.store(&filer_pb.Entry{Name: name, HardLinkId: id, HardLinkCounter: 2, Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: 0o600, Uid: 1000, Crtime: 1, Mtime: 1, FileSize: 7, Indexed: true}})
			}
			var out fuse.EntryOut
			if code := wfs.Lookup(nil, &fuse.InHeader{NodeId: 1}, "known", &out); code != fuse.OK {
				t.Fatalf("lookup: %v", code)
			}
			if c.open {
				_, id, code := wfs.AcquireHandle(context.Background(), out.NodeId, syscall.O_RDWR, 1000, 20)
				if code != fuse.OK {
					t.Fatalf("open: %v", code)
				}
				defer wfs.ReleaseHandle(id)
			}
			attr := func() (uint32, fuse.Status) {
				var attr fuse.AttrOut
				code := wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: out.NodeId}}, &attr)
				return attr.Nlink, code
			}
			unlinkInRoot(t, wfs, "known")
			links, code := attr()
			if !c.export {
				if code != fuse.OK || links != 0 {
					t.Fatalf("not exported: %d links, %v", links, code)
				}
				return
			}
			if code != fuse.OK || links != 1 {
				t.Fatalf("one name left: %d links, %v", links, code)
			}
			if path, code := wfs.inodeToPath.GetPath(out.NodeId); code != fuse.OK || path != "/other" {
				t.Fatalf("the file is at %q, %v", path, code)
			}
			unlinkInRoot(t, wfs, "other")
			links, code = attr()
			if c.open && (code != fuse.OK || links != 0) || !c.open && code == fuse.OK {
				t.Fatalf("no name left: %d links, %v", links, code)
			}
			fake.failLookup = status.Error(codes.Unavailable, "no filer")
			if _, code = attr(); !c.open && code != fuse.Status(syscall.ETIMEDOUT) {
				t.Fatalf("filer failure: %v, want ETIMEDOUT", code)
			}
		})
	}
}

func TestExportedHandlesNotRecordedWhenIndexed(t *testing.T) {
	for _, c := range []struct {
		root                  string
		old, needBucket, want bool
	}{
		{root: "/buckets/b"}, {root: "/buckets/b", needBucket: true}, {root: "/buckets/b", old: true, want: true},
		{root: "/data"}, {root: "/buckets"}, {root: "/"},
		{root: "/buckets", needBucket: true, want: true}, {root: "/", needBucket: true, want: true},
	} {
		wfs, fake := newInodeIndexMount(t, true, c.old)
		wfs.option.FilerMountRootPath, fake.needBucket = c.root, c.needBucket
		h := newExportedHandlesForTest(&fakeKv{values: map[string][]byte{}}, 1, time.Minute)
		h.unneeded = wfs.indexesEveryInode
		h.AcquireHandle(7, util.FullPath(c.root).Child("f"))
		h.mu.Lock()
		recorded := h.opens[7] > 0
		h.mu.Unlock()
		if recorded != c.want {
			t.Errorf("%+v: recorded %v", c, recorded)
		}
		h.ReleaseHandle(7)
	}
}

func TestInodeIndexerWaitsAndRetries(t *testing.T) {
	var mu sync.Mutex
	got, failures := map[uint64]string{}, 1
	hold := make(chan struct{})
	x := &inodeIndexer{send: func(items []*filer_pb.IndexInodesRequest_Item) error {
		<-hold
		mu.Lock()
		defer mu.Unlock()
		if failures > 0 {
			failures--
			return errors.New("no filer")
		}
		if len(items) > inodeIndexBatch {
			t.Errorf("%d items in a call", len(items))
		}
		for _, item := range items {
			got[item.Inode] = item.Name
		}
		return nil
	}}
	want := maxInodesToIndex + inodeIndexBatch
	x.add(context.Background(), 1, "/1")
	for i := 2; ; i++ {
		x.mu.Lock()
		full := len(x.pending) >= maxInodesToIndex
		x.mu.Unlock()
		if full {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			x.add(ctx, 1<<40, "/given-up")
			cancel()
			close(hold)
			for ; i <= want; i++ {
				x.add(context.Background(), uint64(i), util.FullPath(fmt.Sprintf("/%d", i)))
			}
			break
		}
		x.add(context.Background(), uint64(i), util.FullPath(fmt.Sprintf("/%d", i)))
	}
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		mu.Lock()
		n, gaveUp := len(got), got[1<<40]
		mu.Unlock()
		if gaveUp != "" {
			t.Fatal("indexed a file its lookup gave up on")
		}
		if n == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d files were indexed", n, want)
		}
	}
}
