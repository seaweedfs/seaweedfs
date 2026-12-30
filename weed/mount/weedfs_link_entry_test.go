//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// linkEntrySource is cachedLinkSource on a filer that has LinkEntry.
func linkEntrySource(t *testing.T, links int32) (*WFS, *hardLinkFiler, uint64) {
	t.Helper()
	wfs, fake, inode := cachedLinkSource(t, links)
	fake.linksEntries = true
	wfs.filerCapsNow.Store(nil)
	return wfs, fake, inode
}

// A link is one call, also of a file that another mount changed unseen, and
// the reply and the cache have what the filer stored.
func TestLinkThroughTheFiler(t *testing.T) {
	for _, links := range []int32{1, 2} {
		for _, changed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d names, changed %v", links, changed), func(t *testing.T) {
				wfs, fake, source := linkEntrySource(t, links)
				key, size := uint64(1), uint64(100)
				if changed {
					fake.peerStores("tmp", 7)
					key, size = 7, 200
				}
				out, code := linkStatus(wfs, source, "final")
				if code != fuse.OK {
					t.Fatalf("link: %v", code)
				}
				wantFile(t, fake, "tmp", key, links+1)
				wantFile(t, fake, "final", key, links+1)
				if out.NodeId != source || out.Attr.Size != size || out.Attr.Nlink != uint32(links+1) || out.Attr.Uid != 1000 {
					t.Errorf("the reply has node %d, size %d, %d links and uid %d", out.NodeId, out.Attr.Size, out.Attr.Nlink, out.Attr.Uid)
				}
				for _, path := range []util.FullPath{"/tmp", "/final"} {
					if cached := cachedLink(t, wfs, path); cached.FileSize != size || cached.HardLinkCounter != links+1 || cached.Attr.Uid != 1000 {
						t.Errorf("%s is cached with size %d, %d links and uid %d", path, cached.FileSize, cached.HardLinkCounter, cached.Attr.Uid)
					}
				}
				if fake.links != 1 || fake.updates != 1 || fake.creates != 1 || fake.lookups != int(links-1) {
					t.Errorf("%d links, %d updates, %d creates, %d lookups", fake.links, fake.updates, fake.creates, fake.lookups)
				}
			})
		}
	}
}

func TestLinkThroughTheFilerRefused(t *testing.T) {
	t.Run("another file has the source's name", func(t *testing.T) {
		wfs, fake, source := linkEntrySource(t, 1)
		fake.store(&filer_pb.Entry{Name: "tmp", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600, Mtime: 9}})
		if _, code := linkStatus(wfs, source, "final"); code != fuse.Status(syscall.ESTALE) {
			t.Fatalf("link: %v, want ESTALE", code)
		}
		if cached := cachedLink(t, wfs, "/tmp"); cached.Attr.Inode != 77 {
			t.Errorf("the cache still has inode %d at the name", cached.Attr.Inode)
		}
	})
	t.Run("the source is gone", func(t *testing.T) {
		wfs, fake, source := linkEntrySource(t, 1)
		delete(fake.records, "tmp")
		if _, code := linkStatus(wfs, source, "final"); code != staleStatus() {
			t.Fatalf("link: %v, want %v", code, staleStatus())
		}
	})
	t.Run("the new name is taken", func(t *testing.T) {
		wfs, fake, source := linkEntrySource(t, 2)
		fake.store(&filer_pb.Entry{Name: "final", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0o600}})
		if _, code := linkStatus(wfs, source, "final"); code != fuse.Status(syscall.EEXIST) {
			t.Fatalf("link: %v, want EEXIST", code)
		}
		wantFile(t, fake, "tmp", 1, 2)
	})
}

func TestLinkThroughTheFilerWhoseAnswerWasLost(t *testing.T) {
	for _, links := range []int32{1, 2} {
		for _, sourceUnread := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d names, source unread %v", links, sourceUnread), func(t *testing.T) {
				wfs, fake, source := linkEntrySource(t, links)
				fake.loseLinkAnswer = true
				if sourceUnread {
					fake.failName, fake.failLookups, fake.deleted = "tmp", 1, true
				}
				out, code := linkStatus(wfs, source, "final")
				if code != fuse.OK || out.Attr.Nlink != uint32(links+1) {
					t.Fatalf("link: %v with %d names", code, out.Attr.Nlink)
				}
				if fake.loseLinkAnswer || fake.failLookups > 0 && sourceUnread {
					t.Fatal("no answer was lost")
				}
				wantFile(t, fake, "final", 1, links+1)
				if code := wfs.Unlink(make(chan struct{}), &fuse.InHeader{NodeId: 1}, "tmp"); code != fuse.OK {
					t.Fatalf("unlink: %v", code)
				}
				if left, _, code := wfs.maybeLoadEntry(context.Background(), "/final"); code != fuse.OK || left.HardLinkCounter != links {
					t.Errorf("%v, %d names left, want %d", code, left.GetHardLinkCounter(), links)
				}
			})
		}
	}
}

// The open handle takes the link in local ids, also under a map whose local
// ids are filer ids as well.
func TestLinkThroughTheFilerUpdatesTheOpenHandle(t *testing.T) {
	wfs, fake, source := linkEntrySource(t, 1)
	mapper, err := meta_cache.NewUidGidMapper("1000:2000,2000:1000", "")
	if err != nil {
		t.Fatal(err)
	}
	wfs.option.UidGidMapper = mapper
	stored := fake.stored("tmp")
	wfs.mapPbIdFromFilerToLocal(stored)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, source, stored, stored.CommitTsNs, 0)
	t.Cleanup(func() { fh.dirtyPages.Destroy() })
	fh.RememberPath("/tmp")
	out, code := linkStatus(wfs, source, "final")
	if code != fuse.OK || out.Attr.Uid != 1000 {
		t.Fatalf("link: %v, uid %d", code, out.Attr.Uid)
	}
	entry := fh.GetEntry()
	entry.RLock()
	defer entry.RUnlock()
	if id := fake.stored("tmp").HardLinkId; len(id) == 0 || string(entry.Entry.HardLinkId) != string(id) || entry.Entry.Attributes.Uid != 1000 {
		t.Errorf("the handle has link %x and uid %d, want link %x and uid 1000", entry.Entry.HardLinkId, entry.Entry.Attributes.Uid, id)
	}
}

type olderLinkFiler struct {
	*hardLinkFiler
}

func (olderLinkFiler) LinkEntry(context.Context, *filer_pb.LinkEntryRequest) (*filer_pb.LinkEntryResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unknown method LinkEntry")
}

// The filer was replaced by an older one since it told what it has.
func TestLinkThroughAFilerThatHasLinkEntryNoMore(t *testing.T) {
	wfs, fake, source := linkEntrySource(t, 1)
	startFakeFiler(t, wfs, olderLinkFiler{fake})
	if _, code := linkStatus(wfs, source, "final"); code != fuse.OK {
		t.Fatalf("link: %v", code)
	}
	wantFile(t, fake, "final", 1, 2)
}
