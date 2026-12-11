package mount

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A create's handle is an unpublished create from the moment anything can
// find it. Create used to set that state after the handle was in the map, and
// an event about the earlier file of the same name applied in between found a
// clean handle with a base. These tests apply such an event exactly when the
// handle becomes visible.

func createForWrite(t *testing.T, wfs *WFS, name string) *FileHandle {
	t.Helper()
	out := &fuse.CreateOut{}
	if code := wfs.Create(make(chan struct{}), &fuse.CreateIn{
		InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1, Gid: 1}}},
		Flags:    syscall.O_WRONLY | syscall.O_CREAT | syscall.O_TRUNC,
		Mode:     0o644,
	}, name, out); code != fuse.OK {
		t.Fatalf("create %s: %v", name, code)
	}
	return wfs.GetHandle(FileHandleId(out.Fh))
}

func applyWhenCreateHandleIsVisible(t *testing.T, apply func(fh *FileHandle)) {
	t.Helper()
	previous := createHandleVisible
	createHandleVisible = apply
	t.Cleanup(func() { createHandleVisible = previous })
}

// An event about an earlier file that records no inode number: its entry,
// chunks included, became the new file's entry, and the new file was then
// published with the earlier file's chunks.
func TestEventAtCreateLeavesTheNewFileEmpty(t *testing.T) {
	wfs, _ := newCreateTestWFS(t)
	const name = "0115.json.tmp-7"
	earlier := &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{FileSize: 218686, FileMode: 0100644},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,earlier", Size: 218686}},
	}
	applyWhenCreateHandleIsVisible(t, func(fh *FileHandle) {
		wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: util.FullPath("/").Child(name), Entry: earlier, TsNs: 1})
	})
	fh := createForWrite(t, wfs, name)
	defer wfs.ReleaseHandle(fh.fh)
	if entry, base := fh.GetEntry().GetEntry(), fh.baseEntry.Load(); !fh.unpublishedCreate() || base != nil || len(entry.GetChunks()) != 0 || entry.GetAttributes().GetFileSize() != 0 {
		t.Fatalf("new file's handle unpublished=%v base=%v entry=%v, want an empty unpublished create", fh.unpublishedCreate(), base, entry)
	}
}

// The same event with the inode number and creation time a mount stores on
// the files it creates: the new file's handle gave the name up to the earlier
// file and was marked deleted, so its flush stored nothing and returned OK.
func TestEventAtCreateDoesNotDropTheNewFile(t *testing.T) {
	wfs, srv := newCreateTestWFS(t)
	const name = "0115.json.tmp-7"
	earlier := &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{Inode: 8854146469129211641, Crtime: 1796392775, FileSize: 218686, FileMode: 0100644},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,earlier", Size: 218686}},
	}
	applyWhenCreateHandleIsVisible(t, func(fh *FileHandle) {
		wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: util.FullPath("/").Child(name), Entry: earlier, TsNs: 1, Inode: earlier.Attributes.Inode, Crtime: earlier.Attributes.Crtime})
	})
	fh := createForWrite(t, wfs, name)
	defer wfs.ReleaseHandle(fh.fh)
	if fh.isDeleted {
		t.Fatal("new file's handle marked deleted by an event about the earlier file")
	}
	if code := wfs.doFlush(context.Background(), fh, 1, 1, false, 0); code != fuse.OK {
		t.Fatalf("flush: %v", code)
	}
	srv.mu.Lock()
	stored := srv.lastEntry
	srv.mu.Unlock()
	if stored.GetName() != name || len(stored.GetChunks()) != 0 {
		t.Fatalf("filer got %v, want the new, empty file created", stored)
	}
}

// The same against an event applied concurrently, many times over, for the
// race detector.
func TestCreateExposesItsHandleUnpublished(t *testing.T) {
	wfs, _ := newCreateTestWFS(t)
	earlier := &filer_pb.Entry{
		Name:       "x",
		Attributes: &filer_pb.FuseAttributes{FileSize: 36, FileMode: 0100644},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,earlier", Size: 36}},
	}
	const rounds = 500
	for i := 0; i < rounds; i++ {
		name := fmt.Sprintf("f-%d.tmp", i)
		path := util.FullPath("/").Child(name)
		event := proto.Clone(earlier).(*filer_pb.Entry)
		event.Name = name
		var stop atomic.Bool
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: path, Entry: event, TsNs: 1})
			}
		}()
		fh := createForWrite(t, wfs, name)
		stop.Store(true)
		wg.Wait()
		lock := wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
		entry, base, unpublished := fh.GetEntry().GetEntry(), fh.baseEntry.Load(), fh.unpublishedCreate()
		wfs.fhLockTable.ReleaseLock(fh.fh, lock)
		if !unpublished || base != nil || len(entry.GetChunks()) != 0 || entry.GetAttributes().GetFileSize() != 0 {
			t.Fatalf("round %d: new file's handle unpublished=%v base=%v entry=%v, want an empty unpublished create", i, unpublished, base, entry)
		}
		wfs.ReleaseHandle(fh.fh)
	}
}
