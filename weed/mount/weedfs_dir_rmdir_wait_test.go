//go:build !freebsd

package mount

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// lateUpdateFiler stores an update it found the entry for once the test lets
// it go. A delete meanwhile does not stop it: the two went to filers that
// share no lock.
type lateUpdateFiler struct {
	*exclusiveCreateFiler
	updating, deleted, release chan struct{}
}

func (f lateUpdateFiler) UpdateEntry(_ context.Context, r *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	p := util.NewFullPath(r.Directory, r.Entry.Name)
	if f.stored(p) == nil {
		return nil, status.Errorf(codes.NotFound, "not found %s", p)
	}
	close(f.updating)
	select {
	case <-f.deleted:
	case <-f.release:
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[p] = r.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f lateUpdateFiler) DeleteEntry(_ context.Context, r *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.entries, util.NewFullPath(r.Directory, r.Name))
	close(f.deleted)
	return &filer_pb.DeleteEntryResponse{}, nil
}

// A directory is removed while its times are being saved. The save does not
// bring it back.
func TestRmdirWaitsForTheSaveOfTheDirectoryTimes(t *testing.T) {
	fake := lateUpdateFiler{newExclusiveCreateFiler(), make(chan struct{}), make(chan struct{}), make(chan struct{})}
	wfs, _ := newCreateTestWFS(t)
	startFakeFiler(t, wfs, fake)
	release := sync.OnceFunc(func() { close(fake.release) })
	t.Cleanup(release)
	wfs.dirTimes = newDirTimes(wfs.saveDirTimesHeld, time.Hour)
	wfs.filerCapsNow.Store(&filerCapabilities{names: []string{filer_pb.OfEveryFiler(filer_pb.CapabilityRenameRunsAgain)}, readAt: time.Now()})
	if code := wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: 1}, Mode: 0o755}, "dir", &fuse.EntryOut{}); code != fuse.OK {
		t.Fatalf("Mkdir = %v", code)
	}
	wfs.touchDirMtimeCtimeBest("/dir")
	saved := make(chan error, 1)
	go func() { saved <- wfs.dirTimes.saveNow(context.Background()) }()
	select {
	case <-fake.updating:
	case err := <-saved:
		t.Fatalf("the times were not sent to the filer: %v", err)
	}

	removed := make(chan fuse.Status, 1)
	go func() { removed <- wfs.Rmdir(nil, &fuse.InHeader{NodeId: 1}, "dir") }()
	waitAttributeReadFrame(t, ".Rmdir(", ".lockMetadataPublication(")
	release()
	if code := <-removed; code != fuse.OK {
		t.Fatalf("Rmdir = %v", code)
	}
	if err := <-saved; err != nil {
		t.Fatal(err)
	}
	if fake.stored("/dir") != nil {
		t.Error("the filer has the removed directory again")
	}
}
