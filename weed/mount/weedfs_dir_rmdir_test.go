package mount

import (
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// refusingDeleteFiler refuses every delete in its response, as a filer does
// when its store fails the delete.
type refusingDeleteFiler struct {
	stickyDirFiler
	refusal string
}

func (f refusingDeleteFiler) DeleteEntry(context.Context, *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	return &filer_pb.DeleteEntryResponse{Error: f.refusal}, nil
}

// A filer answers the delete of a missing entry as done, so a delete it
// refuses left the directory in place. rm -rf and shutil.rmtree take ENOENT
// for a directory someone else removed and report success.
func TestRmdirRefusedByTheFiler(t *testing.T) {
	for _, tc := range []struct {
		refusal string
		want    fuse.Status
	}{
		{"store write failed", fuse.EIO},
		{filer.MsgFailDelNonEmptyFolder + " /d/sub", fuse.Status(syscall.ENOTEMPTY)},
	} {
		t.Run(tc.refusal, func(t *testing.T) {
			wfs, _ := newCreateTestWFS(t)
			fake := &renameRaceFiler{entries: map[util.FullPath]*filer_pb.Entry{}}
			startFakeFiler(t, wfs, refusingDeleteFiler{stickyDirFiler{fake}, tc.refusal})
			for _, p := range []util.FullPath{"/d", "/d/sub"} {
				fake.entries[p] = &filer_pb.Entry{
					Name:        p.Name(),
					IsDirectory: true,
					Attributes:  &filer_pb.FuseAttributes{FileMode: 0o755 | 1<<31, Mtime: 1, Crtime: 1},
				}
			}
			dir := wfs.inodeToPath.Lookup("/d", time.Now().Unix(), true, false, 0, true)
			header := callerHeader(dir, 0, 0)

			if code := wfs.Rmdir(make(chan struct{}), &header, "sub"); code != tc.want {
				t.Fatalf("Rmdir = %v, want %v", code, tc.want)
			}
		})
	}
}

// Removing a directory forgets its change waiting for a save: a directory made
// at its name in the same second can be given its inode. The directory, still
// open, keeps showing the change's times.
func TestRmdirDropsTheDirectoryTimesOfTheDirectory(t *testing.T) {
	wfs, _ := newCreateTestWFS(t)
	fake := &renameRaceFiler{entries: map[util.FullPath]*filer_pb.Entry{}}
	startFakeFiler(t, wfs, stickyDirFiler{fake})
	for _, p := range []util.FullPath{"/d", "/d/sub"} {
		fake.entries[p] = &filer_pb.Entry{
			Name:        p.Name(),
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{FileMode: 0o755 | 1<<31, Mtime: 1, Crtime: 1},
		}
	}
	saved := make(chan uint64, 16)
	wfs.dirTimes = newDirTimes(func(inode uint64, _ util.FullPath, _ time.Time) { saved <- inode }, time.Hour)
	dir := wfs.inodeToPath.Lookup("/d", time.Now().Unix(), true, false, 0, true)
	sub := wfs.inodeToPath.Lookup("/d/sub", time.Now().Unix(), true, false, 0, true)
	changed := time.Now()
	wfs.dirTimes.touch(sub, "/d/sub", changed)

	header := callerHeader(dir, 0, 0)
	if code := wfs.Rmdir(make(chan struct{}), &header, "sub"); code != fuse.OK {
		t.Fatalf("Rmdir = %v", code)
	}
	in := &fuse.GetAttrIn{}
	in.NodeId = sub
	var out fuse.AttrOut
	if code := wfs.GetAttr(nil, in, &out); code != fuse.OK {
		t.Fatalf("GetAttr of the open directory: %v", code)
	}
	if out.Mtime != uint64(changed.Unix()) || out.Mtimensec != uint32(changed.Nanosecond()) {
		t.Fatalf("the open directory shows mtime %d.%d, want the change's %d.%d", out.Mtime, out.Mtimensec, changed.Unix(), changed.Nanosecond())
	}
	if err := wfs.dirTimes.saveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	close(saved)
	for inode := range saved {
		if inode == sub {
			t.Fatal("the removed directory's times were saved")
		}
	}
}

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
	wfs.dirTimes = newDirTimes(wfs.saveDirTimes, time.Hour)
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
	close(fake.release)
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
