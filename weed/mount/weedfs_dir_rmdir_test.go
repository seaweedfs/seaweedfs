package mount

import (
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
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
		{constants.ErrMsgOperationNotPermitted, fuse.EPERM},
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

// A file that became write-once on another mount stays, with the same code as one
// this mount knows to be write-once.
func TestUnlinkRefusedByTheFiler(t *testing.T) {
	for refusal, want := range map[string]fuse.Status{
		"store write failed":                  fuse.EIO,
		constants.ErrMsgOperationNotPermitted: fuse.EPERM,
	} {
		t.Run(refusal, func(t *testing.T) {
			wfs, _ := newCreateTestWFS(t)
			fake := &renameRaceFiler{entries: map[util.FullPath]*filer_pb.Entry{
				"/d":   {Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0o755 | 1<<31, Mtime: 1, Crtime: 1}},
				"/d/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0o444, Mtime: 1, Crtime: 1}},
			}}
			startFakeFiler(t, wfs, refusingDeleteFiler{stickyDirFiler{fake}, refusal})
			dir := wfs.inodeToPath.Lookup("/d", time.Now().Unix(), true, false, 0, true)
			header := callerHeader(dir, 0, 0)
			if code := wfs.Unlink(make(chan struct{}), &header, "f"); code != want {
				t.Fatalf("Unlink = %v, want %v", code, want)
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
	wfs.filerCapsNow.Store(&filerCapabilities{names: []string{filer_pb.OfEveryFiler(filer_pb.CapabilityRenameRunsAgain)}, readAt: time.Now()})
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
