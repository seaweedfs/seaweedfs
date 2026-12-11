package mount

import (
	"context"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// heldFileFiler serves one regular file whose -dlm lock another mount holds.
type heldFileFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (heldFileFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name,
		Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: 99, Crtime: 1}}}, nil
}

func (heldFileFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{Error: "lock already owned by other"}, nil
}

// A write open waiting under -dlm for another mount's writer stops when the
// open is interrupted, and leaves no handle behind.
func TestDlmWriteOpenStopsWaitingWhenInterrupted(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.option.DefaultPermissions = true
	startFakeFiler(t, wfs, heldFileFiler{})
	wfs.lockClient = cluster.NewLockClient(wfs.option.GrpcDialOption, wfs.option.FilerAddresses[0])
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), 1, false, false, 0, false)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, _, st := wfs.AcquireHandle(ctx, inode, syscall.O_WRONLY, 0, 0)
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("open returned %v after it was interrupted", elapsed)
	}
	if st != fuse.EINTR {
		t.Fatalf("open = %v, want EINTR", st)
	}
	if _, found := wfs.fhMap.FindFileHandle(inode); found {
		t.Fatal("the interrupted open left its handle")
	}
}
