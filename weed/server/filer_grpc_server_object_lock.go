package weed_server

import (
	"context"
	"errors"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// These name no path: callers look for other errors in their text. sw-client
// tells errObjectLocked from other refusals by "Object Lock".
var (
	errObjectLocked = status.Error(codes.FailedPrecondition, "the entry is or holds an object under Object Lock")
	errWriteOnce    = status.Error(codes.FailedPrecondition, constants.ErrMsgHoldsWriteOnce)
)

// checkObjectUnlocked refuses a change of the entry at p that is under Object
// Lock or, with subtree, holds an entry that is. The caller has p locked, so no
// write of this filer lands below p between the check and the change.
func (fs *FilerServer) checkObjectUnlocked(ctx context.Context, p util.FullPath, subtree bool) error {
	entry, err := fs.filer.FindEntryWithoutRemoteFetch(ctx, p)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	now := time.Now()
	// as in the gateways, a delete marker asked for by its name is not protected
	if string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) != "true" &&
		s3_objectlock.EntryHasActiveLock(&filer_pb.Entry{Extended: entry.Extended}, now) {
		return errObjectLocked
	}
	if !subtree || !entry.IsDirectory() ||
		fs.filer.IsBucket(entry) && !s3_objectlock.IsObjectLockEnabled(&filer_pb.Entry{Extended: entry.Extended}) {
		return nil
	}
	locked, err := fs.anyEntryUnder(ctx, p, func(util.FullPath) bool { return true }, func(sub *filer.Entry) bool {
		dir, _ := sub.FullPath.DirAndName()
		return s3_objectlock.ListedEntryHasActiveLock(dir, &filer_pb.Entry{IsDirectory: sub.IsDirectory(), Extended: sub.Extended}, now)
	})
	if err != nil {
		return err
	}
	if locked {
		return errObjectLocked
	}
	return nil
}
