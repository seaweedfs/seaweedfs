package mount

import (
	"context"
	"fmt"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// An append whose reply is lost may be in the file or not. Sent again to a filer
// that takes it for a new one, it could be there twice, so it was given up with
// an error. Filers restart, and a machine that was suspended finds its
// connections gone, so that is a record lost at an ordinary moment.
//
// A resend carries its chunks in resend_chunks with the top-level ids of the
// base it was first sent over, and chunks empty. The filer that stores it looks
// for the record and the base under its locks: it adds only the record's
// missing chunks, or refuses while the base is gone (rewritten since, the record
// may be there under new ids). Only resend_checked in its reply says it did: a
// filer without the check stored nothing, and the record is given up as before.
// When no attempt gets an answer the flush fails and the handle keeps the
// record: its next flush sends it again.
//
// A filer that says it got no lock stored nothing: what follows such an answer
// alone is not a resend but the first send again, over the file as it is then.

const appendResendAttempts = 8

var appendResendPause = 100 * time.Millisecond // doubles up to 20 times this

// keptAppend is a record a flush kept with its outcome unknown: the base it was
// first sent over, its first chunk, and the error of its last send.
type keptAppend struct {
	base  *filer_pb.Entry
	first string
	err   error
}

// keptOverBase reports whether what the handle keeps for its next append lies over the file
// that it appends to. It does if another client made that file since the open: the kernel
// has the records from the start of an empty one (joinCreatedFile). Published as the handle
// has them, they would replace the other client's. The caller holds the handle's lock.
func (fh *FileHandle) keptOverBase() bool {
	base := fh.baseEntry.Load()
	end, inBase := int64(filer.FileSize(base)), filer_pb.ListedFileIds(base.GetChunks())
	over := false
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		for _, c := range e.GetChunks() {
			if _, found := inBase[filer_pb.FileIdOf(c)]; !found && c.Offset < end {
				over = true
			}
		}
	})
	return over
}

// appendResending sends request until its outcome is known. kept is true when
// err says it is not, and the handle is to keep the record for a later flush.
// A record kept by an earlier flush goes out as a resend over the base it was
// first sent over: a peer's event since may have moved the handle's base.
func (wfs *WFS) appendResending(ctx context.Context, fh *FileHandle, path util.FullPath, base *filer_pb.Entry, request *filer_pb.AppendToEntryRequest, commit *commitBudget) (resp *filer_pb.AppendToEntryResponse, kept bool, err error) {
	first := filer_pb.FileIdOf(request.Chunks[0])
	resend := false
	if k := fh.appendKept; k != nil && k.first == first {
		base, err, resend = k.base, k.err, true
	}
	fh.appendKept = nil
	cause := err
	defer func() {
		if kept && resend {
			fh.appendKept = &keptAppend{base: base, first: first, err: cause}
		}
	}()
	pause := appendResendPause
	for attempt := 1; ; attempt++ {
		r := proto.Clone(request).(*filer_pb.AppendToEntryRequest)
		if resend {
			r.ResendChunks, r.Chunks = r.Chunks, nil
			for _, c := range base.GetChunks() {
				r.ResendBaseFileIds = append(r.ResendBaseFileIds, filer_pb.FileIdOf(c))
			}
		}
		callCtx, end := commit.begin(ctx)
		resp, err = wfs.appendToEntryOnce(callCtx, r)
		end()
		if !resend {
			if filer_pb.IsNotWriteOwner(err) {
				return resp, false, err
			}
			switch status.Code(err) {
			case codes.OK, codes.Unimplemented, codes.NotFound, codes.FailedPrecondition:
				return resp, false, err
			}
			if !filer_pb.IsLockUnsettled(err) {
				cause = err
				if base.GetAttributes().GetInode() == 0 {
					// A file created at the name since cannot be told from this one.
					return nil, false, cause
				}
				capCtx, end := commit.begin(ctx)
				canResend, capErr := wfs.filerHasCapability(capCtx, filer_pb.CapabilityAppendResend)
				end()
				if capErr != nil || !canResend {
					return nil, false, cause
				}
				resend = true
			}
		} else {
			switch {
			case err == nil && resp.GetResendChecked():
				glog.V(0).Infof("append %s: the reply was lost, the record is in the file", path)
				return resp, false, nil
			case err == nil:
				glog.V(0).Infof("append %s: the filer did not check the resend, which stored nothing", path)
				return nil, false, cause
			case status.Code(err) == codes.NotFound || status.Code(err) == codes.FailedPrecondition || status.Code(err) == codes.Unimplemented:
				glog.V(0).Infof("append %s: not sent again: %v", path, err)
				return nil, false, cause
			}
			cause = err
		}
		if !filer_pb.IsNotWriteOwner(err) && !util.IsTransientError(err) {
			// A refusal: nothing was placed by this send.
			return nil, true, err
		}
		if attempt == appendResendAttempts || commit.spent() || ctx.Err() != nil {
			return nil, true, fmt.Errorf("no answer after %d attempts: %w", attempt, err)
		}
		glog.V(0).Infof("append %s: trying again after %v: %v", path, pause, err)
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			return nil, true, fmt.Errorf("no answer after %d attempts: %w", attempt, err)
		}
		if pause *= 2; pause > 20*appendResendPause {
			pause = 20 * appendResendPause
		}
	}
}
