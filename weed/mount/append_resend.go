package mount

import (
	"context"
	"errors"
	"fmt"
	"time"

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
// When no attempt gets an answer the handle keeps the record. The flush goes on
// as one without an append does, and sends it again, and so does the next flush
// if this one fails.
//
// A filer that says it got no lock stored nothing: what follows such an answer
// alone is not a resend but the first send again, over the file as it is then.
//
// An append that names its offset (see appendUnlessThere) names it in every send,
// so that none of them is stored elsewhere, until the filer refuses it.

// appendResendAttempts is how often a record is sent at most before the handle's
// locks are released for a while.
const appendResendAttempts = 8

var appendResendPause = 100 * time.Millisecond // doubles up to 20 times this

// errAppendUnanswered is part of the error of an append that no filer answered: the
// handle keeps the record, and the flush can be tried again.
var errAppendUnanswered = errors.New("no answer")

// keptAppend is a record a flush kept with its outcome unknown: the base it was
// first sent over, its first chunk, and the error of its last send.
type keptAppend struct {
	base  *filer_pb.Entry
	first string
	err   error
	// offset is the expected_offset it was sent with. refused: the file ends
	// elsewhere, and not all of the record is in it.
	offset  *uint64
	refused bool
}

// errOthersAppended is the filer's refusal of an append that names its offset: the
// file ends elsewhere. Nothing is stored, but for what an earlier send may have.
var errOthersAppended = errors.New("the file does not end where the append goes")

// appendResending sends request until its outcome is known. kept is true when
// err says it is not, and the handle is to keep the record for a later flush.
// A record kept by an earlier flush goes out as a resend over the base it was
// first sent over: a peer's event since may have moved the handle's base.
func (wfs *WFS) appendResending(ctx context.Context, fh *FileHandle, path util.FullPath, base *filer_pb.Entry, request *filer_pb.AppendToEntryRequest, commit *commitBudget) (resp *filer_pb.AppendToEntryResponse, kept bool, err error) {
	first := filer_pb.FileIdOf(request.Chunks[0])
	resend := false
	if k := fh.appendKept; k != nil && k.first == first {
		base, err, resend = k.base, k.err, true
		if !k.refused {
			request.ExpectedOffset = k.offset
		}
	}
	fh.appendKept = nil
	cause := err
	defer func() {
		if kept && resend {
			fh.appendKept = &keptAppend{base: base, first: first, offset: request.ExpectedOffset, err: cause}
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
		if r.ExpectedOffset != nil && status.Code(err) == codes.OutOfRange {
			if resend {
				fh.appendKept = &keptAppend{base: base, first: first, refused: true, err: cause}
			}
			return nil, false, errOthersAppended
		}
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
			return nil, true, fmt.Errorf("%w after %d attempts: %w", errAppendUnanswered, attempt, err)
		}
		glog.V(0).Infof("append %s: trying again after %v: %v", path, pause, err)
		select {
		case <-time.After(pause):
		case <-ctx.Done():
			return nil, true, fmt.Errorf("%w after %d attempts: %w", errAppendUnanswered, attempt, err)
		}
		if pause *= 2; pause > 20*appendResendPause {
			pause = 20 * appendResendPause
		}
	}
}
