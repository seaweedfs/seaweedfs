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
// A filer that reports CapabilityAppendResend finds the chunks of the first
// attempt in the entry and adds only those that are missing. With such a filer
// the append is sent again, after a look at the entry, which usually shows that
// it landed. When no attempt gets an answer the flush fails and the handle keeps
// the record: its next flush sends it again.

const appendResendAttempts = 8

var appendResendPause = 100 * time.Millisecond // doubles up to 20 times this

// appendResending sends request until its outcome is known. kept is true when
// err says it is not, and the handle is to keep the record for a later flush.
func (wfs *WFS) appendResending(ctx context.Context, path util.FullPath, base *filer_pb.Entry, request *filer_pb.AppendToEntryRequest, commit *commitBudget) (resp *filer_pb.AppendToEntryResponse, kept bool, err error) {
	send := func() {
		callCtx, end := commit.begin(ctx)
		defer end()
		resp, err = wfs.appendToEntryOnce(callCtx, proto.Clone(request).(*filer_pb.AppendToEntryRequest))
	}
	pause := appendResendPause
	for attempt := 1; ; attempt++ {
		send()
		if filer_pb.IsNotWriteOwner(err) {
			return resp, false, err
		}
		switch status.Code(err) {
		case codes.OK, codes.Unimplemented, codes.NotFound, codes.FailedPrecondition:
			return resp, false, err
		}
		if attempt == 1 {
			capCtx, end := commit.begin(ctx)
			canResend, capErr := wfs.filerHasCapability(capCtx, filer_pb.CapabilityAppendResend)
			end()
			if capErr != nil || !canResend {
				return nil, false, err
			}
		}
		lookupCtx, end := commit.begin(ctx)
		stored, _, lookupErr := wfs.lookupAppendedEntry(lookupCtx, path, base)
		end()
		switch {
		case errors.Is(lookupErr, errAppendedFileReplaced):
			return nil, false, err
		case lookupErr == nil:
			if missing, _ := filer_pb.AppendRunUnlisted(request.Chunks, filer_pb.ListedFileIds(stored.GetChunks())); len(missing) == 0 {
				glog.V(0).Infof("append %s: the reply was lost, the record is in the file", path)
				return &filer_pb.AppendToEntryResponse{ConditionsChecked: true}, false, nil
			}
			if hasNewManifest(base, stored) {
				// The record may be inside it, where the filer does not look.
				return nil, false, err
			}
			if !util.IsTransientError(err) {
				// A refusal: nothing was placed.
				return nil, true, err
			}
		}
		if attempt == appendResendAttempts || commit.spent() || ctx.Err() != nil {
			return nil, true, fmt.Errorf("no answer after %d attempts: %w", attempt, err)
		}
		glog.V(0).Infof("append %s: sending it again after %v: %v", path, pause, err)
		time.Sleep(pause)
		if pause *= 2; pause > 20*appendResendPause {
			pause = 20 * appendResendPause
		}
	}
}

func hasNewManifest(base, stored *filer_pb.Entry) bool {
	known := filer_pb.ListedFileIds(base.GetChunks())
	for _, c := range stored.GetChunks() {
		if _, found := known[filer_pb.FileIdOf(c)]; !found && c.GetIsChunkManifest() {
			return true
		}
	}
	return false
}
