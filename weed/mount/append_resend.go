package mount

import (
	"context"
	"errors"
	"fmt"
	"math"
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
// A filer that reports CapabilityAppendResend finds the chunks of the first
// attempt in the entry and adds only those that are missing. With such a filer
// the append is sent again, after a look at the entry, which usually shows that
// it landed. When no attempt gets an answer the flush fails and the handle keeps
// the record: its next flush sends it again.

const appendResendAttempts = 8

var appendResendPause = 100 * time.Millisecond // doubles up to 20 times this

// keptAppend is a record a flush kept with its outcome unknown: the base it was
// first sent over, its first chunk, and the error of its last send.
type keptAppend struct {
	base  *filer_pb.Entry
	first string
	err   error
}

// appendResending sends request until its outcome is known. kept is true when
// err says it is not, and the handle is to keep the record for a later flush.
// After an attempt whose outcome is unknown, the next goes out only once a look
// at the entry finds the record missing and the base still there. A record
// kept by an earlier flush waits for that look first, against the base it was
// first sent over: a peer's rewrite since may have moved the handle's base.
func (wfs *WFS) appendResending(ctx context.Context, fh *FileHandle, path util.FullPath, base *filer_pb.Entry, request *filer_pb.AppendToEntryRequest, commit *commitBudget) (resp *filer_pb.AppendToEntryResponse, kept bool, err error) {
	first := filer_pb.FileIdOf(request.Chunks[0])
	sendable := true
	if k := fh.appendKept; k != nil && k.first == first {
		base, err, sendable = k.base, k.err, false
	}
	fh.appendKept = nil
	cause := err
	defer func() {
		if kept {
			fh.appendKept = &keptAppend{base: base, first: first, err: cause}
		}
	}()
	send := func() {
		callCtx, end := commit.begin(ctx)
		defer end()
		resp, err = wfs.appendToEntryOnce(callCtx, proto.Clone(request).(*filer_pb.AppendToEntryRequest))
		cause = err
	}
	pause := appendResendPause
	for attempt := 1; ; attempt++ {
		sent := sendable
		if sent {
			send()
			if filer_pb.IsNotWriteOwner(err) {
				return resp, false, err
			}
			switch status.Code(err) {
			case codes.OK, codes.Unimplemented, codes.NotFound, codes.FailedPrecondition:
				return resp, false, err
			}
		}
		if attempt == 1 {
			if base.GetAttributes().GetInode() == 0 {
				// A file created at the name since cannot be told from this one.
				return nil, false, err
			}
			capCtx, end := commit.begin(ctx)
			canResend, capErr := wfs.filerHasCapability(capCtx, filer_pb.CapabilityAppendResend)
			end()
			if capErr != nil || !canResend {
				return nil, false, err
			}
		}
		sendable = false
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
			if sent && !util.IsTransientError(err) {
				// A refusal: nothing was placed.
				return nil, true, err
			}
			listCtx, end := commit.begin(ctx)
			listed, listErr := wfs.baseStillListed(listCtx, base, stored)
			end()
			if listErr == nil && !listed {
				// Rewritten since the base, as a peer's merge of a bloated file
				// does: a placed record's bytes may be there under new ids.
				glog.V(0).Infof("append %s: the file was rewritten since it was read, not sending it again", path)
				return nil, false, err
			}
			sendable = listErr == nil
		}
		if attempt == appendResendAttempts || commit.spent() || ctx.Err() != nil {
			return nil, true, fmt.Errorf("no answer after %d attempts: %w", attempt, err)
		}
		if !sent && sendable {
			continue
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

// baseStillListed reports whether stored lists every chunk of base, at top
// level or in a manifest.
func (wfs *WFS) baseStillListed(ctx context.Context, base, stored *filer_pb.Entry) (bool, error) {
	listed := filer_pb.ListedFileIds(stored.GetChunks())
	all := func() bool {
		for _, c := range base.GetChunks() {
			if _, ok := listed[filer_pb.FileIdOf(c)]; !ok {
				return false
			}
		}
		return true
	}
	if all() {
		return true, nil
	}
	chunks := make([]*filer_pb.FileChunk, len(stored.GetChunks()))
	for i, c := range stored.GetChunks() {
		chunks[i] = proto.Clone(c).(*filer_pb.FileChunk)
	}
	data, _, err := filer.ResolveChunkManifest(ctx, wfs.LookupFn(), chunks, 0, math.MaxInt64, wfs.CacheInvalidator(), false)
	if err != nil {
		return false, err
	}
	for id := range filer_pb.ListedFileIds(data) {
		listed[id] = struct{}{}
	}
	return all(), nil
}
