package mount

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"

	"google.golang.org/grpc/codes"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// streamCreateEntry routes a CreateEntryRequest through the streaming mux
// if available, falling back to a unary gRPC call on transport errors, and
// when the filer could not reach the entry's write owner (writeOwnerDown).
// answerLost, when not nil, is set when a send before the last one may have
// stored the entry: it got no answer, or failed at the filer, for example
// because the entry's write owner went away. One that was refused
// (createRefused) or never went out (errStreamNotSent) has stored nothing.
func (wfs *WFS) streamCreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest, answerLost *atomic.Bool) (*filer_pb.CreateEntryResponse, error) {
	defer wfs.lookupAnswers.change(util.NewFullPath(req.Directory, req.Entry.Name))()
	wfs.checkDirectoryOn(ctx, req)
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() {
		resp, err := wfs.streamMutate.CreateEntry(ctx, req)
		if err == nil || !errors.Is(err, ErrStreamTransport) && !writeOwnerDown(err) {
			return resp, err // success or application error — don't retry
		}
		if answerLost != nil && !errors.Is(err, errStreamNotSent) && !createRefused(err) {
			answerLost.Store(true)
		}
		glog.V(1).Infof("streamCreateEntry %s/%s: stream failed, falling back to unary: %v", req.Directory, req.Entry.Name, err)
	}
	var resp *filer_pb.CreateEntryResponse
	var sendErr error
	sent := false
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		// The walk sends again after a send that brought no verdict. That one
		// may have stored the entry, unless the filer refused it.
		if sent && answerLost != nil && !createRefused(sendErr) {
			answerLost.Store(true)
		}
		sent = true
		resp, sendErr = filer_pb.CreateEntryWithResponse(ctx, client, req)
		return sendErr
	})
	return resp, err
}

// createRefused reports whether err is a filer's refusal of a create, which has
// stored nothing: it does not take the mount's token, or is not the entry's
// write owner. After any other failure, also one that the filer answers, the
// store may have the entry.
func createRefused(err error) bool {
	st, answered := util.ServerStatus(err)
	return answered && (st.Code() == codes.PermissionDenied || st.Code() == codes.Unauthenticated) || filer_pb.IsNotWriteOwner(err)
}

// createUnanswered reports whether the last send of a create, which failed with
// err, got no answer: the filer may still store the entry. A failure the filer
// answers comes without a status, or with one that no broken connection has.
func createUnanswered(err error) bool {
	var streamErr *streamMutateError
	if errors.As(err, &streamErr) {
		return streamErr.unanswered
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	_, hasStatus := util.ServerStatus(err)
	return hasStatus && renameAnswerLost(err) && !createRefused(err)
}

// writeOwnerDown reports an answer over the stream that passes on a failure to
// reach the entry's write owner. The filer answers so until the lock ring has
// given the entry another owner, some seconds later, which the retries of the
// unary call wait out. An error without a status is no answer of the filer: a
// reply lost near the token's expiry must not be sent again (lostReply). Any
// other status is a refusal, whatever words its message has.
func writeOwnerDown(err error) bool {
	st, answered := util.ServerStatus(err)
	return answered && (st.Code() == codes.Unavailable || st.Code() == codes.Canceled) && isRetryableFilerCall(err)
}

// streamUpdateEntry routes an UpdateEntryRequest through the streaming mux
// if available, falling back to a unary gRPC call on transport errors.
func (wfs *WFS) streamUpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	defer wfs.lookupAnswers.change(util.NewFullPath(req.Directory, req.Entry.Name))()
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() {
		resp, err := wfs.streamMutate.UpdateEntry(ctx, req)
		if err == nil || !errors.Is(err, ErrStreamTransport) {
			return resp, err
		}
		glog.V(1).Infof("streamUpdateEntry %s/%s: stream failed, falling back to unary: %v", req.Directory, req.Entry.Name, err)
	}
	var resp *filer_pb.UpdateEntryResponse
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var err error
		resp, err = client.UpdateEntry(ctx, req)
		return err
	})
	return resp, err
}

// streamDeleteEntry routes a DeleteEntryRequest through the streaming mux
// if available, falling back to a unary gRPC call on transport errors, and
// when the filer could not reach the entry's write owner (writeOwnerDown).
// answerLost is as with streamCreateEntry: the answer is then that to a delete
// sent again, after the first one may have removed the entry. By then another
// client can have put something else than target, what the caller removes, at the
// name. That is not removed, and replaced is true.
func (wfs *WFS) streamDeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest, target *filer_pb.Entry, answerLost *atomic.Bool) (resp *filer_pb.DeleteEntryResponse, replaced bool, err error) {
	defer wfs.lookupAnswers.change(util.NewFullPath(req.Directory, req.Name))()
	if wfs.streamMutate != nil && wfs.streamMutate.IsAvailable() {
		resp, err = wfs.streamMutate.DeleteEntry(ctx, req)
		if err == nil || !errors.Is(err, ErrStreamTransport) && !writeOwnerDown(err) {
			return resp, false, err
		}
		// One that never went out has removed nothing, nor has a filer that is
		// not the entry's write owner.
		if !errors.Is(err, errStreamNotSent) && !filer_pb.IsNotWriteOwner(err) {
			answerLost.Store(true)
		}
		glog.V(1).Infof("streamDeleteEntry %s/%s: stream failed, falling back to unary: %v", req.Directory, req.Name, err)
	}
	var sends atomic.Int32
	err = wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		if sends.Add(1) > 1 {
			answerLost.Store(true)
		}
		if answerLost.Load() && target != nil {
			// Nothing is imported from a remote here: that would look like an
			// entry another client put at the name.
			found, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: req.Directory, Name: req.Name, SkipRemoteFetch: true})
			if err == nil && !canBeSameEntry(target, found.Entry) && !storedBefore(found.Entry, target) {
				resp, replaced = &filer_pb.DeleteEntryResponse{}, true
				return nil
			}
			// A filer whose own store is behind may miss the entry, or show what
			// had the name before it: it passes the delete, though not the
			// lookup, on to the one that has it.
			if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
				return err
			}
		}
		var err error
		resp, err = client.DeleteEntry(ctx, req)
		if err != nil {
			if filer_pb.IsNotWriteOwner(err) {
				sends.Add(-1) // this one has removed nothing either
			}
			return err
		}
		// A refused delete arrives in the response, as the stream branch above.
		if resp.Error != "" {
			return &streamMutateError{msg: resp.Error, errno: syscall.EIO}
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return resp, replaced, nil
}
