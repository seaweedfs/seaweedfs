package mount

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var _ = filer_pb.FilerClient(&WFS{})

func (wfs *WFS) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) (err error) {
	return wfs.withFilerClient(context.Background(), streamingMode, wfs.filerRPCWait(), func(_ context.Context, client filer_pb.SeaweedFilerClient) error {
		return fn(client)
	})
}

// isRetryableFilerCall decides whether withFilerClient tries a failed call
// again. A filer's answer, such as a read-only path, and a consumer that
// stopped following are final whatever their message says, and the path or
// cause they name can contain "transport".
func isRetryableFilerCall(err error) bool {
	return !filerAnswered(err) && !endsFollowAttempt(err) && util.IsTransientError(err)
}

// filerAnswered reports whether err is what a filer said about the entry, which
// another filer would say too: a verdict, no entry there, or an entry that is
// not the one the request expects. An update answers the last two with a status.
func filerAnswered(err error) bool {
	if filer_pb.IsFilerVerdict(err) || errors.Is(err, filer_pb.ErrNotFound) {
		return true
	}
	st, answered := util.ServerStatus(err)
	return answered && (st.Code() == codes.NotFound || st.Code() == codes.FailedPrecondition)
}

// endsFollowAttempt reports a metadata follow its consumer ended, for good or
// to resubscribe: no other filer should run the same attempt.
func endsFollowAttempt(err error) bool {
	return errors.Is(err, pb.ErrStopFollowing) || errors.Is(err, pb.ErrResubscribe)
}

// withFilerClient walks the filer addresses until one answers fn. callWait
// bounds one attempt; callWait <= 0 leaves the attempt to ctx alone, for
// calls whose duration the metadata bound cannot anticipate (a whole-file
// remote download). Streaming calls ignore callWait — their callbacks bound
// themselves (the rename fallback arms its own silence timer). The callback
// must run its RPCs under the supplied context: that is what lets a
// timed-out attempt be cancelled without disturbing the shared cached
// channel's other callers.
func (wfs *WFS) withFilerClient(ctx context.Context, streamingMode bool, callWait time.Duration, fn func(ctx context.Context, client filer_pb.SeaweedFilerClient) error) (err error) {

	return util.RetryOnError("filer grpc", isRetryableFilerCall, func() error {

		i := atomic.LoadInt32(&wfs.option.filerIndex)
		n := len(wfs.option.FilerAddresses)
		hedge := !streamingMode && n > 1
		for x := 0; x < n; x++ {

			filerGrpcAddress := wfs.option.FilerAddresses[i].ToGrpcAddress()
			call, reads := fn, (*hedgedReads)(nil)
			if hedge {
				filer := i
				call = func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
					reads = wfs.hedgeReads(filer, client)
					err := fn(ctx, reads)
					if err != nil && reads.answeredBy.Load() != filer {
						return &hedgeFilerError{err}
					}
					return err
				}
			}
			err = wfs.callFiler(ctx, streamingMode, callWait, filerGrpcAddress, call)
			var hedgeErr *hedgeFilerError
			if errors.As(err, &hedgeErr) {
				err = hedgeErr.err
			}
			// the filer to ask first from now on: the one that answered
			answered := i
			if reads != nil {
				answered = reads.answeredBy.Load()
			}

			if err != nil {
				// glog.V(0).Infof("WithFilerClient %d %v: %v", x, filerGrpcAddress, err)
				// Stop at a filer's answer, so that a later filer's transport
				// error cannot replace it and turn it into a retry. A consumer
				// that stopped following, or asked to resubscribe, is done with
				// this attempt on every filer.
				if filerAnswered(err) || endsFollowAttempt(err) {
					atomic.StoreInt32(&wfs.option.filerIndex, answered)
					return err
				}
			} else {
				atomic.StoreInt32(&wfs.option.filerIndex, answered)
				return nil
			}

			if hedgeErr != nil {
				// Another filer took the read and failed it: the walk's own
				// filer is still to be asked, alone this time.
				hedge = false
				x--
				continue
			}

			i++
			if i >= int32(n) {
				i = 0
			}

		}
		return err
	})

}

// askAgainAttempts bounds how often askAfresh asks again after an attempt got
// no answer.
const askAgainAttempts = 3

// errNoAnswer ends an askAfresh attempt that got no answer. It is not
// transient on purpose: askAfresh asks again itself, on a new connection and
// within its own bound, rather than through RetryOnError's sleeps.
var errNoAnswer = errors.New("the filer did not answer")

// askAfresh runs ask on a filer over a connection of its own, the way a
// rename's unary fallback reaches a filer, to read what a request whose answer
// was lost left behind. Behind a load balancer such as a Kubernetes Service a
// new connection can reach another filer, where the cached channel stays
// pinned to the one that stopped answering. ask returns nil once it has the
// filer's answer, or the failure the filer gave; a transport error, or an
// attempt that outlasts the call bound, is no answer, and askAfresh asks again
// on a new connection, so the whole takes at most askAgainAttempts call
// bounds. Each attempt takes at most its share of the time left, split over
// the filer addresses its walk asks, so that filers that do not answer cannot
// use up the time the next connection needs. The walk runs ask once per filer
// and the last one to run speaks for the attempt, so ask resets whatever it
// sets.
//
// What lost the answer, a filer or a load balancer that restarts, also turns
// new connections away for a while, and all attempts would be over within
// milliseconds. So askAfresh waits after an attempt that was turned away, and
// does not count those of the first quarter of a call bound.
//
// askAfresh reports whether a filer answered.
func (wfs *WFS) askAfresh(ctx context.Context, ask func(ctx context.Context, client filer_pb.SeaweedFilerClient) error) bool {
	ctx, cancel := context.WithTimeout(ctx, askAgainAttempts*wfs.filerRPCWait())
	defer cancel()
	outageEnds := time.Now().Add(wfs.filerRPCWait() / 4)
	pause, longestPause := wfs.filerRPCWait()/100, wfs.filerRPCWait()/20
	for attempt := 1; attempt <= askAgainAttempts && ctx.Err() == nil; {
		var answered bool
		wait := wfs.filerRPCWait()
		if deadline, ok := ctx.Deadline(); ok {
			if share := time.Until(deadline) / time.Duration(askAgainAttempts-attempt+1); share < wait {
				wait = share
			}
		}
		if n := len(wfs.option.FilerAddresses); n > 1 {
			wait /= time.Duration(n)
		}
		asked := time.Now()
		_ = wfs.withFilerClient(ctx, true, 0, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			answered = false
			attemptCtx, cancelAttempt := context.WithTimeout(ctx, wait)
			defer cancelAttempt()
			err := ask(attemptCtx, client)
			// A filer that saw the deadline pass first sends DeadlineExceeded
			// before attemptCtx expires here.
			if err != nil && (attemptCtx.Err() != nil || renameAnswerLost(err) || util.IsTransientError(err)) {
				return errNoAnswer
			}
			answered = true
			return err
		})
		if answered {
			return true
		}
		turnedAway := time.Since(asked) < wait/2
		if !turnedAway || time.Now().After(outageEnds) {
			attempt++
		}
		if turnedAway && attempt <= askAgainAttempts {
			if pause > wait {
				pause = wait
			}
			select {
			case <-ctx.Done():
			case <-time.After(pause):
			}
			if pause *= 2; pause > longestPause {
				pause = longestPause
			}
		}
	}
	return false
}

// lookupAfresh reads dir/name as askAfresh asks: the entry, or nil when the
// filer answered that nothing is there or no filer answered.
func (wfs *WFS) lookupAfresh(ctx context.Context, dir, name string) *filer_pb.Entry {
	var found *filer_pb.Entry
	wfs.askAfresh(ctx, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		found = nil
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		found = resp.GetEntry()
		return err
	})
	return found
}

// filerRPCWait bounds one filer call when the callers' RPCs carry no deadline
// of their own. filerCallTimeout is only settable on the WFS for tests.
func (wfs *WFS) filerRPCWait() time.Duration {
	if wfs.filerCallTimeout > 0 {
		return wfs.filerCallTimeout
	}
	return filerRPCTimeout
}

// callFiler runs fn against one filer under a per-attempt context derived
// from ctx, so a filer whose transport silently stalls (stopped peer,
// black-holed connection) cannot block forever and keep the walk from
// reaching the remaining filer addresses. Cancelling the attempt aborts its
// RPCs on the shared cached channel without tearing that channel down.
//
// On timeout the call waits for the attempt's callback to unwind before
// returning: a slow attempt must not overlap the next filer's run of the
// same closure and clobber the caller's shared result variables. A callback
// that ignored the attempt context is forced out by dropping the channel.
func (wfs *WFS) callFiler(ctx context.Context, streamingMode bool, callWait time.Duration, filerGrpcAddress string, fn func(ctx context.Context, client filer_pb.SeaweedFilerClient) error) error {
	if streamingMode {
		return pb.WithGrpcClient(ctx, streamingMode, wfs.signature, func(grpcConnection *grpc.ClientConn) error {
			return fn(ctx, wfs.newFilerClient(grpcConnection))
		}, filerGrpcAddress, false, wfs.option.GrpcDialOption)
	}

	attemptCtx, cancel := context.WithCancel(ctx)
	if callWait > 0 {
		attemptCtx, cancel = context.WithTimeout(ctx, callWait)
	}
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- pb.WithGrpcClient(attemptCtx, streamingMode, wfs.signature, func(grpcConnection *grpc.ClientConn) error {
			return fn(attemptCtx, wfs.newFilerClient(grpcConnection))
		}, filerGrpcAddress, false, wfs.option.GrpcDialOption)
	}()

	select {
	case err := <-done:
		if err != nil && ctx.Err() == nil && attemptCtx.Err() == context.DeadlineExceeded {
			// fn surfaced the attempt deadline itself; report it like the
			// timer path so the failure reads as a filer timeout, not as a
			// caller cancellation (which IsTransientError would not retry).
			return status.Error(codes.Unavailable, fmt.Sprintf("filer %s: call timed out", filerGrpcAddress))
		}
		return err
	case <-attemptCtx.Done():
		// Give the callback one RPC's grace to unwind on its own; only if it
		// ignored the attempt context does the cached channel get dropped —
		// the collateral is borne by calls to the same unresponsive filer,
		// which the walk is abandoning anyway.
		drain := time.NewTimer(wfs.filerRPCWait())
		defer drain.Stop()
		select {
		case <-done:
		case <-drain.C:
			pb.InvalidateGrpcConnection(filerGrpcAddress)
			<-done
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return status.Error(codes.Unavailable, fmt.Sprintf("filer %s: call timed out", filerGrpcAddress))
	}
}

// newFilerClient authorizes each call through the client with the mount's
// filer token source, resolved per attempt so a retry carries a replaced
// token. The cached channel itself carries no identity. Creates and updates
// carry the assignment proofs of the new chunks they store. The parents of what
// the token grants, which the filer refuses, are answered here.
func (wfs *WFS) newFilerClient(conn *grpc.ClientConn) filer_pb.SeaweedFilerClient {
	client := filer_pb.NewSeaweedFilerClient(wfs.chunkProofs.conn(security.WithFilerClientAuth(conn, wfs.option.FilerTokenSource)))
	if wfs.parents.Load() == nil {
		return client
	}
	return &grantedParentsClient{SeaweedFilerClient: client, wfs: wfs}
}

func (wfs *WFS) AdjustedUrl(location *filer_pb.Location) string {
	if wfs.option.VolumeServerAccess == "publicUrl" {
		return location.PublicUrl
	}
	return location.Url
}

func (wfs *WFS) GetDataCenter() string {
	return wfs.option.DataCenter
}
