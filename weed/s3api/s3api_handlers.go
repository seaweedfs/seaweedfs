package s3api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

var _ = filer_pb.FilerClient(&S3ApiServer{})

// WithFilerClient satisfies filer_pb.FilerClient, whose signature carries no
// context. Callers with a budget to spend call withFilerClient directly.
func (s3a *S3ApiServer) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return s3a.withFilerClient(context.Background(), streamingMode, fn)
}

// withFilerClient runs fn with ctx as the budget bounding the calls fn makes. It
// cancels nothing itself -- fn owns its own RPC contexts -- but the walk needs to
// know whose budget ran out: a caller's expiry is not evidence against the filer
// that was answering it.
func (s3a *S3ApiServer) withFilerClient(ctx context.Context, streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	// Use filerClient for proper connection management and failover
	if s3a.filerClient != nil {
		return s3a.withFilerClientFailover(ctx, "", streamingMode, true, fn)
	}

	// Fallback to direct connection if filerClient not initialized
	// This should only happen during initialization or testing
	return s3a.withFiler(s3a.getFilerAddress(), streamingMode, fn)
}

// withFiler runs fn on one filer, with no failover and no record of how it did.
func (s3a *S3ApiServer) withFiler(filer pb.ServerAddress, streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return pb.WithGrpcClient(context.Background(), streamingMode, s3a.randomClientId, func(grpcConnection *grpc.ClientConn) error {
		return fn(filer_pb.NewSeaweedFilerClient(gatewayFilerConn(grpcConnection)))
	}, filer.ToGrpcAddress(), false, s3a.option.GrpcDialOption)
}

// gatewayFilerConn has the filer refuse a write into a bucket that is gone. The
// bucket is checked before the body of a request arrives, and the client decides
// how long that takes.
func gatewayFilerConn(conn grpc.ClientConnInterface) grpc.ClientConnInterface {
	return bucketRequiredConn{security.WithFilerClientAuth(conn, security.FilerAdminToken)}
}

type bucketRequiredConn struct {
	grpc.ClientConnInterface
}

func (c bucketRequiredConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	switch method {
	case filer_pb.SeaweedFiler_CreateEntry_FullMethodName, filer_pb.SeaweedFiler_ObjectTransaction_FullMethodName:
		ctx = filer_pb.WithBucketRequired(ctx)
	case filer_pb.SeaweedFiler_AtomicRenameEntry_FullMethodName:
	default:
		return c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	}
	bucket := requestBucketOf(ctx)
	if bucket != nil {
		ctx = filer_pb.WithBucketInode(ctx, bucket.inode)
	}
	err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	answer, ok := reply.(interface{ GetErrorCode() filer_pb.FilerError })
	refused := err == nil && ok && answer.GetErrorCode() == filer_pb.FilerError_BUCKET_DELETED ||
		err != nil && strings.Contains(err.Error(), filer_pb.ErrBucketDeleted.Error()) // of a rename
	if bucket != nil && refused {
		bucket.s3a.rereadBucket(bucket.name, 0)
	}
	return err
}

// withFilerClientFailover runs fn against preferred (if set) first, then the
// remaining filers (current, then the rest) with healthy ones before unhealthy.
// Failover is for transport errors only: a reached filer's ErrNotFound is
// authoritative (no
// fan-out, no resurrecting a peer's not-yet-replicated tombstone). preferred lets a
// caller route to a key's ring owner for read-after-write; it may be a filer outside
// the static list (the bookkeeping no-ops for untracked addresses). A failover
// updates the current filer; a preferred read does not, as its owner is per-key.
// Failover replays fn from scratch, so it stops once any response has reached
// fn: a replay after that could silently duplicate state fn accumulated (a
// listing that failed mid-stream, say), so the error surfaces instead and the
// caller decides whether a clean-slate retry is safe. ctx is the budget bounding
// fn's own calls; it is only read, to tell a filer's failure apart from the
// caller running out of time.
//
// replayable=false is for requests that must not be re-sent once possibly
// applied (a committed transaction whose response was lost is
// indistinguishable from one that never arrived): such fn runs only on a
// channel that just proved ready, and any error it returns ends the walk —
// moving to the next filer is reserved for channels that never got ready, the
// one failure mode that provably sent nothing.
func (s3a *S3ApiServer) withFilerClientFailover(ctx context.Context, preferred pb.ServerAddress, streamingMode bool, replayable bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	currentFiler := s3a.filerClient.GetCurrentFiler()

	candidates := make([]pb.ServerAddress, 0, 2+len(s3a.option.Filers))
	seen := make(map[pb.ServerAddress]bool)
	addCandidate := func(filer pb.ServerAddress) {
		if filer == "" || seen[filer] {
			return
		}
		seen[filer] = true
		candidates = append(candidates, filer)
	}
	addCandidate(preferred)
	addCandidate(currentFiler)
	for _, filer := range s3a.filerClient.GetAllFilers() {
		addCandidate(filer)
	}

	// preferred (the routed owner) is tried first even when health-flagged, so a
	// replica's authoritative NotFound can't mask a write that only reached the owner.
	// A recently-unreachable filer counts as unhealthy, deferring a dead owner that is
	// also the current filer to the tail rather than dialing it before healthy replicas.
	var healthy, unhealthy []pb.ServerAddress
	for _, filer := range candidates {
		if filer == preferred {
			continue
		}
		if s3a.filerClient.ShouldSkipUnhealthyFiler(filer) || s3a.ownerRecentlyUnreachable(filer) {
			unhealthy = append(unhealthy, filer)
		} else {
			healthy = append(healthy, filer)
		}
	}
	ordered := make([]pb.ServerAddress, 0, len(candidates))
	if preferred != "" {
		ordered = append(ordered, preferred)
	}
	ordered = append(ordered, healthy...)
	ordered = append(ordered, unhealthy...)

	var lastErr error
	for i, filer := range ordered {
		isLast := i == len(ordered)-1
		if i > 0 && !isLast && s3a.silentFilers.has(filer) {
			continue // the preferred one under another address
		}
		var received atomic.Bool
		fnRan := false
		// Background, not ctx: WithGrpcClient's context only decides whether an
		// error invalidates the shared connection, and that call is fn's to make,
		// with the context fn's own RPC ran on.
		err := pb.WithGrpcClient(context.Background(), streamingMode, s3a.randomClientId, func(grpcConnection *grpc.ClientConn) error {
			if !replayable && !filerConnReady(ctx, grpcConnection) {
				return errFilerConnNotReady
			}
			fnRan = true
			conn := receiveTrackingConn{ClientConnInterface: gatewayFilerConn(grpcConnection), received: &received}
			// The last filer is waited for, as there is no other to ask.
			if replayable && !streamingMode && !isLast {
				conn.silence = &silenceWatch{filer: filer, silent: &s3a.silentFilers, ping: s3a.pingFiler}
			}
			return fn(filer_pb.NewSeaweedFilerClient(conn))
		}, filer.ToGrpcAddress(), false, s3a.option.GrpcDialOption)

		if err == nil {
			s3a.filerClient.RecordFilerSuccess(filer)
			if filer != currentFiler && filer != preferred {
				s3a.filerClient.SwitchCurrentFiler(currentFiler, filer)
				glog.V(1).Infof("WithFilerClient: failover from %s to %s succeeded", currentFiler, filer)
			}
			return nil
		}
		if errors.Is(err, filer_pb.ErrNotFound) {
			return err
		}

		// The caller's own budget expiring is not evidence against this filer, and
		// the next one has no time left to answer either. Recorded as a failure, a
		// slow master upstream would flag every filer in the walk, and the three
		// that open the circuit take unrelated object reads down with them.
		if callerContextEnded(ctx, err) {
			glog.V(2).Infof("WithFilerClient: giving up on %s, the caller's context ended: %v", filer, err)
			return err
		}

		// fn consumed part of a response; a replay would stack a second copy
		// onto whatever it accumulated, so surface the error unwrapped. The filer
		// answered, so this also says nothing about its health.
		if received.Load() {
			return err
		}
		s3a.filerClient.RecordFilerFailure(filer)
		// A preferred owner is often outside the static filer list, where the health
		// tracking above no-ops; flag it so route-by-key reads skip it briefly.
		if filer == preferred {
			s3a.markOwnerUnreachable(filer)
		}
		glog.V(2).Infof("WithFilerClient: filer %s failed: %v", filer, err)
		// A non-replayable fn that ran may have committed server-side; only a
		// channel that never became ready proves nothing was sent.
		if !replayable && fnRan {
			// What the caller sends next goes to another filer. A failed owner says
			// nothing about the current filer, unless it is the same.
			if next := slices.Index(ordered, filer) + 1; next < len(ordered) && (filer != preferred || filer == currentFiler) {
				s3a.filerClient.SwitchCurrentFiler(currentFiler, ordered[next])
			}
			return err
		}
		lastErr = err
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("no filer available")
	}
	return fmt.Errorf("all filers failed, last error: %w", lastErr)
}

// errFilerConnNotReady marks a candidate whose channel never became usable, so
// the request was provably never sent and the walk may continue.
var errFilerConnNotReady = errors.New("filer connection not ready")

// filerAnswerLost reports whether a request that failed with err was sent and may
// have been applied.
func filerAnswerLost(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.Canceled, codes.DeadlineExceeded:
		return true
	}
	return false
}

// callerContextEnded reports whether ctx, not the filer, ended the call. gRPC
// can surface its own DeadlineExceeded a tick before ctx.Err() becomes visible.
func callerContextEnded(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return true
	}
	if !errors.Is(err, context.DeadlineExceeded) && status.Code(err) != codes.DeadlineExceeded {
		return false
	}
	deadline, ok := ctx.Deadline()
	return ok && !deadline.After(time.Now())
}

// filerConnReadyWait bounds how long a candidate gets to bring its channel up
// before the walk tries the next filer.
const filerConnReadyWait = 2 * time.Second

func filerConnReady(ctx context.Context, conn *grpc.ClientConn) bool {
	readyCtx, cancel := context.WithTimeout(ctx, filerConnReadyWait)
	defer cancel()
	conn.Connect()
	for {
		s := conn.GetState()
		if s == connectivity.Ready {
			return true
		}
		if s == connectivity.TransientFailure || s == connectivity.Shutdown {
			return false
		}
		if !conn.WaitForStateChange(readyCtx, s) {
			return false
		}
	}
}

// receiveTrackingConn flags received once a unary reply or a streamed message
// has been handed to the callback, the point past which a failover replay is
// no longer transparent. The callback may share the client across goroutines.
type receiveTrackingConn struct {
	grpc.ClientConnInterface
	received *atomic.Bool
	silence  *silenceWatch
}

func (c receiveTrackingConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	ctx, heard, end := c.silence.watch(ctx, method)
	defer end()
	err := c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	heard()
	if err == nil {
		c.received.Store(true)
	}
	return silenceError(ctx, err)
}

func (c receiveTrackingConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	ctx, heard, end := c.silence.watch(ctx, method)
	stream, err := c.ClientConnInterface.NewStream(ctx, desc, method, opts...)
	if err != nil {
		heard()
		defer end()
		return nil, silenceError(ctx, err)
	}
	return receiveTrackingStream{ClientStream: stream, received: c.received, ctx: ctx, heard: heard, end: end}, nil
}

type receiveTrackingStream struct {
	grpc.ClientStream
	received *atomic.Bool

	ctx        context.Context
	heard, end func()
}

func (s receiveTrackingStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	s.heard()
	if err == nil {
		s.received.Store(true)
	}
	return s.ended(err)
}

func (s receiveTrackingStream) SendMsg(m any) error {
	return s.ended(s.ClientStream.SendMsg(m))
}

func (s receiveTrackingStream) CloseSend() error {
	return s.ended(s.ClientStream.CloseSend())
}

// ended ends the watch after an error, as the caller may drop the stream then.
func (s receiveTrackingStream) ended(err error) error {
	if err == nil {
		return nil
	}
	err = silenceError(s.ctx, err)
	s.heard()
	s.end()
	return err
}

func (s3a *S3ApiServer) AdjustedUrl(location *filer_pb.Location) string {
	return location.Url
}

func (s3a *S3ApiServer) GetDataCenter() string {
	return s3a.option.DataCenter
}

func writeSuccessResponseXML(w http.ResponseWriter, r *http.Request, response interface{}) {
	s3err.WriteXMLResponse(w, r, http.StatusOK, response)
	s3err.PostLog(r, http.StatusOK, s3err.ErrNone)
}

func writeSuccessResponseXMLBytes(w http.ResponseWriter, r *http.Request, response []byte) {
	s3err.WriteResponse(w, r, http.StatusOK, response, s3err.MimeXML)
	s3err.PostLog(r, http.StatusOK, s3err.ErrNone)
}

func writeSuccessResponseEmpty(w http.ResponseWriter, r *http.Request) {
	s3err.WriteEmptyResponse(w, r, http.StatusOK)
}

func writeFailureResponse(w http.ResponseWriter, r *http.Request, errCode s3err.ErrorCode) {
	s3err.WriteErrorResponse(w, r, errCode)
}

func validateContentMd5(h http.Header) ([]byte, error) {
	md5B64, ok := h["Content-Md5"]
	if ok {
		if md5B64[0] == "" {
			return nil, fmt.Errorf("Content-Md5 header set to empty value")
		}
		return base64.StdEncoding.DecodeString(md5B64[0])
	}
	return []byte{}, nil
}
