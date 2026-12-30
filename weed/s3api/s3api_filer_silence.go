package s3api

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A filer that hangs, or whose host has gone from the network, refuses nothing:
// a call to it waits until gRPC's keepalive gives up on the connection, for 80
// seconds. So a call that waits for long has the filer pinged, and is ended if
// there is no answer to the ping either. The filer is then asked last until it
// answers a ping. One that is only slow answers at once, and is waited for.
type silenceTimes struct {
	answer time.Duration // before the first ping
	ping   time.Duration
	pause  time.Duration // between the pings of a call that goes on waiting
}

var defaultSilenceTimes = silenceTimes{answer: time.Second, ping: 2 * time.Second, pause: 5 * time.Second}

// silentFilerLimit is for a filer that is gone for good. The next call to it
// finds out again.
const silentFilerLimit = 10 * time.Minute

var errFilerSilent = errors.New("the filer does not answer, nor a ping")

// callsToLeave are ended at a silent filer. They change nothing, or only give out
// a file id: a filer that wakes up later can still run what it had received.
var callsToLeave = map[string]bool{
	filer_pb.SeaweedFiler_LookupDirectoryEntry_FullMethodName: true,
	filer_pb.SeaweedFiler_ListEntries_FullMethodName:          true,
	filer_pb.SeaweedFiler_ListEntriesRecursive_FullMethodName: true,
	filer_pb.SeaweedFiler_AssignVolume_FullMethodName:         true,
	filer_pb.SeaweedFiler_LookupVolume_FullMethodName:         true,
	filer_pb.SeaweedFiler_KvGet_FullMethodName:                true,
}

// silentFilers are the filers that did not answer a ping.
type silentFilers struct {
	times  *silenceTimes      // set by tests
	pings  singleflight.Group // shares a ping among the calls that wait for the filer
	filers sync.Map           // by gRPC address: the ring and -filer can write the others differently
	count  atomic.Int32
}

func (s *silentFilers) getTimes() silenceTimes {
	if s.times != nil {
		return *s.times
	}
	return defaultSilenceTimes
}

func (s *silentFilers) has(filer pb.ServerAddress) bool {
	if s.count.Load() == 0 {
		return false
	}
	_, found := s.filers.Load(filer.ToGrpcAddress())
	return found
}

// add has the filer among them until it answers a ping.
func (s *silentFilers) add(filer pb.ServerAddress, ping func() error) {
	if _, found := s.filers.LoadOrStore(filer.ToGrpcAddress(), true); found {
		return
	}
	s.count.Add(1)
	glog.Warningf("filer %s does not answer, asking the others first", filer)
	go func() {
		defer func() {
			s.filers.Delete(filer.ToGrpcAddress())
			s.count.Add(-1)
		}()
		for start := time.Now(); time.Since(start) < silentFilerLimit; time.Sleep(s.getTimes().answer) {
			switch status.Code(ping()) {
			case codes.DeadlineExceeded, codes.Unavailable, codes.Canceled:
			default:
				glog.V(0).Infof("filer %s answers again after %v", filer, time.Since(start).Round(time.Second))
				return
			}
		}
	}()
}

// silenceWatch watches the calls to one filer. A nil one does not.
type silenceWatch struct {
	filer  pb.ServerAddress
	silent *silentFilers
	ping   func(pb.ServerAddress) error
}

// watch returns the context to run a call under. The watch ends with heard, and
// the context with end.
func (w *silenceWatch) watch(ctx context.Context, method string) (_ context.Context, heard, end func()) {
	if w == nil || !callsToLeave[method] {
		return ctx, func() {}, func() {}
	}
	ctx, cancel := context.WithCancelCause(ctx)
	answered := make(chan struct{})
	times := w.silent.getTimes()
	timer := time.AfterFunc(times.answer, func() {
		for !w.isSilent() {
			select {
			case <-answered:
				return
			case <-ctx.Done():
				return
			case <-time.After(times.pause):
			}
		}
		select {
		case <-answered:
		default:
			w.silent.add(w.filer, w.pingOnce)
			cancel(errFilerSilent)
		}
	})
	heard = sync.OnceFunc(func() {
		timer.Stop()
		close(answered)
	})
	return ctx, heard, func() { cancel(nil) }
}

// isSilent is not for a filer that cannot be reached: its calls end by themselves.
func (w *silenceWatch) isSilent() bool {
	return status.Code(w.pingOnce()) == codes.DeadlineExceeded
}

// pingOnce pings the filer once for all calls that wait for it.
func (w *silenceWatch) pingOnce() error {
	_, err, _ := w.silent.pings.Do(w.filer.ToGrpcAddress(), func() (any, error) { return nil, w.ping(w.filer) })
	return err
}

func (s3a *S3ApiServer) pingFiler(filer pb.ServerAddress) error {
	ctx, cancel := context.WithTimeout(context.Background(), s3a.silentFilers.getTimes().ping)
	defer cancel()
	return s3a.withFiler(filer, false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.Ping(ctx, &filer_pb.PingRequest{})
		return err
	})
}

// silenceError names the cause of a call that a watch has ended. The code keeps
// the connection to the filer open, for the changes that still wait on it.
func silenceError(ctx context.Context, err error) error {
	if err != nil && errors.Is(context.Cause(ctx), errFilerSilent) {
		return status.Error(codes.DeadlineExceeded, errFilerSilent.Error())
	}
	return err
}
