package topic

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"google.golang.org/grpc"
)

const (
	replicaHeartbeat = time.Second
	// replicaTimeout is how long a leader hears nothing from its follower before
	// it takes the pair for broken.
	replicaTimeout = 5 * time.Second
	replicaQueue   = 4096
)

var (
	// ErrReplicaClosed is the error a replicator reports after a graceful close.
	ErrReplicaClosed = errors.New("replica closed")
	// ErrReplicaAbandoned is reported after Abandon, which leaves the follower to store its copy.
	ErrReplicaAbandoned = errors.New("replica abandoned with unstored entries")
)

// Replicator streams a leader partition's entries to its follower, in offset
// order, and tracks the highest offset the follower holds.
type Replicator struct {
	Follower string

	conn    *grpc.ClientConn
	stream  mq_pb.SeaweedMessaging_PublishFollowMeClient
	cancel  context.CancelFunc
	sendCh  chan *mq_pb.PublishFollowMeRequest
	closing atomic.Bool

	mu      sync.Mutex
	acked   int64
	err     error
	changed chan struct{} // closed and replaced whenever acked or err changes
	broken  chan struct{}

	lastHeard atomic.Int64
}

func StartReplicator(follower string, dialOption grpc.DialOption, init *mq_pb.PublishFollowMeRequest_InitMessage) (*Replicator, error) {
	ctx, cancel := context.WithCancel(context.Background())
	conn, err := pb.GrpcDial(ctx, follower, false, dialOption)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("dial follower %s: %w", follower, err)
	}
	stream, err := mq_pb.NewSeaweedMessagingClient(conn).PublishFollowMe(ctx)
	if err == nil {
		err = stream.Send(&mq_pb.PublishFollowMeRequest{Message: &mq_pb.PublishFollowMeRequest_Init{Init: init}})
	}
	if err != nil {
		cancel()
		conn.Close()
		return nil, fmt.Errorf("follow stream to %s: %w", follower, err)
	}
	r := &Replicator{
		Follower: follower,
		conn:     conn,
		stream:   stream,
		cancel:   cancel,
		sendCh:   make(chan *mq_pb.PublishFollowMeRequest, replicaQueue),
		acked:    -1,
		changed:  make(chan struct{}),
		broken:   make(chan struct{}),
	}
	r.lastHeard.Store(time.Now().UnixNano())
	go r.sendLoop()
	go r.recvLoop()
	go r.watchSilence()
	return r, nil
}

// Send queues an entry for the follower. Callers queue entries in offset order.
func (r *Replicator) Send(entry *filer_pb.LogEntry) error {
	select {
	case r.sendCh <- &mq_pb.PublishFollowMeRequest{Message: &mq_pb.PublishFollowMeRequest_Entry{Entry: entry}}:
		return nil
	case <-r.broken:
		return r.Err()
	}
}

// Flushed tells the follower every entry up to offset is stored. It never blocks:
// a later notice covers a dropped one.
func (r *Replicator) Flushed(offset int64) {
	select {
	case r.sendCh <- &mq_pb.PublishFollowMeRequest{Message: &mq_pb.PublishFollowMeRequest_Flush{Flush: &mq_pb.PublishFollowMeRequest_FlushMessage{Offset: offset}}}:
	default:
	}
}

// WaitAcked returns once the follower holds offset, or the error that broke the pair.
func (r *Replicator) WaitAcked(offset int64) error {
	for {
		r.mu.Lock()
		acked, err, changed := r.acked, r.err, r.changed
		r.mu.Unlock()
		if acked >= offset {
			return nil
		}
		if err != nil {
			return err
		}
		<-changed
	}
}

// Broken is closed once the pair breaks or the replicator closes.
func (r *Replicator) Broken() <-chan struct{} {
	return r.broken
}

func (r *Replicator) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// Close ends the stream after every queued entry, telling the follower the
// leader stored everything it holds.
func (r *Replicator) Close() {
	if r.closing.Swap(true) {
		return
	}
	select {
	case r.sendCh <- &mq_pb.PublishFollowMeRequest{Message: &mq_pb.PublishFollowMeRequest_Close{Close: &mq_pb.PublishFollowMeRequest_CloseMessage{}}}:
	case <-r.broken:
	}
	select {
	case <-r.broken:
	case <-time.After(replicaTimeout):
		r.fail(ErrReplicaClosed)
	}
}

// Abandon breaks the stream without closing it, so the follower takes the
// partition over and stores what this leader could not.
func (r *Replicator) Abandon() {
	r.fail(ErrReplicaAbandoned)
}

func (r *Replicator) sendLoop() {
	ticker := time.NewTicker(replicaHeartbeat)
	defer ticker.Stop()
	heartbeat := &mq_pb.PublishFollowMeRequest{Message: &mq_pb.PublishFollowMeRequest_Heartbeat{Heartbeat: &mq_pb.PublishFollowMeRequest_HeartbeatMessage{}}}
	for {
		var req *mq_pb.PublishFollowMeRequest
		select {
		case <-r.broken:
			return
		case req = <-r.sendCh:
		case <-ticker.C:
			req = heartbeat
		}
		if err := r.stream.Send(req); err != nil {
			r.fail(fmt.Errorf("send to follower %s: %w", r.Follower, err))
			return
		}
		if req.GetClose() != nil {
			r.stream.CloseSend()
		}
	}
}

// watchSilence runs apart from sendLoop, so a send blocked on a follower that
// stopped reading still breaks the pair.
func (r *Replicator) watchSilence() {
	ticker := time.NewTicker(replicaHeartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-r.broken:
			return
		case <-ticker.C:
			if silent := time.Since(time.Unix(0, r.lastHeard.Load())); silent > replicaTimeout {
				r.fail(fmt.Errorf("follower %s silent for %v", r.Follower, silent))
				return
			}
		}
	}
}

func (r *Replicator) recvLoop() {
	for {
		resp, err := r.stream.Recv()
		if err != nil {
			if r.closing.Load() && errors.Is(err, io.EOF) {
				r.fail(ErrReplicaClosed)
			} else {
				r.fail(fmt.Errorf("follower %s: %w", r.Follower, err))
			}
			return
		}
		r.lastHeard.Store(time.Now().UnixNano())
		r.mu.Lock()
		if resp.AckOffset > r.acked {
			r.acked = resp.AckOffset
			close(r.changed)
			r.changed = make(chan struct{})
		}
		r.mu.Unlock()
	}
}

func (r *Replicator) fail(err error) {
	r.mu.Lock()
	if r.err == nil {
		r.err = err
		close(r.changed)
		r.changed = make(chan struct{})
		close(r.broken)
	}
	r.mu.Unlock()
	r.cancel()
	r.conn.Close()
}
