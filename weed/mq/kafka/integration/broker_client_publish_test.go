package integration

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// publishBroker acks each message with its key parsed as the offset.
type publishBroker struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	addr string
	// notLeader makes the broker refuse every publish stream the way a non-leader does
	notLeader bool

	// first returns the response stream n sends for its first data message,
	// nil to ack normally, or hold=true to never answer it
	first func(n int) (resp *mq_pb.PublishMessageResponse, hold bool)
	// holdHello, when set, keeps stream n from answering its init
	holdHello  func(n int) bool
	holdLookup chan struct{}
	// fetch, when set, answers FetchMessage on the leader
	fetch func(req *mq_pb.FetchMessageRequest) *mq_pb.FetchMessageResponse
	// earliest is the earliest retained offset the range info reports
	earliest int64

	mu      sync.Mutex
	streams int
	leader  string // reported by lookups; defaults to addr
}

func (b *publishBroker) setLeader(leader string) {
	b.mu.Lock()
	b.leader = leader
	b.mu.Unlock()
}

func startPublishBroker(t *testing.T, b *publishBroker) *publishBroker {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	b.addr = listener.Addr().String()
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, b)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return b
}

func (b *publishBroker) LookupTopicBrokers(ctx context.Context, req *mq_pb.LookupTopicBrokersRequest) (*mq_pb.LookupTopicBrokersResponse, error) {
	if b.holdLookup != nil {
		close(b.holdLookup)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	b.mu.Lock()
	leader := b.leader
	b.mu.Unlock()
	if leader == "" {
		leader = b.addr
	}
	return &mq_pb.LookupTopicBrokersResponse{
		Topic: req.Topic,
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{
			Partition: &schema_pb.Partition{
				RingSize:   pub_balancer.MaxPartitionCount,
				RangeStart: 0,
				RangeStop:  pub_balancer.MaxPartitionCount,
			},
			LeaderBroker: leader,
		}},
	}, nil
}

func (b *publishBroker) PublishMessage(stream mq_pb.SeaweedMessaging_PublishMessageServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	b.mu.Lock()
	n := b.streams
	b.streams++
	b.mu.Unlock()
	if b.holdHello != nil && b.holdHello(n) {
		<-stream.Context().Done()
		return nil
	}
	if b.notLeader {
		return stream.Send(&mq_pb.PublishMessageResponse{ErrorCode: 6, Error: "not the leader for this partition"})
	}
	if err := stream.Send(&mq_pb.PublishMessageResponse{}); err != nil {
		return err
	}
	for i := 0; ; i++ {
		req, err := stream.Recv()
		if err != nil {
			return nil
		}
		data := req.GetData()
		if i == 0 && b.first != nil {
			if resp, hold := b.first(n); hold {
				<-stream.Context().Done()
				return nil
			} else if resp != nil {
				return stream.Send(resp)
			}
		}
		offset, _ := strconv.ParseInt(string(data.Key), 10, 64)
		if err := stream.Send(&mq_pb.PublishMessageResponse{AckTsNs: data.TsNs, AssignedOffset: offset}); err != nil {
			return err
		}
	}
}

// FetchMessage serves reads only where the partition is led, like a broker that has no local copy elsewhere.
func (b *publishBroker) FetchMessage(ctx context.Context, req *mq_pb.FetchMessageRequest) (*mq_pb.FetchMessageResponse, error) {
	b.mu.Lock()
	leader := b.leader
	b.mu.Unlock()
	if b.notLeader || (leader != "" && leader != b.addr) {
		return &mq_pb.FetchMessageResponse{Error: "partition not found", ErrorCode: 1}, nil
	}
	if b.fetch != nil {
		return b.fetch(req), nil
	}
	return &mq_pb.FetchMessageResponse{HighWaterMark: 7}, nil
}

// GetPartitionRangeInfo answers from the broker's own log buffer, which holds the tail only where the partition is led.
func (b *publishBroker) GetPartitionRangeInfo(ctx context.Context, req *mq_pb.GetPartitionRangeInfoRequest) (*mq_pb.GetPartitionRangeInfoResponse, error) {
	b.mu.Lock()
	leader := b.leader
	b.mu.Unlock()
	if b.notLeader || (leader != "" && leader != b.addr) {
		return &mq_pb.GetPartitionRangeInfoResponse{Error: "partition not found"}, nil
	}
	return &mq_pb.GetPartitionRangeInfoResponse{OffsetRange: &mq_pb.OffsetRangeInfo{EarliestOffset: b.earliest, HighWaterMark: 7}}, nil
}

func (b *publishBroker) streamCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.streams
}

func newPublishTestClient(t *testing.T, addr string) *BrokerClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	bc := &BrokerClient{
		brokerAddress:               addr,
		conn:                        conn,
		client:                      mq_pb.NewSeaweedMessagingClient(conn),
		publishers:                  make(map[string]*BrokerPublisherSession),
		subscribers:                 make(map[string]*BrokerSubscriberSession),
		partitionAssignmentCache:    make(map[string]*partitionAssignmentCacheEntry),
		partitionAssignmentCacheTTL: 30 * time.Second,
		grpcDialOption:              grpc.WithTransportCredentials(insecure.NewCredentials()),
		ctx:                         ctx,
		cancel:                      cancel,
	}
	t.Cleanup(func() { bc.Close() })
	return bc
}

func publishKey(t *testing.T, bc *BrokerClient, ctx context.Context, key int64) (int64, error) {
	t.Helper()
	return bc.PublishRecord(ctx, "events", 0, []byte(strconv.FormatInt(key, 10)), []byte("v"), time.Now().UnixNano())
}

func TestPublishRecordReplacesCancelledSession(t *testing.T) {
	held := make(chan struct{})
	broker := startPublishBroker(t, &publishBroker{
		first: func(n int) (*mq_pb.PublishMessageResponse, bool) {
			if n == 0 {
				close(held)
			}
			return nil, n == 0
		},
	})
	bc := newPublishTestClient(t, broker.addr)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-held
		cancel()
	}()
	if _, err := publishKey(t, bc, ctx, 1); err == nil {
		t.Fatal("publish whose ack never came should fail")
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	offset, err := publishKey(t, bc, ctx2, 2)
	if err != nil {
		t.Fatalf("publish after a cancelled call: %v", err)
	}
	if offset != 2 {
		t.Fatalf("got offset %d, want the ack of this call (2)", offset)
	}
	if got := broker.streamCount(); got != 2 {
		t.Fatalf("expected a fresh stream after the cancelled call, broker saw %d streams", got)
	}
}

func TestPublishRecordDropsSessionOnNotLeader(t *testing.T) {
	broker := startPublishBroker(t, &publishBroker{
		first: func(n int) (*mq_pb.PublishMessageResponse, bool) {
			if n == 0 {
				return &mq_pb.PublishMessageResponse{ErrorCode: 6, Error: "not the leader for this partition"}, false
			}
			return nil, false
		},
	})
	bc := newPublishTestClient(t, broker.addr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := publishKey(t, bc, ctx, 1); err == nil {
		t.Fatal("publish answered with not-leader should fail")
	}
	bc.publishersLock.RLock()
	remaining := len(bc.publishers)
	bc.publishersLock.RUnlock()
	if remaining != 0 {
		t.Fatalf("not-leader session still cached")
	}

	offset, err := publishKey(t, bc, ctx, 7)
	if err != nil {
		t.Fatalf("publish after not-leader: %v", err)
	}
	if offset != 7 {
		t.Fatalf("got offset %d, want 7", offset)
	}
}

func TestPublishRecordFollowsPartitionLeader(t *testing.T) {
	leader := startPublishBroker(t, &publishBroker{})
	// the gateway's own broker leads nothing once the partition moves
	gatewayBroker := startPublishBroker(t, &publishBroker{notLeader: true})
	bc := newPublishTestClient(t, gatewayBroker.addr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := publishKey(t, bc, ctx, 1)
	if !errors.Is(err, ErrNotLeaderOrFollower) {
		t.Fatalf("publish to a non-leader should be retriable, got %v", err)
	}

	gatewayBroker.setLeader(leader.addr)
	offset, err := publishKey(t, bc, ctx, 3)
	if err != nil {
		t.Fatalf("publish after the leader moved: %v", err)
	}
	if offset != 3 {
		t.Fatalf("got offset %d, want 3", offset)
	}
	if got := leader.streamCount(); got != 1 {
		t.Fatalf("leader saw %d publish streams, want 1", got)
	}
}

func TestPublishRecordGivesUpOnASilentLeader(t *testing.T) {
	held := make(chan struct{})
	broker := startPublishBroker(t, &publishBroker{holdHello: func(n int) bool {
		if n == 0 {
			close(held)
		}
		return n == 0
	}})
	bc := newPublishTestClient(t, broker.addr)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-held
		cancel()
	}()
	done := make(chan error, 1)
	go func() {
		_, err := publishKey(t, bc, ctx, 1)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("publish to a silent leader returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("publish outlived its context while the leader withheld its hello")
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	if offset, err := publishKey(t, bc, ctx2, 2); err != nil || offset != 2 {
		t.Fatalf("next publish: offset %d, err %v", offset, err)
	}
}

func TestFetchReadsFromPartitionLeader(t *testing.T) {
	leader := startPublishBroker(t, &publishBroker{})
	gatewayBroker := startPublishBroker(t, &publishBroker{})
	gatewayBroker.setLeader(leader.addr)
	bc := newPublishTestClient(t, gatewayBroker.addr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	hwm, err := bc.GetPartitionHighWaterMark(ctx, "events", 0)
	if err != nil {
		t.Fatalf("high water mark through a non-leader gateway broker: %v", err)
	}
	if hwm != 7 {
		t.Fatalf("got high water mark %d, want the leader's 7", hwm)
	}
}

func TestRangeInfoReadsFromPartitionLeader(t *testing.T) {
	leader := startPublishBroker(t, &publishBroker{})
	gatewayBroker := startPublishBroker(t, &publishBroker{})
	gatewayBroker.setLeader(leader.addr)
	bc := newPublishTestClient(t, gatewayBroker.addr)

	hwm, err := bc.GetHighWaterMark("events", 0)
	if err != nil {
		t.Fatalf("high water mark through a non-leader gateway broker: %v", err)
	}
	if hwm != 7 {
		t.Fatalf("got high water mark %d, want the leader's 7", hwm)
	}
}

func TestRangeInfoLooksUpALeaderThatLostThePartition(t *testing.T) {
	gatewayBroker := startPublishBroker(t, &publishBroker{})
	oldLeader := startPublishBroker(t, &publishBroker{})
	gatewayBroker.setLeader(oldLeader.addr)
	bc := newPublishTestClient(t, gatewayBroker.addr)

	if _, err := bc.GetPartitionRangeInfo("events", 0); err != nil {
		t.Fatalf("range from the first leader: %v", err)
	}
	gatewayBroker.setLeader(gatewayBroker.addr)
	oldLeader.setLeader(gatewayBroker.addr)
	bc.GetPartitionRangeInfo("events", 0)
	if info, err := bc.GetPartitionRangeInfo("events", 0); err != nil || info.HighWaterMark != 7 {
		t.Fatalf("range after the leader moved: %+v, err %v", info, err)
	}
}

func TestFetchLooksUpALeaderThatLostThePartition(t *testing.T) {
	gatewayBroker := startPublishBroker(t, &publishBroker{})
	oldLeader := startPublishBroker(t, &publishBroker{})
	gatewayBroker.setLeader(oldLeader.addr)
	bc := newPublishTestClient(t, gatewayBroker.addr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := bc.GetPartitionHighWaterMark(ctx, "events", 0); err != nil {
		t.Fatalf("read from the first leader: %v", err)
	}
	gatewayBroker.setLeader(gatewayBroker.addr)
	oldLeader.setLeader(gatewayBroker.addr)
	bc.GetPartitionHighWaterMark(ctx, "events", 0)
	if hwm, err := bc.GetPartitionHighWaterMark(ctx, "events", 0); err != nil || hwm != 7 {
		t.Fatalf("read after the leader moved: hwm %d, err %v", hwm, err)
	}
}

func TestPublishCancellationDuringLookupAndPartitionWait(t *testing.T) {
	lookupStarted := make(chan struct{})
	broker := startPublishBroker(t, &publishBroker{holdLookup: lookupStarted})
	bc := newPublishTestClient(t, broker.addr)
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	firstDone := make(chan error, 1)
	go func() {
		_, err := publishKey(t, bc, firstCtx, 1)
		firstDone <- err
	}()
	select {
	case <-lookupStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("broker did not receive the lookup")
	}

	secondCtx, cancelSecond := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancelSecond()
	secondDone := make(chan error, 1)
	go func() {
		_, err := publishKey(t, bc, secondCtx, 2)
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiting publisher returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiting publisher outlived its deadline")
	}
	cancelFirst()
	select {
	case err := <-firstDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("publisher doing the lookup returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled publisher still waiting for its lookup")
	}
}
