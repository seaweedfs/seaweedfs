package pub_client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// fakeBroker leads the single partition of every topic. A message counts as
// stored only once it is acked.
type fakeBroker struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	addr string

	// breakStream, when set, returns how many data messages stream n (0-based)
	// receives and how many of those it acks before failing.
	breakStream func(n int) (receive, ack int, ok bool)
	// ackGate, when set, holds every ack until it is closed.
	ackGate chan struct{}
	// receivedData observes each copy as it arrives, before any acknowledgment.
	receivedData chan *mq_pb.DataMessage
	// stallLookup, when set, holds lookup n (0-based) until the caller gives up.
	stallLookup func(n int) bool
	// failLookups, when set, refuses every lookup at once.
	failLookups bool
	// stallConfigure, when set, holds ConfigureTopic until the caller gives up.
	stallConfigure bool
	// configureSawDeadline, when set, is closed by ConfigureTopic, which then
	// answers with a DeadlineExceeded of its own.
	configureSawDeadline chan struct{}

	mu        sync.Mutex
	lookups   int
	streams   int
	stored    map[string]int
	perStream [][]string // keys received on each stream, in order
	ctrlAcked int
}

func startFakeBroker(t *testing.T, fb *fakeBroker) *fakeBroker {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	fb.addr = listener.Addr().String()
	fb.stored = make(map[string]int)
	server := grpc.NewServer()
	mq_pb.RegisterSeaweedMessagingServer(server, fb)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return fb
}

func (fb *fakeBroker) ConfigureTopic(ctx context.Context, req *mq_pb.ConfigureTopicRequest) (*mq_pb.ConfigureTopicResponse, error) {
	if fb.stallConfigure {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if fb.configureSawDeadline != nil {
		close(fb.configureSawDeadline)
		return nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded")
	}
	return &mq_pb.ConfigureTopicResponse{}, nil
}

func (fb *fakeBroker) LookupTopicBrokers(ctx context.Context, req *mq_pb.LookupTopicBrokersRequest) (*mq_pb.LookupTopicBrokersResponse, error) {
	fb.mu.Lock()
	n := fb.lookups
	fb.lookups++
	fb.mu.Unlock()
	if fb.stallLookup != nil && fb.stallLookup(n) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if fb.failLookups {
		return nil, status.Error(codes.Unavailable, "no balancer")
	}
	return &mq_pb.LookupTopicBrokersResponse{
		Topic: req.Topic,
		BrokerPartitionAssignments: []*mq_pb.BrokerPartitionAssignment{{
			Partition: &schema_pb.Partition{
				RingSize:   pub_balancer.MaxPartitionCount,
				RangeStart: 0,
				RangeStop:  pub_balancer.MaxPartitionCount,
			},
			LeaderBroker: fb.addr,
		}},
	}, nil
}

func (fb *fakeBroker) PublishMessage(stream mq_pb.SeaweedMessaging_PublishMessageServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	fb.mu.Lock()
	n := fb.streams
	fb.streams++
	fb.perStream = append(fb.perStream, nil)
	fb.mu.Unlock()
	receive, ackLimit, breaks := 0, 0, false
	if fb.breakStream != nil {
		receive, ackLimit, breaks = fb.breakStream(n)
	}
	if err := stream.Send(&mq_pb.PublishMessageResponse{}); err != nil {
		return err
	}

	// acks go out from their own goroutine so a held ack never stops receiving
	toAck := make(chan *mq_pb.DataMessage, 4*maxBufferedMessages)
	ackDone := make(chan error, 1)
	go func() {
		var offset int64
		for data := range toAck {
			if fb.ackGate != nil {
				select {
				case <-fb.ackGate:
				case <-stream.Context().Done():
					ackDone <- stream.Context().Err()
					for range toAck {
					}
					return
				}
			}
			fb.mu.Lock()
			if data.Ctrl != nil {
				fb.ctrlAcked++
			} else {
				fb.stored[string(data.Key)]++
			}
			fb.mu.Unlock()
			if err := stream.Send(&mq_pb.PublishMessageResponse{AckTsNs: data.TsNs, AssignedOffset: offset}); err != nil {
				ackDone <- err
				for range toAck {
				}
				return
			}
			offset++
		}
		ackDone <- nil
	}()

	received := 0
	for {
		req, err := stream.Recv()
		if err != nil {
			close(toAck)
			ackErr := <-ackDone
			if err == io.EOF {
				return ackErr
			}
			return err
		}
		data := req.GetData()
		if data == nil {
			continue
		}
		fb.mu.Lock()
		fb.perStream[n] = append(fb.perStream[n], string(data.Key))
		fb.mu.Unlock()
		if fb.receivedData != nil {
			fb.receivedData <- data
		}
		received++
		if breaks && received > ackLimit {
			if received >= receive {
				close(toAck)
				<-ackDone
				return status.Error(codes.Unavailable, "leader lost")
			}
			continue
		}
		toAck <- data
	}
}

func (fb *fakeBroker) counts() (lookups, streams int) {
	fb.mu.Lock()
	defer fb.mu.Unlock()
	return fb.lookups, fb.streams
}

func (fb *fakeBroker) storedKeys() map[string]int {
	fb.mu.Lock()
	defer fb.mu.Unlock()
	out := make(map[string]int, len(fb.stored))
	for k, v := range fb.stored {
		out[k] = v
	}
	return out
}

func newTestPublisher(t *testing.T, fb *fakeBroker) *TopicPublisher {
	t.Helper()
	publisher, err := NewTopicPublisher(t.Context(), &PublisherConfiguration{
		Topic:          topic.NewTopic("test", t.Name()),
		PartitionCount: 1,
		Brokers:        []string{fb.addr},
		PublisherName:  "test",
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	t.Cleanup(func() {
		publisher.closeInput(nil)
		publisher.stop()
		<-publisher.schedulerDone
	})
	return publisher
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func testKey(i int) string {
	return fmt.Sprintf("key-%05d", i)
}

func TestPublisherLooksUpAgainAfterStreamFailure(t *testing.T) {
	fb := startFakeBroker(t, &fakeBroker{
		breakStream: func(n int) (int, int, bool) { return 1, 0, n == 0 },
	})
	publisher := newTestPublisher(t, fb)

	if _, err := publisher.Publish([]byte(testKey(0)), []byte("v")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	waitFor(t, "a second lookup and stream", func() bool {
		lookups, streams := fb.counts()
		return lookups >= 2 && streams >= 2
	})
	waitFor(t, "the message to be stored", func() bool {
		return fb.storedKeys()[testKey(0)] > 0
	})
}

func TestPublisherResendsOriginalBytesAfterCallerReusesBuffers(t *testing.T) {
	reconnect := make(chan struct{})
	allowReconnect := sync.OnceFunc(func() { close(reconnect) })
	received := make(chan *mq_pb.DataMessage, 2)
	fb := startFakeBroker(t, &fakeBroker{
		receivedData: received,
		breakStream: func(n int) (int, int, bool) {
			if n == 1 {
				<-reconnect
			}
			return 1, 0, n == 0
		},
	})
	publisher := newTestPublisher(t, fb)
	defer allowReconnect()

	key, value := []byte("key"), []byte("value")
	if _, err := publisher.Publish(key, value); err != nil {
		t.Fatal(err)
	}
	select {
	case <-received:
	case <-time.After(10 * time.Second):
		t.Fatal("first stream did not receive the message")
	}
	copy(key, "new")
	copy(value, "other")
	allowReconnect()

	if err := publisher.Shutdown(); err != nil {
		t.Fatal(err)
	}
	select {
	case replay := <-received:
		if string(replay.Key) != "key" || string(replay.Value) != "value" {
			t.Fatalf("resend carried key %q, value %q", replay.Key, replay.Value)
		}
	default:
		t.Fatal("no resend on replacement stream")
	}
}

func TestPublisherResendsUnackedInOrder(t *testing.T) {
	const total = 200
	fb := startFakeBroker(t, &fakeBroker{
		// the first stream acks 30 messages, takes 20 more without acking, then dies
		breakStream: func(n int) (int, int, bool) { return 50, 30, n == 0 },
	})
	publisher := newTestPublisher(t, fb)

	for i := 0; i < total; i++ {
		if _, err := publisher.Publish([]byte(testKey(i)), []byte("v")); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	if err := publisher.Shutdown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	stored := fb.storedKeys()
	for i := 0; i < total; i++ {
		if stored[testKey(i)] == 0 {
			t.Fatalf("message %s lost", testKey(i))
		}
	}
	fb.mu.Lock()
	defer fb.mu.Unlock()
	if len(fb.perStream) < 2 {
		t.Fatalf("expected a second stream, got %d", len(fb.perStream))
	}
	second := fb.perStream[1]
	if len(second) == 0 || second[0] != testKey(30) {
		t.Fatalf("second stream should start with the first unacked message %s, got %v", testKey(30), second[:min(len(second), 3)])
	}
	for i := 1; i < len(second); i++ {
		if second[i] <= second[i-1] {
			t.Fatalf("second stream out of order at %d: %s after %s", i, second[i], second[i-1])
		}
	}
}

func TestPublishBlocksWhenBufferIsFull(t *testing.T) {
	fb := startFakeBroker(t, &fakeBroker{ackGate: make(chan struct{})})
	publisher := newTestPublisher(t, fb)

	for i := 0; i < maxBufferedMessages; i++ {
		if _, err := publisher.Publish([]byte(testKey(i)), []byte("v")); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	published := make(chan error, 1)
	go func() {
		_, err := publisher.Publish([]byte(testKey(maxBufferedMessages)), []byte("v"))
		published <- err
	}()
	select {
	case err := <-published:
		t.Fatalf("publish past the bound returned %v before any ack", err)
	case <-time.After(300 * time.Millisecond):
	}

	close(fb.ackGate)
	select {
	case err := <-published:
		if err != nil {
			t.Fatalf("publish after acks: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("publish still blocked after acks arrived")
	}
	if err := publisher.Shutdown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if got := len(fb.storedKeys()); got != maxBufferedMessages+1 {
		t.Fatalf("stored %d messages, want %d", got, maxBufferedMessages+1)
	}
}

func TestShutdownFlushesQueuedMessages(t *testing.T) {
	const total = 500
	fb := startFakeBroker(t, &fakeBroker{
		breakStream: func(n int) (int, int, bool) { return 120, 100, n == 0 },
	})
	publisher := newTestPublisher(t, fb)

	for i := 0; i < total; i++ {
		if _, err := publisher.Publish([]byte(testKey(i)), []byte("v")); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	if err := publisher.FinishPublish(); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := publisher.Shutdown(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	stored := fb.storedKeys()
	for i := 0; i < total; i++ {
		if stored[testKey(i)] == 0 {
			t.Fatalf("message %s not flushed before Shutdown returned", testKey(i))
		}
	}
	fb.mu.Lock()
	ctrlAcked := fb.ctrlAcked
	fb.mu.Unlock()
	if ctrlAcked == 0 {
		t.Fatal("close marker was not delivered")
	}

	if _, err := publisher.Publish([]byte("late"), []byte("v")); err == nil {
		t.Fatal("publish after Shutdown should fail")
	}
}

func TestShutdownGivesUpAfterFlushTimeout(t *testing.T) {
	saved := flushTimeout
	flushTimeout = 300 * time.Millisecond
	defer func() { flushTimeout = saved }()

	gate := make(chan struct{})
	defer close(gate)
	fb := startFakeBroker(t, &fakeBroker{ackGate: gate})
	publisher := newTestPublisher(t, fb)

	for i := 0; i < 5; i++ {
		if _, err := publisher.Publish([]byte(testKey(i)), []byte("v")); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	done := make(chan error, 1)
	go func() { done <- publisher.Shutdown() }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "5 messages not acknowledged") {
			t.Fatalf("shutdown should report 5 unacked messages, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown did not give up after the flush timeout")
	}
}

func TestShutdownCancelsAStalledLookup(t *testing.T) {
	saved := flushTimeout
	flushTimeout = 300 * time.Millisecond
	defer func() { flushTimeout = saved }()

	fb := startFakeBroker(t, &fakeBroker{
		breakStream: func(n int) (int, int, bool) { return 1, 0, true },
		stallLookup: func(n int) bool { return n > 0 },
	})
	publisher := newTestPublisher(t, fb)
	if _, err := publisher.Publish([]byte(testKey(0)), []byte("v")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	waitFor(t, "a second lookup", func() bool {
		lookups, _ := fb.counts()
		return lookups >= 2
	})
	done := make(chan error, 1)
	go func() { done <- publisher.Shutdown() }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "1 messages not acknowledged") {
			t.Fatalf("shutdown should report 1 unacked message, got %v", err)
		}
	case <-time.After(lookupTimeout / 2):
		t.Fatal("shutdown waited on a stalled lookup")
	}
}

func TestShutdownIgnoresAnUnackedCloseMarker(t *testing.T) {
	saved := flushTimeout
	flushTimeout = 300 * time.Millisecond
	defer func() { flushTimeout = saved }()

	gate := make(chan struct{})
	defer close(gate)
	fb := startFakeBroker(t, &fakeBroker{ackGate: gate})
	publisher := newTestPublisher(t, fb)
	publisher.FinishPublish()
	if err := publisher.Shutdown(); err != nil {
		t.Fatalf("nothing was published, got %v", err)
	}
}

type countedCredentials struct {
	credentials.TransportCredentials
	handshakes atomic.Int32
}

func (c *countedCredentials) ClientHandshake(ctx context.Context, authority string, conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	c.handshakes.Add(1)
	return c.TransportCredentials.ClientHandshake(ctx, authority, conn)
}

func TestBootstrapUsesPublisherCredentials(t *testing.T) {
	for _, rpc := range []string{"configure", "lookup"} {
		t.Run(rpc, func(t *testing.T) {
			broker := startFakeBroker(t, &fakeBroker{})
			for i := 0; i < 2; i++ {
				creds := &countedCredentials{TransportCredentials: insecure.NewCredentials()}
				p := &TopicPublisher{
					config:         &PublisherConfiguration{Brokers: []string{broker.addr}, Topic: topic.NewTopic("test", rpc)},
					grpcDialOption: grpc.WithTransportCredentials(creds),
				}
				var err error
				if rpc == "configure" {
					err = p.doConfigureTopic(t.Context())
				} else {
					_, err = p.doLookupTopicPartitions(t.Context())
				}
				if err != nil || creds.handshakes.Load() == 0 {
					t.Fatalf("publisher %d: handshake count %d, error %v", i, creds.handshakes.Load(), err)
				}
			}
		})
	}
}

func TestNewTopicPublisherStopsWhenItsContextEnds(t *testing.T) {
	fb := startFakeBroker(t, &fakeBroker{failLookups: true})
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := NewTopicPublisher(ctx, &PublisherConfiguration{
			Topic:          topic.NewTopic("test", t.Name()),
			PartitionCount: 1,
			Brokers:        []string{fb.addr},
			PublisherName:  "test",
		})
		result <- err
	}()
	waitFor(t, "lookups to be retried", func() bool { lookups, _ := fb.counts(); return lookups >= 2 })
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("NewTopicPublisher = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("NewTopicPublisher kept waiting for its partitions after its context ended")
	}
	lookups, _ := fb.counts()
	time.Sleep(lookupMaxBackoff + time.Second)
	if after, _ := fb.counts(); after != lookups {
		t.Fatalf("lookups went on after the start was cancelled: %d then %d", lookups, after)
	}
}

func TestNewTopicPublisherStopsWhenItsContextEndsDuringConfigure(t *testing.T) {
	fb := startFakeBroker(t, &fakeBroker{stallConfigure: true})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := NewTopicPublisher(ctx, &PublisherConfiguration{
		Topic:          topic.NewTopic("test", t.Name()),
		PartitionCount: 1,
		Brokers:        []string{fb.addr},
		PublisherName:  "test",
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("NewTopicPublisher = %v, want context.DeadlineExceeded", err)
	}
}

// lateTimerCtx reports its deadline as behind us once passed is closed, while
// its own timer has not run yet and Err is still nil.
type lateTimerCtx struct {
	context.Context
	passed chan struct{}
}

func (c lateTimerCtx) Deadline() (time.Time, bool) {
	select {
	case <-c.passed:
		return time.Now(), true
	default:
		return c.Context.Deadline()
	}
}

func TestNewTopicPublisherReportsItsDeadlineBeforeItsTimerRuns(t *testing.T) {
	passed := make(chan struct{})
	fb := startFakeBroker(t, &fakeBroker{configureSawDeadline: passed})
	timer, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := NewTopicPublisher(lateTimerCtx{Context: timer, passed: passed}, &PublisherConfiguration{
		Topic:          topic.NewTopic("test", t.Name()),
		PartitionCount: 1,
		Brokers:        []string{fb.addr},
		PublisherName:  "test",
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("NewTopicPublisher = %v, want context.DeadlineExceeded", err)
	}
}

func TestNewTopicPublisherNamesTheBrokerThatFailedConfigure(t *testing.T) {
	saved := configureTopicTimeout
	configureTopicTimeout = 100 * time.Millisecond
	t.Cleanup(func() { configureTopicTimeout = saved })
	hung := startFakeBroker(t, &fakeBroker{stallConfigure: true})
	_, err := NewTopicPublisher(context.Background(), &PublisherConfiguration{
		Topic:          topic.NewTopic("test", t.Name()),
		PartitionCount: 1,
		Brokers:        []string{hung.addr},
		PublisherName:  "test",
	})
	if err == nil || !strings.Contains(err.Error(), hung.addr) {
		t.Fatalf("NewTopicPublisher = %v, want an error naming %s", err, hung.addr)
	}
}

func TestNewTopicPublisherMovesPastABrokerThatHangsOnConfigure(t *testing.T) {
	saved := configureTopicTimeout
	configureTopicTimeout = 100 * time.Millisecond
	t.Cleanup(func() { configureTopicTimeout = saved })
	hung := startFakeBroker(t, &fakeBroker{stallConfigure: true})
	healthy := startFakeBroker(t, &fakeBroker{})

	result := make(chan error, 1)
	go func() {
		publisher, err := NewTopicPublisher(context.Background(), &PublisherConfiguration{
			Topic:          topic.NewTopic("test", t.Name()),
			PartitionCount: 1,
			Brokers:        []string{hung.addr, healthy.addr},
			PublisherName:  "test",
		})
		if err == nil {
			publisher.closeInput(nil)
			publisher.stop()
			<-publisher.schedulerDone
		}
		result <- err
	}()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("NewTopicPublisher = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("NewTopicPublisher kept waiting on a broker that does not answer ConfigureTopic")
	}
}

func TestPublishRecordReportsItsAck(t *testing.T) {
	gate := make(chan struct{})
	fb := startFakeBroker(t, &fakeBroker{ackGate: gate})
	recordType := &schema_pb.RecordType{Fields: []*schema_pb.Field{{Name: "name", Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: schema_pb.ScalarType_STRING}}}}}
	publisher, err := NewTopicPublisher(t.Context(), &PublisherConfiguration{
		Topic:          topic.NewTopic("test", t.Name()),
		PartitionCount: 1,
		Brokers:        []string{fb.addr},
		PublisherName:  "test",
		RecordType:     recordType,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		publisher.closeInput(nil)
		publisher.stop()
		<-publisher.schedulerDone
	})

	acked, err := publisher.PublishRecord([]byte("key"), &schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"name": {Kind: &schema_pb.Value_StringValue{StringValue: "v"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-acked:
		t.Fatal("ack reported before the broker acked")
	case <-time.After(100 * time.Millisecond):
	}
	close(gate)
	select {
	case <-acked:
	case <-time.After(10 * time.Second):
		t.Fatal("ack of the record not reported")
	}
}

func TestPublishReportsTheAckOfEachMessage(t *testing.T) {
	gate := make(chan struct{})
	fb := startFakeBroker(t, &fakeBroker{
		ackGate: gate,
		// the first stream takes the message without acking it, then dies
		breakStream: func(n int) (int, int, bool) { return 1, 0, n == 0 },
	})
	publisher := newTestPublisher(t, fb)

	acked, err := publisher.Publish([]byte("key"), []byte("v"))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a second stream", func() bool { _, streams := fb.counts(); return streams >= 2 })
	select {
	case <-acked:
		t.Fatal("ack reported before the broker acked")
	case <-time.After(100 * time.Millisecond):
	}
	close(gate)
	select {
	case <-acked:
	case <-time.After(10 * time.Second):
		t.Fatal("ack of the resent message not reported")
	}
	if got := fb.storedKeys()["key"]; got != 1 {
		t.Fatalf("stored %d copies, want 1", got)
	}
}
