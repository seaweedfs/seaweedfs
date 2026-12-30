package s3notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// fakeProducer records what it is sent; release, when set, holds a send until closed.
type fakeProducer struct {
	sarama.SyncProducer
	mu       sync.Mutex
	sent     []*sarama.ProducerMessage
	failWith error
	release  chan struct{}
	entered  chan struct{}
	closed   bool
}

func (p *fakeProducer) SendMessages(msgs []*sarama.ProducerMessage) error {
	if p.entered != nil {
		close(p.entered)
	}
	if p.release != nil {
		<-p.release
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		panic("send on a closed producer")
	}
	if p.failWith != nil {
		return p.failWith
	}
	p.sent = append(p.sent, msgs...)
	return nil
}

func (p *fakeProducer) isClosed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.closed
}

func (p *fakeProducer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	return nil
}

func kafkaWith(producer sarama.SyncProducer) *kafkaDestination {
	k := newKafka(&Target{Name: "k", Type: TargetTypeKafka, Hosts: []string{"unused:9092"}, Topic: "events"})
	k.newProducer = func() (sarama.SyncProducer, error) { return producer, nil }
	return k
}

func TestKafkaProducesEachRecordKeyedByItsObject(t *testing.T) {
	producer := &fakeProducer{}
	k := kafkaWith(producer)
	records := []*schema_pb.RecordValue{namedRecord("a.jpg"), namedRecord("b.jpg"), TestEventRecord("photos", "req", 1)}
	if err := k.Send(context.Background(), records); err != nil {
		t.Fatal(err)
	}
	if len(producer.sent) != 3 {
		t.Fatalf("produced %d messages, want 3", len(producer.sent))
	}
	wantKeys := []string{"photos/a.jpg", "photos/b.jpg", "photos/"}
	for i, msg := range producer.sent {
		if msg.Topic != "events" {
			t.Errorf("message %d went to topic %q", i, msg.Topic)
		}
		key, _ := msg.Key.Encode()
		if string(key) != wantKeys[i] {
			t.Errorf("message %d key = %q, want %q", i, key, wantKeys[i])
		}
		value, _ := msg.Value.Encode()
		want, _ := Render(records[i])
		if string(value) != string(want) {
			t.Errorf("message %d = %s, want %s", i, value, want)
		}
	}
	var body Records
	value, _ := producer.sent[0].Value.Encode()
	if err := json.Unmarshal(value, &body); err != nil || len(body.Records) != 1 || body.Records[0].S3.Object.Key != "a.jpg" {
		t.Fatalf("first message is not one AWS record for a.jpg: %s (%v)", value, err)
	}
}

func TestKafkaReportsUnrenderableRecordsAndSendsNothing(t *testing.T) {
	producer := &fakeProducer{}
	k := kafkaWith(producer)
	k.render = renderRefusing
	err := k.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a"), namedRecord("unrenderable"), namedRecord("b")})
	var unrenderable *unrenderableError
	if !errors.As(err, &unrenderable) || len(unrenderable.indexes) != 1 || unrenderable.indexes[0] != 1 {
		t.Fatalf("Send = %v, want record 1 unrenderable", err)
	}
	if len(producer.sent) != 0 {
		t.Fatalf("produced %d messages before reporting the unrenderable one", len(producer.sent))
	}
}

// A cluster that cannot be reached when the gateway starts is retried at the
// next send, not given up on.
func TestKafkaRetriesBuildingTheProducer(t *testing.T) {
	producer := &fakeProducer{}
	k := kafkaWith(nil)
	builds := 0
	k.newProducer = func() (sarama.SyncProducer, error) {
		builds++
		if builds == 1 {
			return nil, sarama.ErrOutOfBrokers
		}
		return producer, nil
	}
	records := []*schema_pb.RecordValue{namedRecord("a")}
	if err := k.Send(context.Background(), records); !errors.Is(err, sarama.ErrOutOfBrokers) {
		t.Fatalf("first Send = %v, want the connect error", err)
	}
	if err := k.Send(context.Background(), records); err != nil {
		t.Fatalf("second Send = %v", err)
	}
	if err := k.Send(context.Background(), records); err != nil {
		t.Fatalf("third Send = %v", err)
	}
	if builds != 2 || len(producer.sent) != 2 {
		t.Fatalf("built %d producers and produced %d messages, want 2 and 2", builds, len(producer.sent))
	}
}

func TestKafkaReturnsAFailedProduce(t *testing.T) {
	k := kafkaWith(&fakeProducer{failWith: sarama.ErrNotEnoughReplicas})
	if err := k.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a")}); !errors.Is(err, sarama.ErrNotEnoughReplicas) {
		t.Fatalf("Send = %v, want the produce error", err)
	}
}

// Closing a destination whose send is in flight waits for it, since closing a
// sarama producer under a send panics; a later send is refused.
func TestKafkaCloseLeavesTheProducerToTheSendInFlight(t *testing.T) {
	producer := &fakeProducer{release: make(chan struct{}), entered: make(chan struct{})}
	k := kafkaWith(producer)
	sent := make(chan error, 1)
	go func() { sent <- k.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a")}) }()
	<-producer.entered

	closed := make(chan struct{})
	go func() {
		_ = k.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for the send in flight")
	}
	if producer.isClosed() {
		t.Fatal("the producer was closed under a send")
	}
	close(producer.release)
	if err := <-sent; err != nil {
		t.Fatalf("Send = %v", err)
	}
	waitUntil(t, "the producer closed as the send ended", producer.isClosed)
	producer.entered = nil
	if err := k.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("b")}); !errors.Is(err, errDestinationClosed) {
		t.Fatalf("Send after Close = %v, want errDestinationClosed", err)
	}
}

// A send that ctx ends returns at once, and the next one waits for the
// abandoned produce, so an object's messages are never produced out of order.
func TestKafkaSendReturnsWhenItsContextEnds(t *testing.T) {
	producer := &fakeProducer{release: make(chan struct{}), entered: make(chan struct{})}
	k := kafkaWith(producer)
	ctx, cancel := context.WithCancel(context.Background())
	sent := make(chan error, 1)
	go func() { sent <- k.Send(ctx, []*schema_pb.RecordValue{namedRecord("a")}) }()
	<-producer.entered
	cancel()
	select {
	case err := <-sent:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Send = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not return when its context ended")
	}

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer waitCancel()
	if err := k.Send(waitCtx, []*schema_pb.RecordValue{namedRecord("b")}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send during the abandoned produce = %v, want it to wait for its turn", err)
	}
	producer.entered = nil
	close(producer.release)
	if err := k.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("c")}); err != nil {
		t.Fatalf("Send = %v", err)
	}
	if got := producer.keys(); !slices.Equal(got, []string{"photos/a", "photos/c"}) {
		t.Fatalf("produced keys %v", got)
	}
}

func TestKafkaProducerWaitsForAllReplicas(t *testing.T) {
	broker := sarama.NewMockBroker(t, 1)
	defer broker.Close()
	broker.SetHandlerByMap(map[string]sarama.MockResponse{
		"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t).SetApiKeys([]sarama.ApiVersionsResponseKey{
			{ApiKey: 0, MaxVersion: 8}, // Produce
			{ApiKey: 3, MaxVersion: 8}, // Metadata
		}),
		"MetadataRequest": sarama.NewMockMetadataResponse(t).
			SetBroker(broker.Addr(), broker.BrokerID()).
			SetLeader("events", 0, broker.BrokerID()),
		"ProduceRequest": sarama.NewMockProduceResponse(t).SetError("events", 0, sarama.ErrNoError),
	})

	k := newKafka(&Target{Name: "k", Type: TargetTypeKafka, Hosts: []string{broker.Addr()}, Topic: "events"})
	defer k.Close()
	if err := k.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a"), namedRecord("b")}); err != nil {
		t.Fatal(err)
	}
	var produces int
	for _, rr := range broker.History() {
		if req, ok := rr.Request.(*sarama.ProduceRequest); ok {
			produces++
			if req.RequiredAcks != sarama.WaitForAll {
				t.Fatalf("produce asked for acks %d, want all in-sync replicas", req.RequiredAcks)
			}
		}
	}
	if produces == 0 {
		t.Fatal("the broker saw no produce request")
	}
}

func TestNewDestinationForKafkaTargets(t *testing.T) {
	if _, ok := newDestination(&Target{Name: "k", Type: TargetTypeKafka, Hosts: []string{"h:9092"}, Topic: "t"}).(*kafkaDestination); !ok {
		t.Fatal("a kafka target has no kafka destination")
	}
}

func kafkaRegistry(t *testing.T, name, topic string) *Registry {
	t.Helper()
	reg, err := ParseTargets([]byte(fmt.Sprintf(`{"targets":[{"name":%q,"type":"kafka","enabled":true,"hosts":["unused:9092"],"topic":%q,"allowed_buckets":["*"]}]}`, name, topic)))
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func (p *fakeProducer) keys() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var keys []string
	for _, msg := range p.sent {
		key, _ := msg.Key.Encode()
		keys = append(keys, string(key))
	}
	return keys
}

func TestForwarderDeliversAKafkaTargetInOffsetOrder(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords("a", "b", "c")
	producer := &fakeProducer{}
	f := s.forwarder(t, "gw1")
	f.newDestination = func(t *Target) destination { return kafkaWith(producer) }
	f.Sync(kafkaRegistry(t, "stream", "events"))

	waitUntil(t, "three messages produced", func() bool { return len(producer.keys()) == 3 })
	waitUntil(t, "offset 3 stored", func() bool { return s.positions.get(0).Value == 3 })
	if got, want := producer.keys(), []string{"photos/a", "photos/b", "photos/c"}; !slices.Equal(got, want) {
		t.Fatalf("produced %v, want %v", got, want)
	}
}

// A target whose settings change gets a new destination, and the old one is
// closed; stopping the forwarder closes the one in use.
func TestForwarderClosesTheDestinationsItReplaces(t *testing.T) {
	s := newForwarderSetup(t)
	f := s.forwarder(t, "gw1")
	var mu sync.Mutex
	var producers []*fakeProducer
	f.newDestination = func(t *Target) destination {
		p := &fakeProducer{}
		mu.Lock()
		producers = append(producers, p)
		mu.Unlock()
		k := kafkaWith(p)
		k.producer = p // built, as a send would have
		return k
	}
	isClosed := func(i int) bool {
		mu.Lock()
		p := producers[i]
		mu.Unlock()
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.closed
	}

	f.Sync(kafkaRegistry(t, "moving", "events"))
	f.Sync(kafkaRegistry(t, "moving", "events-v2"))
	waitUntil(t, "the replaced destination closed", func() bool { return isClosed(0) })
	if isClosed(1) {
		t.Fatal("the destination in use was closed")
	}
	f.Close()
	waitUntil(t, "stopping the forwarder closed its destination", func() bool { return isClosed(1) })
}

// replacedDestination is a destination closed by a settings change right
// before the send reached it.
type replacedDestination struct {
	tf   *targetForwarder
	next destination
}

func (d replacedDestination) Send(context.Context, []*schema_pb.RecordValue) error {
	d.tf.current.Store(&forwardSettings{target: d.tf.settings().target, dest: d.next})
	return errDestinationClosed
}

func TestDeliverSendsToTheReplacingDestinationWithoutBackingOff(t *testing.T) {
	tf := &targetForwarder{f: &Forwarder{minBackoff: time.Hour, maxBackoff: time.Hour}, name: "moving"}
	producer := &fakeProducer{}
	tf.current.Store(&forwardSettings{target: &Target{Name: "moving"}, dest: replacedDestination{tf: tf, next: kafkaWith(producer)}})
	lock := &fakeLock{}
	lock.held.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if !tf.deliver(ctx, lock, []*schema_pb.RecordValue{namedRecord("a")}, []int64{0}) {
		t.Fatal("deliver gave up instead of sending to the replacing destination")
	}
	if got := producer.keys(); !slices.Equal(got, []string{"photos/a"}) {
		t.Fatalf("produced keys %v", got)
	}
}
