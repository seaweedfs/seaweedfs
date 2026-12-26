package s3notification

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// pubSubServer is an in-memory Pub/Sub service, which the client takes for the
// emulator. Its topic is made with createTopic.
type pubSubServer struct {
	*pstest.Server
	publishes atomic.Int32
	// hold, when set, gets a channel from each publish, which waits for it to close
	hold chan chan struct{}
}

func newPubSubServer(t *testing.T) *pubSubServer {
	s := &pubSubServer{}
	s.Server = pstest.NewServer(pstest.ServerReactorOption{FuncName: "Publish", Reactor: s})
	t.Cleanup(func() { s.Close() })
	t.Setenv("PUBSUB_EMULATOR_HOST", s.Addr)
	return s
}

// React counts a publish and leaves its answer to the server.
func (s *pubSubServer) React(any) (bool, any, error) {
	s.publishes.Add(1)
	if s.hold != nil {
		release := make(chan struct{})
		s.hold <- release
		<-release
	}
	return false, nil, nil
}

func (s *pubSubServer) createTopic(t *testing.T) {
	t.Helper()
	if _, err := s.GServer.CreateTopic(context.Background(), &pubsubpb.Topic{Name: "projects/p/topics/events"}); err != nil {
		t.Fatal(err)
	}
}

func (s *pubSubServer) bodies() []string {
	var bodies []string
	for _, m := range s.Messages() {
		bodies = append(bodies, string(m.Data))
	}
	return bodies
}

func pubSubRegistry(t *testing.T) *Registry {
	t.Helper()
	reg, err := ParseTargets([]byte(`{"targets":[{"name":"g","type":"google_pub_sub","enabled":true,"project_id":"p","topic":"events","allowed_buckets":["*"]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func pubSubDestination(t *testing.T) *googlePubSubDestination {
	t.Helper()
	target, _ := pubSubRegistry(t).Lookup("g")
	dest := newGooglePubSub(target)
	t.Cleanup(func() { dest.Close() })
	return dest
}

func TestGooglePubSubPublishesEachRecordInItsOwnMessage(t *testing.T) {
	server := newPubSubServer(t)
	server.createTopic(t)
	var records []*schema_pb.RecordValue
	var want []string
	for _, name := range append(sequence(0, 11), "test-event") {
		r := namedRecord(name)
		body, err := Render(r)
		if err != nil {
			t.Fatal(err)
		}
		records, want = append(records, r), append(want, string(body))
	}
	if err := pubSubDestination(t).Send(context.Background(), records); err != nil {
		t.Fatal(err)
	}
	got := server.bodies()
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("topic holds %q, want %q", got, want)
	}
}

func TestGooglePubSubReportsUnrenderableRecordsAndSendsNothing(t *testing.T) {
	server := newPubSubServer(t)
	server.createTopic(t)
	dest := pubSubDestination(t)
	dest.render = renderRefusing
	err := dest.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a"), namedRecord("unrenderable"), namedRecord("b")})
	var unrenderable *unrenderableError
	if !errors.As(err, &unrenderable) || !slices.Equal(unrenderable.indexes, []int{1}) {
		t.Fatalf("Send = %v, want record 1 unrenderable", err)
	}
	if got := server.bodies(); len(got) != 0 {
		t.Fatalf("sent %q before reporting the unrenderable record", got)
	}
}

func TestGooglePubSubSendFailsWithoutItsTopicAndAfterClose(t *testing.T) {
	newPubSubServer(t)
	dest := pubSubDestination(t)
	err := dest.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a")})
	if err == nil || !strings.Contains(err.Error(), "publish to projects/p/topics/events: ") {
		t.Fatalf("Send = %v, want the missing topic", err)
	}
	if err := dest.Close(); err != nil {
		t.Fatal(err)
	}
	if err := dest.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a")}); !errors.Is(err, errDestinationClosed) {
		t.Fatalf("Send = %v after Close, want %v", err, errDestinationClosed)
	}
}

func TestGooglePubSubCloseLetsASendInFlightFinish(t *testing.T) {
	server := newPubSubServer(t)
	server.createTopic(t)
	server.hold = make(chan chan struct{})
	dest := pubSubDestination(t)
	sent := make(chan error, 1)
	go func() { sent <- dest.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a")}) }()
	release := <-server.hold
	if err := dest.Close(); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-sent; err != nil {
		t.Fatalf("Send = %v across Close, want it delivered", err)
	}
	if got := server.bodies(); len(got) != 1 {
		t.Fatalf("topic holds %q, want the one record", got)
	}
}

func TestForwarderDeliversAGooglePubSubTargetOnceItsTopicExists(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords("a", "b", "c")
	server := newPubSubServer(t)
	s.forwarder(t, "gw1").Sync(pubSubRegistry(t))

	waitUntil(t, "a second publish to the missing topic", func() bool { return server.publishes.Load() > 1 })
	server.createTopic(t)
	waitUntil(t, "offset 3 stored", func() bool { return s.positions.get(0).Value == 3 })
	var names []string
	for _, body := range server.bodies() {
		names = append(names, bodyNames(t, body)...)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"a", "b", "c"}) {
		t.Fatalf("topic holds %v", names)
	}
}
