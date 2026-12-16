package meta_cache

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// scriptedFilerClient answers each subscription with a script: its responses
// in order, then nothing until the follow ends. drained closes once the
// follow has asked for more than the script holds, so every scripted response
// has been handled.
type scriptedFilerClient struct {
	filer_pb.SeaweedFilerClient
	responses []*filer_pb.SubscribeMetadataResponse
	drained   chan struct{}
}

func (c *scriptedFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c)
}

func (c *scriptedFilerClient) AdjustedUrl(*filer_pb.Location) string { return "" }

func (c *scriptedFilerClient) GetDataCenter() string { return "" }

func (c *scriptedFilerClient) SubscribeMetadata(ctx context.Context, _ *filer_pb.SubscribeMetadataRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.SubscribeMetadataResponse], error) {
	return &scriptedStream{ctx: ctx, client: c, responses: c.responses}, nil
}

type scriptedStream struct {
	grpc.ClientStream
	ctx       context.Context
	client    *scriptedFilerClient
	responses []*filer_pb.SubscribeMetadataResponse
}

func (s *scriptedStream) Recv() (*filer_pb.SubscribeMetadataResponse, error) {
	if len(s.responses) > 0 {
		resp := s.responses[0]
		s.responses = s.responses[1:]
		return resp, nil
	}
	select {
	case <-s.client.drained:
	default:
		close(s.client.drained)
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

// followToEnd runs the mount's subscription against a scripted filer until it
// has handled every response, then ends it as an unmount or a handover does,
// and returns the position a successor would resume from.
func followToEnd(t *testing.T, startTsNs int64, responses ...*filer_pb.SubscribeMetadataResponse) int64 {
	t.Helper()
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{})
	t.Cleanup(mc.Shutdown)
	client := &scriptedFilerClient{responses: responses, drained: make(chan struct{})}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		SubscribeMetaEvents(ctx, mc, 1, client, nil, "/", startTsNs, false, nil, nil)
	}()
	select {
	case <-client.drained:
	case <-time.After(10 * time.Second):
		t.Fatal("the follow did not take the scripted responses")
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the follow did not end")
	}
	return mc.SubscribedTsNs()
}

func subtreeEvent(tsNs int64) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
		NewEntry: &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}},
	}}
}

// A quiet subtree has no event to move the position a successor resumes
// from; the filer's marker for the events it skipped moves the stream's own
// resume position instead. The follow hands that over when it ends, so a
// process taking the mount over resumes near the head of the log, not at the
// subtree's last event a day back.
func TestSubscriptionPositionTakesTheStreamsResumePosition(t *testing.T) {
	lastEvent := time.Now().Add(-48 * time.Hour).UnixNano()
	marker := lastEvent + int64(24*time.Hour)

	got := followToEnd(t, lastEvent-1,
		subtreeEvent(lastEvent),
		&filer_pb.SubscribeMetadataResponse{TsNs: marker, EventNotification: &filer_pb.EventNotification{}},
	)
	if got != marker {
		t.Fatalf("a successor resumes from %v, want the marker's %v", time.Unix(0, got).UTC(), time.Unix(0, marker).UTC())
	}
}

// Without a marker the stream resumes from the subtree's last event, and so
// does a successor: the note at the end does not carry the position past what
// the stream handled.
func TestSubscriptionPositionStaysAtTheLastEventWithoutProgress(t *testing.T) {
	lastEvent := time.Now().Add(-time.Hour).UnixNano()
	if got := followToEnd(t, lastEvent-1, subtreeEvent(lastEvent)); got != lastEvent {
		t.Fatalf("a successor resumes from %d, want the last event's %d", got, lastEvent)
	}
}
