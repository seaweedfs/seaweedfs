package weed_server

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func (h *subscribeHarness) deliverFrom(peer pb.ServerAddress, tsNs int64) {
	h.t.Helper()
	if err := h.f.MetaAggregator.DeliverPeerEventForTesting(peer, &filer_pb.SubscribeMetadataResponse{
		Directory:         "/t",
		EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "file"}},
		TsNs:              tsNs,
	}); err != nil {
		h.t.Fatalf("deliver: %v", err)
	}
}

func TestSubscribeLoop_AggregatedEventsAreInTheOrderOfTime(t *testing.T) {
	h := newSubscribeHarness(t)
	ma, r, start := h.heldSubscriber()

	h.deliverFrom(testSelfAddress, start+2)
	h.deliverFrom(testPeerAddress, start+1)
	waitForEvents(t, r, []int64{start + 1}, 3*time.Second)
	reportPeers(ma, start+2)
	waitForEvents(t, r, []int64{start + 1, start + 2}, 3*time.Second)
}

// A read with an end stops at the end of the aggregated log. It must not miss an
// event that is not in the log yet, because it waits for a peer that is behind.
func TestSubscribeLoop_AggregatedReadWithAnEndGetsWaitingEvents(t *testing.T) {
	h := newSubscribeHarness(t)
	ma := h.startAggregator()
	start := time.Now().Add(-500 * time.Millisecond).UnixNano()
	reportPeers(ma, start)
	h.deliverFrom(testPeerAddress, start+1)
	h.deliverFrom(testPeerAddress, time.Now().Add(time.Minute).UnixNano())

	r := h.subscribeAggregated(start, func(req *filer_pb.SubscribeMetadataRequest) { req.UntilNs = time.Now().UnixNano() })
	select {
	case <-r.finished:
		t.Fatal("ended without the event that waits")
	case <-time.After(200 * time.Millisecond):
	}
	reportPeers(ma, start+1)
	select {
	case <-r.finished:
	case <-time.After(3 * time.Second):
		t.Fatal("still waiting, although only a later event waits")
	}
	waitForEvents(t, r, []int64{start + 1}, 3*time.Second)
}

// The same for an event that comes to wait while the read goes on.
func TestSubscribeLoop_AggregatedReadWithAnEndGetsEventsThatComeMeanwhile(t *testing.T) {
	h := newSubscribeHarness(t)
	ma := h.startAggregator()
	start := time.Now().Add(-500 * time.Millisecond).UnixNano()
	reportPeers(ma, start)
	const events = 1500 // more than the sender takes from the read while the client receives nothing
	var want []int64
	for i := range int64(events) {
		want = append(want, start+1+i)
		h.appendAggregated(start + 1 + i)
	}

	r := h.subscribeAggregated(start, func(req *filer_pb.SubscribeMetadataRequest) { req.UntilNs = time.Now().UnixNano() })
	r.stream.mu.Lock()
	reportPeers(ma, start+events)
	time.Sleep(200 * time.Millisecond)
	h.deliverFrom(testPeerAddress, start+events+1)
	r.stream.mu.Unlock()
	select {
	case <-r.finished:
		t.Fatal("ended without the event that waits")
	case <-time.After(200 * time.Millisecond):
	}
	reportPeers(ma, start+events+1)
	waitForEvents(t, r, append(want, start+events+1), 3*time.Second)
	select {
	case <-r.finished:
	case <-time.After(3 * time.Second):
		t.Fatal("still waiting")
	}
}

// The same for a peer that comes back while the read goes on, and may still
// bring an event from before the end.
func TestSubscribeLoop_AggregatedReadWithAnEndWaitsForAPeerThatComesBack(t *testing.T) {
	h := newSubscribeHarness(t)
	ma := h.startAggregator()
	start := time.Now().Add(-500 * time.Millisecond).UnixNano()
	reportPeers(ma, start)
	const events = 1500 // more than the sender takes from the read while the client receives nothing
	var want []int64
	for i := range int64(events) {
		want = append(want, start+1+i)
		h.appendAggregated(start + 1 + i)
	}

	r := h.subscribeAggregated(start, func(req *filer_pb.SubscribeMetadataRequest) { req.UntilNs = time.Now().UnixNano() })
	r.stream.mu.Lock()
	reportPeers(ma, start+events)
	time.Sleep(200 * time.Millisecond)
	back := pb.ServerAddress("back:8888")
	trackPeerOnStore(ma, back)
	r.stream.mu.Unlock()
	select {
	case <-r.finished:
		t.Fatal("ended without the peer that came back")
	case <-time.After(200 * time.Millisecond):
	}
	ma.ReportPeerWatermarksForTesting(back, start+events, start+events)
	select {
	case <-r.finished:
	case <-time.After(3 * time.Second):
		t.Fatal("still waiting")
	}
	waitForEventsAtLeastOnce(t, r, want, 3*time.Second)
}

// An idle heartbeat tells a subscriber that it is up to date.
func TestNoIdleHeartbeatWhileAnEventWaits(t *testing.T) {
	h := newSubscribeHarness(t)
	ma := h.startAggregator()
	at := time.Now().UnixNano()
	expectHeartbeats := func(want int, when string) {
		t.Helper()
		s := &collectingStream{}
		h.fs.maybeSendIdleHeartbeat(&filer_pb.SubscribeMetadataRequest{ClientSupportsIdleHeartbeat: true}, s, ma.MetaLogBuffer, at, at, 0)
		if len(s.messages) != want {
			t.Fatalf("%d heartbeats %s, want %d", len(s.messages), when, want)
		}
	}
	expectHeartbeats(1, "to a subscriber that is up to date")
	h.deliverFrom(testPeerAddress, at)
	expectHeartbeats(0, "while an event waits")
	reportPeers(ma, at)
	expectHeartbeats(1, "after the event")
}

// The same while the event moves from the waiting ones to the log.
func TestNoIdleHeartbeatWhileAnEventIsAppended(t *testing.T) {
	h := newSubscribeHarness(t)
	ma := h.startAggregator()
	start := time.Now().UnixNano()
	for i := range int64(2000) {
		at := start + i
		h.deliverFrom(testPeerAddress, at)
		appended := make(chan struct{})
		go func() {
			reportPeers(ma, at)
			close(appended)
		}()
		s := &collectingStream{}
		for waiting := true; waiting; {
			select {
			case <-appended:
				waiting = false
			default:
			}
			h.fs.maybeSendIdleHeartbeat(&filer_pb.SubscribeMetadataRequest{ClientSupportsIdleHeartbeat: true}, s, ma.MetaLogBuffer, at-1, at-1, 0)
		}
		if len(s.messages) != 0 {
			t.Fatalf("a heartbeat although the subscriber has not got event %d", i)
		}
	}
}
