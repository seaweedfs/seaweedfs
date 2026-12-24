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
