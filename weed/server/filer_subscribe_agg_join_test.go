package weed_server

import (
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
)

// A client that lags saves the position it has reached and goes on from there
// once the filer has restarted. A peer that joined meanwhile may bring an event
// from before the ones the client had not received yet, so these wait for it.
func TestSubscribeLoop_AggregatedLaggingClientWaitsForAPeerThatJoins(t *testing.T) {
	h := newSubscribeHarness(t)
	ma := h.startAggregator()
	start := time.Now().Add(-500 * time.Millisecond).UnixNano()
	reportPeers(ma, start)
	const events = 1500 // more than the sender takes from the read while the client receives nothing
	at := func(i int64) int64 { return start + i*1000 }
	var logged []int64
	for i := range int64(events) {
		logged = append(logged, at(i+1))
		h.appendAggregated(at(i + 1))
	}

	r := h.subscribeAggregated(start)
	r.stream.mu.Lock()
	reportPeers(ma, at(events))
	for deadline := time.Now().Add(10 * time.Second); !r.stream.sending.Load(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			r.stream.mu.Unlock()
			t.Fatal("no event was let through after the peers reported")
		}
	}
	joined := pb.ServerAddress("joined:8888")
	trackPeerOnStore(ma, joined)
	r.stream.mu.Unlock()
	var received []int64
	for deadline := time.Now().Add(time.Second); len(received) < events && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		received = eventTimestamps(r.stream.snapshot())
	}
	r.cancel()
	<-r.finished
	if len(received) == 0 {
		t.Fatal("the client received nothing")
	}
	position := received[len(received)-1]
	late := at(events-100) + 1
	t.Logf("received %d of %d events before the restart", len(received), events)

	// After the restart every peer brings the last minute again.
	ma = h.startAggregator()
	trackPeerOnStore(ma, joined)
	logged = append(logged, late)
	slices.Sort(logged)
	for _, tsNs := range logged {
		h.appendAggregated(tsNs)
	}
	reportPeers(ma, at(events))
	ma.ReportPeerWatermarksForTesting(joined, at(events), at(events))
	r = h.subscribeAggregated(position)
	waitForEventsAtLeastOnce(t, r, []int64{late}, 3*time.Second)
}
