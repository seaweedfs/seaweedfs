package master

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestMasterTimeline_RecordsPlacementVerified(t *testing.T) {
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{
		ExpectedSlotsPerVolume: 3,
	})
	defer closeTestMaster(t, h)
	seedObservationSnapshotVolume(t, h)
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	ingestObservationSnapshotRF3(t, h, true, true, true)

	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatalf("product tick: %v", err)
	}
	timeline, err := newServices(h).GetVolumeTimeline(context.Background(), &control.GetVolumeTimelineRequest{VolumeId: "pvc-a"})
	if err != nil {
		t.Fatalf("timeline: %v", err)
	}
	if !timelineHasEvent(timeline.GetEvents(), "placement_verified", "placement_verified") {
		t.Fatalf("timeline=%+v missing placement_verified", timeline.GetEvents())
	}
}

func TestMasterTimeline_RecordsPromotionCandidateEvaluation(t *testing.T) {
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{
		ExpectedSlotsPerVolume: 3,
	})
	defer closeTestMaster(t, h)
	seedObservationSnapshotVolume(t, h)
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	ingestObservationSnapshotRF3(t, h, true, true, true)
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatalf("initial product tick: %v", err)
	}
	initial := waitAuthorityLine(t, h.Publisher(), "pvc-a")
	establishVolume(t, h, "pvc-a")
	h.SetPromotionEvidenceProvider(staticPromotionProbe{
		result: PromotionProbeResult{
			AckProfile:   "sync-quorum",
			SyncAckLSN:   52,
			CurrentKnown: true,
			Current: PromotionCandidateEvidence{
				ReplicaID:  initial.ReplicaID,
				Ready:      false,
				DurableLSN: 52,
			},
			Candidates: []PromotionCandidateEvidence{
				{ReplicaID: "r2", Ready: true, DurableLSN: 52},
				{ReplicaID: "r3", Ready: true, DurableLSN: 45},
			},
		},
	})
	ingestRF3ObservationForServersWithReady(t, h, "pvc-a", "node-a", "node-b", "node-c",
		false, false,
		true, true,
		true, true)
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatalf("failover product tick: %v", err)
	}

	timeline, err := newServices(h).GetVolumeTimeline(context.Background(), &control.GetVolumeTimelineRequest{VolumeId: "pvc-a"})
	if err != nil {
		t.Fatalf("timeline: %v", err)
	}
	if !timelineHasEvent(timeline.GetEvents(), "promotion_candidate_evaluated", "candidate_covers_required_frontier") {
		t.Fatalf("timeline=%+v missing promotion-ready candidate event", timeline.GetEvents())
	}
	if !timelineHasEvent(timeline.GetEvents(), "promotion_candidate_evaluated", "candidate_frontier_behind") {
		t.Fatalf("timeline=%+v missing behind candidate event", timeline.GetEvents())
	}
}

// The timeline holds the last 1024 events of all volumes. What a tick of the
// product loop finds again is not recorded again: that a placement is
// verified, what the gate thinks of the candidates, and that none is ready.
func TestMasterTimeline_ATickThatFindsNothingNewRecordsNothing(t *testing.T) {
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{
		ExpectedSlotsPerVolume: 3,
	})
	defer closeTestMaster(t, h)
	seedObservationSnapshotVolume(t, h)
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	ingestObservationSnapshotRF3(t, h, true, true, true)
	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	waitAuthorityPublished(t, h, "pvc-a")
	establishVolume(t, h, "pvc-a")
	recordedIn := func(ticks int, candidatesReady bool) int {
		t.Helper()
		h.SetPromotionEvidenceProvider(staticPromotionProbe{result: PromotionProbeResult{AckProfile: "sync-quorum", SyncAckKnown: true, CurrentKnown: true, Current: PromotionCandidateEvidence{ReplicaID: "r1", Ready: true},
			Candidates: []PromotionCandidateEvidence{{ReplicaID: "r2", Ready: candidatesReady, DurableLSN: 1}, {ReplicaID: "r3", Ready: candidatesReady, DurableLSN: 1}}}})
		before := len(h.events.list(""))
		for range ticks {
			h.loopSkip.valid = false // a pass over all placements
			if _, err := h.RunLifecycleProductTick(); err != nil {
				t.Fatal(err)
			}
		}
		return len(h.events.list("")) - before
	}
	if n := recordedIn(1, true); n != 2 {
		t.Fatalf("a tick that probes two ready candidates records %d events; want 2", n)
	}
	if n := recordedIn(10, true); n != 0 {
		t.Fatalf("10 ticks that find the same record %d events; want 0", n)
	}
	if n := recordedIn(10, false); n != 3 {
		t.Fatalf("10 ticks without a ready candidate record %d events; want 3, one for each and one for the volume", n)
	}
	h.gateSaysNew("pvc-gone", "a volume that was deleted")
	recordedIn(1, false)
	if _, kept := h.gateSaid["pvc-a"]; len(h.gateSaid) != 1 || !kept {
		t.Fatalf("the gate remembers what it said of %d volumes; want only pvc-a", len(h.gateSaid))
	}
}

func TestMasterTimeline_RecordsAuthorityPublishedAfterMint(t *testing.T) {
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{
		ExpectedSlotsPerVolume: 3,
	})
	defer closeTestMaster(t, h)
	seedObservationSnapshotVolume(t, h)
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	ingestObservationSnapshotRF3(t, h, true, true, true)

	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatalf("product tick: %v", err)
	}
	waitAuthorityPublished(t, h, "pvc-a")
}

// waitAuthorityPublished waits for volumeID's authority line and then,
// bounded, for the authority_published event of that mint in the timeline.
// The line is visible before the event is there: the publisher releases its
// state lock and only then runs its observer, which appends the event.
func waitAuthorityPublished(t *testing.T, h *Host, volumeID string) {
	t.Helper()
	line := waitAuthorityLine(t, h.Publisher(), volumeID)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var last error
	if err := waits.Poll(ctx, "the authority_published event of "+volumeID, 10*time.Millisecond, func(ctx context.Context) (bool, error) {
		timeline, err := newServices(h).GetVolumeTimeline(ctx, &control.GetVolumeTimelineRequest{VolumeId: volumeID})
		if err != nil {
			return false, err
		}
		last = authorityPublishedFor(timeline.GetEvents(), line)
		return last == nil, nil
	}); err != nil {
		t.Fatalf("%v (last check: %v)", err, last)
	}
}

// authorityPublishedFor is nil when events hold the authority_published event
// of line: its replica, epoch and endpoint version, so the event belongs to
// that mint (an event is appended only after its mint is visible).
func authorityPublishedFor(events []*control.ClusterEvent, line authority.AuthorityBasis) error {
	var other *control.ClusterEvent
	for _, e := range events {
		if e.GetEventType() != "authority_published" || e.GetReasonCode() != "candidate_covers_required_frontier" || strings.TrimSpace(e.GetEventId()) == "" {
			continue
		}
		if e.GetReplicaId() == line.ReplicaID && e.GetEpoch() == line.Epoch && e.GetEndpointVersion() == line.EndpointVersion {
			return nil
		}
		other = e
	}
	if other != nil {
		return fmt.Errorf("authority_published names replica %s epoch %d endpoint_version %d; the line is replica %s epoch %d endpoint_version %d",
			other.GetReplicaId(), other.GetEpoch(), other.GetEndpointVersion(), line.ReplicaID, line.Epoch, line.EndpointVersion)
	}
	return fmt.Errorf("no authority_published event in %d events", len(events))
}

func TestClusterEvidenceService_WatchClusterEventsCursor(t *testing.T) {
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{
		ExpectedSlotsPerVolume: 3,
	})
	defer closeTestMaster(t, h)
	seedObservationSnapshotVolume(t, h)
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	ingestObservationSnapshotRF3(t, h, true, true, true)

	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatalf("product tick: %v", err)
	}
	waitAuthorityPublished(t, h, "pvc-a")

	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc client: %v", err)
	}
	defer conn.Close()
	client := control.NewClusterEvidenceServiceClient(conn)

	firstCtx, firstCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer firstCancel()
	first, err := client.WatchClusterEvents(firstCtx, &control.WatchClusterEventsRequest{})
	if err != nil {
		t.Fatalf("first watch: %v", err)
	}
	firstEvents := drainWatchEvents(t, first)
	if len(firstEvents) == 0 {
		t.Fatal("first watch returned no events")
	}
	cursor := firstEvents[0].GetEventId()

	secondCtx, secondCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer secondCancel()
	second, err := client.WatchClusterEvents(secondCtx, &control.WatchClusterEventsRequest{SinceEventId: cursor})
	if err != nil {
		t.Fatalf("second watch: %v", err)
	}
	secondEvents := drainWatchEvents(t, second)
	for _, event := range secondEvents {
		if event.GetEventId() == cursor {
			t.Fatalf("cursor event replayed: %s in %+v", cursor, secondEvents)
		}
	}
	if !containsEventType(secondEvents, "authority_published") {
		t.Fatalf("events after cursor=%+v missing authority_published", secondEvents)
	}
}

func TestClusterEvidenceService_WatchClusterEventsStreamsNewEvents(t *testing.T) {
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{
		ExpectedSlotsPerVolume: 3,
	})
	defer closeTestMaster(t, h)
	seedObservationSnapshotVolume(t, h)
	seedRF3PlacementForServers(t, h, "pvc-a", "node-a", "node-b", "node-c")
	ingestObservationSnapshotRF3(t, h, true, true, true)

	if _, err := h.RunLifecycleProductTick(); err != nil {
		t.Fatalf("product tick: %v", err)
	}
	waitAuthorityPublished(t, h, "pvc-a")

	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc client: %v", err)
	}
	defer conn.Close()
	client := control.NewClusterEvidenceServiceClient(conn)

	snapshot, err := client.GetClusterStatus(context.Background(), &control.GetClusterStatusRequest{})
	if err != nil {
		t.Fatalf("cluster status: %v", err)
	}
	if len(snapshot.GetEvents()) == 0 {
		t.Fatal("expected seeded events")
	}
	cursor := snapshot.GetEvents()[len(snapshot.GetEvents())-1].GetEventId()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := client.WatchClusterEvents(ctx, &control.WatchClusterEventsRequest{SinceEventId: cursor})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	if _, err := control.NewObservationServiceClient(conn).ReportClusterEvent(context.Background(), &control.ClusterEvent{
		EventType: "csi_reattach_observed",
		Severity:  "info",
		VolumeId:  "pvc-a",
		NodeName:  "node-b",
		NewValue:  "10.0.0.2:3260",
	}); err != nil {
		t.Fatalf("report event: %v", err)
	}
	event, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv new event: %v", err)
	}
	if event.GetEventType() != "csi_reattach_observed" || event.GetEventId() == "" {
		t.Fatalf("event=%+v want streamed csi_reattach_observed with event_id", event)
	}
}

func timelineHasEvent(events []*control.ClusterEvent, eventType, reason string) bool {
	for _, event := range events {
		if event.GetEventType() == eventType && event.GetReasonCode() == reason && strings.TrimSpace(event.GetEventId()) != "" {
			return true
		}
	}
	return false
}

func drainWatchEvents(t *testing.T, stream control.ClusterEvidenceService_WatchClusterEventsClient) []*control.ClusterEvent {
	t.Helper()
	var out []*control.ClusterEvent
	for {
		event, err := stream.Recv()
		if err == io.EOF {
			return out
		}
		if status.Code(err) == codes.DeadlineExceeded || status.Code(err) == codes.Canceled {
			return out
		}
		if err != nil {
			t.Fatalf("recv watch event: %v", err)
		}
		out = append(out, event)
	}
}

func containsEventType(events []*control.ClusterEvent, eventType string) bool {
	for _, event := range events {
		if event.GetEventType() == eventType {
			return true
		}
	}
	return false
}
