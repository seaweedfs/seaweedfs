package volume

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type holdMetricsSource struct {
	stubDurableStatusSource
	holds map[string]storage.WALHoldStatus
}

func (s holdMetricsSource) WALHoldStatuses() map[string]storage.WALHoldStatus { return s.holds }

type atomicOnlyHoldSource struct{ holdMetricsSource }

func (atomicOnlyHoldSource) DurableStatuses() []durable.VolumeStatus {
	panic("metrics must not read locked frontiers")
}

func TestWALHoldMetricsAtomicSourceAndAccess(t *testing.T) {
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	s.SetDurableStatusSource(atomicOnlyHoldSource{holdMetricsSource{holds: map[string]storage.WALHoldStatus{"v1": {Degraded: true, ActiveWaiters: 1, Commands: 3, StallAnswers: 2, CapAnswers: 1, WaitNanos: 123}}}})
	for _, tc := range []struct {
		query, remote string
		want          int
	}{
		{"?volume=v1", "127.0.0.1:9000", 200}, {"?volume=other", "127.0.0.1:9000", 404}, {"", "127.0.0.1:9000", 400}, {"?volume=v1", "192.0.2.1:9000", 403},
	} {
		r := httptest.NewRequest("GET", "/metrics"+tc.query, nil)
		r.RemoteAddr = tc.remote
		w := httptest.NewRecorder()
		s.handleWALHoldMetrics(w, r)
		if w.Code != tc.want {
			t.Fatalf("%s %s status%d want%d", tc.remote, tc.query, w.Code, tc.want)
		}
		if tc.want == 200 && !strings.Contains(w.Body.String(), "swblock_wal_reclaim_degraded{volume=\"v1\"} 1\n") {
			t.Fatalf("missing degraded metric: %s", w.Body.String())
		}
	}
}

func TestWALHoldDegradedDoesNotChangeReadiness(t *testing.T) {
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	source := holdMetricsSource{stubDurableStatusSource: stubDurableStatusSource{vols: []durable.VolumeStatus{{VolumeID: "v1", Operational: true}}}}
	s.SetDurableStatusSource(source)
	before := s.statusProjection()
	source.vols[0].Degraded = true
	after := s.statusProjection()
	if !after.Degraded || after.DegradedReason != "wal_reclaim_stalled" {
		t.Fatalf("degraded status: %+v", after)
	}
	if after.FrontendPrimaryReady != before.FrontendPrimaryReady || after.Healthy != before.Healthy {
		t.Fatal("diagnostic changed authority/readiness")
	}
}

func TestWALHoldAtomicStatusDoesNotReadFrontiers(t *testing.T) {
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	s.SetDurableStatusSource(atomicOnlyHoldSource{holdMetricsSource{holds: map[string]storage.WALHoldStatus{"v1": {Degraded: true, ReclaimedBytes: 4096}}}})
	r := httptest.NewRequest("GET", "/status/wal-hold?volume=v1", nil)
	r.RemoteAddr = "127.0.0.1:9000"
	w := httptest.NewRecorder()
	s.handleWALHoldStatus(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "\"Degraded\":true") || !strings.Contains(w.Body.String(), "\"ReclaimedBytes\":4096") {
		t.Fatalf("atomic status: %d %s", w.Code, w.Body.String())
	}
}
