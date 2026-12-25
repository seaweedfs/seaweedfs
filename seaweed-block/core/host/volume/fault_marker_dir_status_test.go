package volume

import (
	"slices"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// BACKLOG 116 B3: the fault marker directory's device is reported on
// /status: shared and unknown carry a warning, separate does not. It is never
// a refusal (the status stays ready).
func TestStatusReportsTheFaultMarkerDirDevice(t *testing.T) {
	for _, c := range []struct {
		state, warning string
	}{
		{"shared", "fault_marker_dir_shares_store_device"},
		{"unknown", "fault_marker_dir_device_unknown"},
		{"separate", ""},
	} {
		p := stubProjector{p: engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: 1, EndpointVersion: 1}}
		s := NewStatusServer(NewAdapterProjectionView(p, "v1", "r1", nil))
		s.SetDurableStatusSource(stubDurableStatusSource{vols: []durable.VolumeStatus{{VolumeID: "v1", Operational: true}}})
		before := s.statusProjection()
		s.SetFaultMarkerDirDevice(c.state)
		got := s.statusProjection()
		if got.FaultMarkerDirDevice != c.state {
			t.Fatalf("%s: FaultMarkerDirDevice %q; want %q", c.state, got.FaultMarkerDirDevice, c.state)
		}
		if has := slices.Contains(got.Warnings, c.warning); c.warning != "" && !has {
			t.Fatalf("%s: warnings %q; want %q", c.state, got.Warnings, c.warning)
		}
		if c.warning == "" && len(got.Warnings) != len(before.Warnings) {
			t.Fatalf("%s: warnings %q; want none added", c.state, got.Warnings)
		}
		if got.FrontendPrimaryReady != before.FrontendPrimaryReady || got.Healthy != before.Healthy {
			t.Fatalf("%s: readiness changed (%v/%v -> %v/%v): the device is reported, never refused", c.state, before.FrontendPrimaryReady, before.Healthy, got.FrontendPrimaryReady, got.Healthy)
		}
	}
}
