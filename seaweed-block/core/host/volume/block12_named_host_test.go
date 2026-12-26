package volume

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// Block 1.2: the host of a NAMED volume has no master half. Nothing is
// dialled, no loop is started, and its view is the provider's record binding
// itself: one source, no copy kept in step.

func namedHostConfig() Config {
	return Config{Named: true, ServerID: "s1", VolumeID: "n1", ReplicaID: "r1", DataAddr: "127.0.0.1:19101", CtrlAddr: "127.0.0.1:19102"}
}

func TestANamedHostDialsNoMasterAndStartsNoLoop(t *testing.T) {
	h, err := New(namedHostConfig())
	if err != nil {
		t.Fatalf("a named host with no master address: %v", err)
	}
	if h.conn != nil || h.obsCli != nil || h.asnCli != nil {
		t.Fatalf("a named host has a master connection or client: conn %v obs %v asn %v", h.conn != nil, h.obsCli != nil, h.asnCli != nil)
	}
	if ctx := h.Start(); ctx == nil {
		t.Fatal("Start returned no context")
	}
	if h.loops != 0 {
		t.Fatalf("a named host started %d master loops; want none (heartbeat, assignment, probe rounds, role retry)", h.loops)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestANamedHostRefusesAMasterAddress(t *testing.T) {
	cfg := namedHostConfig()
	cfg.MasterAddr = "127.0.0.1:9333"
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "named") {
		t.Fatalf("a named host given a master address: %v; want refused (no fallback to the master's path)", err)
	}
	cfg = namedHostConfig()
	cfg.WorkspaceLease = true
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "named") {
		t.Fatalf("a named host given the master's lease: %v; want refused", err)
	}
}

// The view of a named host IS the provider's binding: not bound (or no
// provider yet) it is the volume and replica, not healthy; bound it is the
// bound line as it is; and it follows the binding at once, holding no copy.
func TestANamedHostsViewIsTheProvidersBinding(t *testing.T) {
	h, err := New(namedHostConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	unbound := frontend.Projection{VolumeID: "n1", ReplicaID: "r1"}
	if got := h.ProjectionView().Projection(); got != unbound {
		t.Fatalf("before any binding: %+v; want %+v", got, unbound)
	}
	line := frontend.Projection{VolumeID: "n1", ReplicaID: "r1", Epoch: 7, EndpointVersion: 1, Healthy: true}
	bound := false
	h.SetNamedBinding(func() (frontend.Projection, bool) { return line, bound })
	if got := h.ProjectionView().Projection(); got != unbound {
		t.Fatalf("a provider not bound yet: %+v; want %+v", got, unbound)
	}
	bound = true
	if got := h.ProjectionView().Projection(); got != line {
		t.Fatalf("bound: %+v; want the bound line %+v", got, line)
	}
	line.Epoch = 8 // a new attach: a new accepted write
	if got := h.ProjectionView().Projection(); got.Epoch != 8 {
		t.Fatalf("after the binding moved: epoch %d; want 8 (the view keeps no copy)", got.Epoch)
	}
	bound = false
	if got := h.ProjectionView().Projection(); got != unbound {
		t.Fatalf("after the binding ended: %+v; want %+v", got, unbound)
	}
}

// Control: an unnamed host is as it was: the master address is required.
func TestAnUnnamedHostStillNeedsTheMaster(t *testing.T) {
	cfg := namedHostConfig()
	cfg.Named = false
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "MasterAddr required") {
		t.Fatalf("an unnamed host with no master address: %v; want it required", err)
	}
}
