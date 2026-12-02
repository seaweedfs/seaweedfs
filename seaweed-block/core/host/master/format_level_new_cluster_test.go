package master

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Only a master with no prior authority state starts at the current level:
// any reloaded or skipped authority record, or an attestation file in any
// form, is existing state, which keeps its own level (mutant "existing state
// initialised at 1" fails here).
func TestOnlyANewClusterStartsAtLevelOne(t *testing.T) {
	for _, tc := range []struct {
		name              string
		reloaded, skipped int
		absent, want      bool
	}{
		{"no state", 0, 0, true, true},
		{"authority records", 3, 0, true, false},
		{"a skipped record", 0, 1, true, false},
		{"an attestation file", 0, 0, false, false},
	} {
		if got := newClusterAtStart(tc.reloaded, tc.skipped, tc.absent); got != tc.want {
			t.Fatalf("%s: new cluster %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A master started on an empty authority store writes the level-1 envelope
// before it serves: it reports level 1 (also through the read-only
// FormatLevel RPC) with no finalize, and a restart is still at level 1. A
// store in v1.0.x's form (an upgraded cluster) starts at level 0 and reads
// 0 through the same RPC.
func TestANewClusterStartsAtTheCurrentFormatLevel(t *testing.T) {
	authDir, lcDir := t.TempDir(), t.TempDir()
	r := newIsolationRig(t, false, authDir, lcDir)
	if r.m.formatLevel() != 1 || r.m.Publisher().FormatLevel() != 1 {
		t.Fatalf("a new cluster: level %d (publisher %d), want 1", r.m.formatLevel(), r.m.Publisher().FormatLevel())
	}
	resp, err := r.lc.FormatLevel(r.ctx, &control.FormatLevelRequest{})
	if err != nil || resp.GetFormatLevel() != 1 {
		t.Fatalf("FormatLevel on a new cluster: %v %v, want 1", resp, err)
	}
	b, err := os.ReadFile(filepath.Join(authDir, storeAttestationFile))
	if err != nil || !bytes.Contains(b, []byte(`"format_level":1`)) {
		t.Fatalf("a new cluster's attestation file: %s %v, want the level-1 envelope", b, err)
	}
	r.close(t)
	r2 := newIsolationRig(t, false, authDir, lcDir)
	if r2.m.formatLevel() != 1 {
		t.Fatalf("a new cluster after a restart: level %d, want 1", r2.m.formatLevel())
	}

	up := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	resp, err = up.lc.FormatLevel(up.ctx, &control.FormatLevelRequest{})
	if err != nil || resp.GetFormatLevel() != 0 || up.m.formatLevel() != 0 {
		t.Fatalf("an upgraded cluster: RPC %v %v, level %d; want 0", resp, err, up.m.formatLevel())
	}
}

// On a new cluster (level 1) a node that has not reported is unknown, and
// unknown counts as old: placement onto it answers the typed, retryable
// AWAITING_FIRST_REPORT naming it, and the cluster status shows it as
// awaiting report; after its first heartbeat (reads level 1) the same
// placement succeeds and the condition is gone.
func TestANewClusterPlacesOnANodeOnlyAfterItsFirstReport(t *testing.T) {
	r := newIsolationRig(t, false, t.TempDir(), t.TempDir())
	if r.m.formatLevel() != 1 {
		t.Fatalf("setup: level %d, want 1", r.m.formatLevel())
	}
	r.createVolume(t, "fresh")
	if _, err := r.m.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-b", DataAddr: "127.0.0.1:19321", CtrlAddr: "127.0.0.1:19322"}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.RegisterWorkspaceBinding(r.ctx, &control.WorkspaceBinding{VolumeId: "fresh", ServerId: "node-b", DataAddr: "127.0.0.1:19321", CtrlAddr: "127.0.0.1:19322"}); err != nil {
		t.Fatal(err)
	}
	place := func() error {
		_, err := r.ws.PlaceWorkspace(r.ctx, &control.WorkspacePlacement{VolumeId: "fresh", ServerId: "node-b", ReplicaId: "r1"})
		return err
	}
	err := place()
	if status.Code(err) != codes.Unavailable || reasonOf(err) != lifecycleclient.ReasonAwaitingFirstReport || !strings.Contains(status.Convert(err).Message(), `"node-b"`) {
		t.Fatalf("placement before node-b's first report: %v (reason %q), want Unavailable AWAITING_FIRST_REPORT naming node-b", err, reasonOf(err))
	}
	awaiting := func() bool {
		for _, n := range r.m.ObservationSnapshot(time.Now()).Nodes {
			for _, c := range n.Conditions {
				if n.NodeName == "node-b" && c.Reason == "awaiting_first_report" {
					return true
				}
			}
		}
		return false
	}
	if !awaiting() {
		t.Fatal("the cluster status does not show node-b as awaiting report")
	}
	if err := r.fgHeartbeat("node-b", 1); err != nil {
		t.Fatal(err)
	}
	if err := place(); err != nil {
		t.Fatalf("placement after node-b's first report: %v", err)
	}
	if awaiting() {
		t.Fatal("node-b still shows awaiting report after its first heartbeat")
	}
}
