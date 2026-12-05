package master

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/ops"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// Only a master with no prior authority state starts at the current level:
// any reloaded or skipped authority record, or an attestation file in any
// form, is existing state, which keeps its own level (mutant "existing state
// initialised at 1" fails here).
func TestOnlyANewClusterStartsAtLevelOne(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		reloaded, skipped            int
		absent, lifecycleEmpty, want bool
	}{
		{"no state", 0, 0, true, true, true},
		{"authority records", 3, 0, true, true, false},
		{"a skipped record", 0, 1, true, true, false},
		{"an attestation file", 0, 0, false, true, false},
		{"a lifecycle inventory over an empty authority store", 0, 0, true, false, false},
	} {
		if got := newClusterAtStart(tc.reloaded, tc.skipped, tc.absent, tc.lifecycleEmpty); got != tc.want {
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

// On a new cluster (level 1) a node that has not reported is placeable (one
// process per volume, created then started, cannot have reported at its
// placement) and shows as awaiting report; it is not granted until its own
// report: publication alone grants no serving deadline; after its own first
// heartbeat (reads level 1), its lease renewal grants a deadline and the
// condition is gone.
func TestANewClusterPlacesAnUnreportedNodeAndGrantsAfterItsReport(t *testing.T) {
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
	if _, err := r.ws.PlaceWorkspace(r.ctx, &control.WorkspacePlacement{VolumeId: "fresh", ServerId: "node-b", ReplicaId: "r1"}); err != nil {
		t.Fatalf("placement onto node-b before its first report: %v, want placed", err)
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
	grant := func() (bool, error) {
		published := false
		err := r.m.admitWorkspacePublication(authority.AssignmentAsk{VolumeID: "fresh", ReplicaID: "r1", DataAddr: "127.0.0.1:19321", CtrlAddr: "127.0.0.1:19322", Intent: authority.IntentBind},
			func() error { published = true; return nil })
		return published, err
	}
	if published, err := grant(); err != nil || !published {
		t.Fatalf("publication before node-b's report: err %v, published %v; want placed", err, published)
	}
	if err := r.m.Controller().SubmitAssignmentAsk(authority.AssignmentAsk{VolumeID: "fresh", ReplicaID: "r1", DataAddr: "127.0.0.1:19321", CtrlAddr: "127.0.0.1:19322", Intent: authority.IntentBind}); err != nil {
		t.Fatal(err)
	}
	line := waitAuthorityLine(t, r.m.Publisher(), "fresh")
	id := &control.WorkspaceIdentity{VolumeId: "fresh", ReplicaId: "r1", ServerId: "node-b", Epoch: line.Epoch}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, id); err == nil {
		t.Fatal("unreported process obtained its first serving deadline")
	}
	if err := r.fgProcessHeartbeat("node-b", "proc-b", "fresh", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, id); err != nil {
		t.Fatalf("first deadline after node-b's report: %v", err)
	}
	if awaiting() {
		t.Fatal("node-b still shows awaiting report after its first heartbeat")
	}
}

// An empty authority store over an existing cluster's lifecycle state (a
// registered node, a workspace binding, an admitted deletion reservation)
// is not a new cluster: the master starts at level 0 and writes no
// attestation file (FormatGate r5's existing_init_at_1 cell refused); all
// stores empty is the control that starts at level 1
// (TestANewClusterStartsAtTheCurrentFormatLevel).
func TestAnEmptyAuthorityStoreOverAnExistingInventoryStartsAtLevel0(t *testing.T) {
	for name, seed := range map[string]func(t *testing.T, lcDir string){
		"a registered node": func(t *testing.T, lcDir string) {
			nodes, err := lifecycle.OpenNodeInventoryStore(filepath.Join(lcDir, "nodes"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-old", DataAddr: "127.0.0.1:19400", CtrlAddr: "127.0.0.1:19401"}); err != nil {
				t.Fatal(err)
			}
		},
		"a workspace binding": func(t *testing.T, lcDir string) {
			bindings, err := lifecycle.OpenWorkspaceBindingStore(filepath.Join(lcDir, "workspace-bindings"))
			if err != nil {
				t.Fatal(err)
			}
			if err := bindings.Register(lifecycle.WorkspaceBinding{VolumeID: "v-old", ServerID: "node-old", DataAddr: "127.0.0.1:19400", CtrlAddr: "127.0.0.1:19401"}); err != nil {
				t.Fatal(err)
			}
		},
		"an admitted deletion reservation": func(t *testing.T, lcDir string) {
			deletions, err := lifecycle.OpenDeletionReservationStore(filepath.Join(lcDir, "deletion-reservations"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := deletions.Admit("v-old", "tok"); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			lcDir, authDir := t.TempDir(), t.TempDir()
			seed(t, lcDir)
			r := newIsolationRig(t, false, authDir, lcDir)
			if r.m.formatLevel() != 0 {
				t.Fatalf("an empty authority store over %s: level %d, want 0", name, r.m.formatLevel())
			}
			if _, err := os.Stat(filepath.Join(authDir, storeAttestationFile)); !os.IsNotExist(err) {
				t.Fatalf("the master wrote an attestation file over %s: %v", name, err)
			}
		})
	}
}

// The grant reads the holder's own report: on a server whose process for
// volume u reported level 1, a new process for volume v that has not
// reported yet receives no serving deadline; once v's own process reports level
// 1 it is (a sibling's report says nothing about this process's binary).
func TestTheGrantReadsTheHoldersOwnReportNotASiblings(t *testing.T) {
	r := newIsolationRig(t, false, t.TempDir(), t.TempDir())
	r.createVolume(t, "u")
	r.createVolume(t, "v")
	r.place(t, "u", "node-b")
	r.place(t, "v", "node-b")
	if err := r.fgProcessHeartbeat("node-b", "proc-u", "u", 1); err != nil {
		t.Fatal(err)
	}
	grant := func() (bool, error) {
		published := false
		err := r.m.admitWorkspacePublication(authority.AssignmentAsk{VolumeID: "v", ReplicaID: "r1", DataAddr: "127.0.0.1:19331", CtrlAddr: "127.0.0.1:19332", Intent: authority.IntentBind},
			func() error { published = true; return nil })
		return published, err
	}
	if published, err := grant(); err != nil || !published {
		t.Fatalf("v's placement on an unreported process: err %v, published %v", err, published)
	}
	if err := r.m.Controller().SubmitAssignmentAsk(authority.AssignmentAsk{VolumeID: "v", ReplicaID: "r1", DataAddr: "127.0.0.1:19331", CtrlAddr: "127.0.0.1:19332", Intent: authority.IntentBind}); err != nil {
		t.Fatal(err)
	}
	line := waitAuthorityLine(t, r.m.Publisher(), "v")
	id := &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", ServerId: "node-b", Epoch: line.Epoch}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, id); err == nil {
		t.Fatal("v's first deadline used u's report")
	}
	if err := r.fgProcessHeartbeat("node-b", "proc-v", "v", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, id); err != nil {
		t.Fatalf("v's first deadline after its own report: %v", err)
	}
}

// On a new cluster an idle unreported host is info: the cluster stays ok. A
// host that holds a placed volume waiting for its grant past the startup
// window is a warning: the nodes degrade the cluster and the condition names
// the volume and its wait. Before the window it is still info.
func TestAnIdleUnreportedHostLeavesTheClusterOKALateGrantDegradesIt(t *testing.T) {
	r := newIsolationRig(t, false, t.TempDir(), t.TempDir())
	if _, err := r.m.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-b", DataAddr: "127.0.0.1:19321", CtrlAddr: "127.0.0.1:19322"}); err != nil {
		t.Fatal(err)
	}
	condition := func(now time.Time) (ops.ObservationCondition, []ops.NodeEvidence, string) {
		snap := r.m.ObservationSnapshot(now)
		for _, n := range snap.Nodes {
			for _, c := range n.Conditions {
				if n.NodeName == "node-b" && c.Reason == "awaiting_first_report" {
					return c, snap.Nodes, snap.Status
				}
			}
		}
		t.Fatal("node-b has no awaiting_first_report condition")
		return ops.ObservationCondition{}, nil, ""
	}
	c, _, status := condition(time.Now())
	if c.Severity != "info" || status != ops.ObservationStatusOK {
		t.Fatalf("an idle unreported host: severity %q, cluster %q; want info and ok", c.Severity, status)
	}
	r.createVolume(t, "waiting")
	r.place(t, "waiting", "node-b")
	now := time.Now()
	c, nodes, _ := condition(now) // first seen waiting now
	if c.Severity != "info" || clusterStatus(nil, nodes) != ops.ObservationStatusOK {
		t.Fatalf("a placed volume within its startup window: severity %q; want info", c.Severity)
	}
	c, nodes, _ = condition(now.Add(r.m.grantStartupWindow() + time.Second))
	if c.Severity != "warning" || clusterStatus(nil, nodes) != ops.ObservationStatusDegraded || !strings.Contains(c.Message, "waiting (waiting") {
		t.Fatalf("a placed volume past its startup window: severity %q, nodes status %q, message %q; want a warning naming the volume", c.Severity, clusterStatus(nil, nodes), c.Message)
	}
}

// The grant waits are one reconciled set keyed by server and volume: two
// unreported nodes holding waiting volumes do not reset each other's clocks
// (both turn late together); a node whose process for u reported still shows
// its silent process for v waiting; once v's process reports, v's wait and
// its timer are gone.
func TestGrantWaitsAreReconciledPerServerAndVolume(t *testing.T) {
	r := newIsolationRig(t, false, t.TempDir(), t.TempDir())
	for _, n := range []string{"node-b", "node-c"} {
		if _, err := r.m.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: n, DataAddr: "127.0.0.1:19341", CtrlAddr: "127.0.0.1:19342"}); err != nil {
			t.Fatal(err)
		}
	}
	for vol, node := range map[string]string{"vb": "node-b", "vc": "node-c", "u": "node-c"} {
		r.createVolume(t, vol)
		r.place(t, vol, node)
	}
	if err := r.fgProcessHeartbeat("node-c", "proc-u", "u", 1); err != nil {
		t.Fatal(err)
	}
	cond := func(now time.Time, node string) (ops.ObservationCondition, bool) {
		for _, n := range r.m.ObservationSnapshot(now).Nodes {
			for _, c := range n.Conditions {
				if n.NodeName == node && c.Reason == "awaiting_first_report" {
					return c, true
				}
			}
		}
		return ops.ObservationCondition{}, false
	}
	start := time.Now()
	for _, node := range []string{"node-b", "node-c"} {
		c, ok := cond(start, node)
		if !ok || c.Severity != "info" {
			t.Fatalf("%s at first sight: %+v %v; want an info wait", node, c, ok)
		}
	}
	late := start.Add(r.m.grantStartupWindow() + time.Second)
	for node, vol := range map[string]string{"node-b": "vb", "node-c": "vc"} {
		c, ok := cond(late, node)
		if !ok || c.Severity != "warning" || !strings.Contains(c.Message, vol+" (waiting") || strings.Contains(c.Message, "u (waiting") {
			t.Fatalf("%s past the window: %+v %v; want a warning naming %s only (u's process reported)", node, c, ok, vol)
		}
	}
	if err := r.fgProcessHeartbeat("node-c", "proc-vc", "vc", 1); err != nil {
		t.Fatal(err)
	}
	if c, ok := cond(late, "node-c"); ok {
		t.Fatalf("node-c after vc's process reported: %+v; want no wait", c)
	}
	if kept := r.m.grantWaitKept("node-c\x00vc"); kept {
		t.Fatal("vc's wait timer outlived its process's report")
	}
	if kept := r.m.grantWaitKept("node-b\x00vb"); !kept {
		t.Fatal("vb's wait timer was dropped by another node's reconcile")
	}
}

// A move does not rewrite the placement: the moved line waits on its new
// holder until that process reports, and the former host's slot never waits
// once its report for the volume expired.
func TestAMovedLineWaitsOnItsNewHolderOnly(t *testing.T) {
	r := newIsolationRig(t, false, t.TempDir(), t.TempDir())
	r.issueMove(t, "v", "m1")
	r.m.reads.forget("node-b")
	r.m.format.v.Store(1)
	now := time.Now().Add(r.m.reads.window + time.Second)
	r.m.reads.now = func() time.Time { return now }
	if _, ok := r.m.reads.entry("node-a", "v", r.m.servedBy("node-a")); ok {
		t.Fatal("fixture: node-a's report for the moved volume is still live")
	}
	late := now.Add(r.m.grantStartupWindow() + time.Second)
	waiting := func(at time.Time, server string) bool {
		for _, w := range r.m.grantWaits(at)[server] {
			if w.volume == "v" {
				return true
			}
		}
		return false
	}
	if waiting(now, "node-a") || waiting(late, "node-a") {
		t.Fatal("the former host waits for the moved volume's report")
	}
	if !waiting(now, "node-b") {
		t.Fatal("the moved line's unreported holder shows no wait")
	}
	r.m.reads.note("node-b", "v", "proc-v", 1)
	if waiting(late, "node-a") || waiting(late, "node-b") {
		t.Fatal("a wait outlived the new holder's report")
	}
}

// A status snapshot that read the placements before a newer one never
// reconciles after it: snapshot A holds its read (no placement yet) while
// vb is placed on an unreported node and snapshot B is started; B must wait
// for A (the hook lets B through without blocking: only A is held), then
// starts vb's wait at its own time, and that wait stays. Every wait is
// bounded.
func TestAnOlderStatusSnapshotNeverDropsANewerOnesWait(t *testing.T) {
	r := newIsolationRig(t, false, t.TempDir(), t.TempDir())
	if _, err := r.m.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-b", DataAddr: "127.0.0.1:19351", CtrlAddr: "127.0.0.1:19352"}); err != nil {
		t.Fatal(err)
	}
	r.createVolume(t, "vb")
	nowA := time.Now()
	nowB := nowA.Add(time.Second)
	var armed atomic.Bool
	armed.Store(true)
	aDone, bDone := make(chan struct{}), make(chan struct{})
	bRanDuringA := false
	r.m.testGrantWaitsRead = func() {
		if !armed.CompareAndSwap(true, false) {
			return // B, or any later snapshot: not held
		}
		r.place(t, "vb", "node-b")
		go func() { r.m.ObservationSnapshot(nowB); close(bDone) }()
		select {
		case <-bDone:
			bRanDuringA = true
		case <-time.After(300 * time.Millisecond):
		}
	}
	go func() { r.m.ObservationSnapshot(nowA); close(aDone) }() // A: read before vb was placed
	for name, done := range map[string]chan struct{}{"A": aDone, "B": bDone} {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("snapshot %s did not finish", name)
		}
	}
	r.m.testGrantWaitsRead = nil
	if bRanDuringA {
		t.Fatal("snapshot B reconciled while snapshot A held its older read")
	}
	first, kept := r.m.grantWaitFirst("node-b\x00vb")
	if !kept || !first.Equal(nowB) {
		t.Fatalf("vb's wait: first seen %v (kept %v), want %v (started by the newer snapshot, not dropped by the older one)", first, kept, nowB)
	}
}

// grantWaitFirst is the first-seen time the master holds for key.
func (h *Host) grantWaitFirst(key string) (time.Time, bool) {
	h.grantWaitMu.Lock()
	defer h.grantWaitMu.Unlock()
	first, ok := h.grantWait[key]
	return first, ok
}

// grantWaitKept reports whether the master holds a first-seen time for key.
func (h *Host) grantWaitKept(key string) bool {
	h.grantWaitMu.Lock()
	defer h.grantWaitMu.Unlock()
	_, ok := h.grantWait[key]
	return ok
}
