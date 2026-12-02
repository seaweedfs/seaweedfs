package master

import (
	"bytes"
	"context"
	"errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fgHeartbeat sends server's heartbeat reporting reads (its binary's format
// read level).
func (r *isolationRig) fgHeartbeat(server string, reads uint32) error {
	_, err := r.obs.ReportHeartbeat(r.ctx, &control.HeartbeatReport{ServerId: server, SentAt: timestamppb.Now(), Reachable: true, Eligible: true, ReadsLevel: reads,
		Slots: []*control.HeartbeatSlot{{VolumeId: "hb-" + server, ReplicaId: "r-" + server, DataAddr: hbPorts[server][0], CtrlAddr: hbPorts[server][1]}}})
	return err
}

func binaryTooOld(err error) bool {
	st := status.Convert(err)
	if st.Code() != codes.FailedPrecondition {
		return false
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.Reason == lifecycleclient.ReasonBinaryTooOld {
			return true
		}
	}
	return false
}

// Every binary's heartbeat is taken and its read level recorded, at level 0
// and at level 1 alike (r2.881: the refusal is at the grant, never at the
// heartbeat); at level 1 a host whose process reads only level 0 is then
// known old, so placement skips it (its grant is refused at the publication
// boundary: TestThePublicationBoundaryRefusesAnAskForAnOldServer).
func TestFormatGateRecordsAnOldBinarysHeartbeatAtLevel1(t *testing.T) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	if err := r.fgHeartbeat("node-a", 0); err != nil {
		t.Fatalf("level 0: an old binary's heartbeat was refused: %v", err)
	}
	r.m.format.v.Store(1)
	if err := r.fgHeartbeat("node-a", 0); err != nil {
		t.Fatalf("level 1: an old binary's heartbeat was refused: %v, want accepted and recorded", err)
	}
	if why := r.m.placementTooOld("node-a"); !strings.Contains(why, "binary_too_old") {
		t.Fatalf("level 1: node-a after its level-0 report: placement %q, want known old", why)
	}
	if err := r.fgHeartbeat("node-b", 1); err != nil {
		t.Fatalf("level 1: a binary that reads level 1 was refused: %v", err)
	}
}

// At level 1 no new work goes to a host that does not read it: a workspace
// placement and a move onto an old host (or one that never reported) are
// refused; at level 0 they are not refused for the format (FormatGate:
// Assign, NoStrand).
func TestFormatGateRefusesPlacementAndMoveOntoAnOldHost(t *testing.T) {
	for _, level := range []uint32{1, 0} {
		for _, reported := range []bool{true, false} {
			name := map[uint32]string{1: "level1", 0: "level0"}[level] + map[bool]string{true: "-old", false: "-silent"}[reported]
			t.Run(name, func(t *testing.T) {
				r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
				if reported {
					if err := r.fgHeartbeat("node-b", 0); err != nil {
						t.Fatal(err)
					}
				}
				r.m.format.v.Store(level)
				r.createVolume(t, "placed")
				r.place(t, "placed", "node-a")
				r.createVolume(t, "fresh")
				if _, err := r.ws.RegisterWorkspaceBinding(r.ctx, &control.WorkspaceBinding{VolumeId: "fresh", ServerId: "node-b", DataAddr: "127.0.0.1:19321", CtrlAddr: "127.0.0.1:19322"}); err != nil {
					t.Fatal(err)
				}
				_, placeErr := r.ws.PlaceWorkspace(r.ctx, &control.WorkspacePlacement{VolumeId: "fresh", ServerId: "node-b", ReplicaId: "r1"})
				_, moveErr := r.ws.MoveWorkspace(r.ctx, &control.WorkspaceMove{RequestId: "m1", VolumeId: "placed", ExpectedReplicaId: "r1", ExpectedEpoch: 1, TargetReplicaId: "r1",
					TargetServerId: "node-b", TargetDataAddr: "127.0.0.1:19301", TargetCtrlAddr: "127.0.0.1:19302", Kind: "clean"})
				if level == 0 || !reported {
					// level 0, or an unknown (silent) host at level 1: placeable
					// (r2.875: placement refuses only a known-old report; the
					// grant needs the holder's report).
					if placeErr != nil {
						t.Fatalf("%s: placement refused: %v", name, placeErr)
					}
					if moveErr != nil && strings.Contains(moveErr.Error(), "format") {
						t.Fatalf("%s: move refused for the format: %v", name, moveErr)
					}
					return
				}
				why := "reads format level 0"
				if level == 0 {
					if placeErr != nil {
						t.Fatalf("level 0: placement refused: %v", placeErr)
					}
					if moveErr != nil && strings.Contains(moveErr.Error(), "format") {
						t.Fatalf("level 0: move refused for the format: %v", moveErr)
					}
					return
				}
				if status.Code(placeErr) != codes.FailedPrecondition || reasonOf(placeErr) != lifecycleclient.ReasonBinaryTooOld || !strings.Contains(status.Convert(placeErr).Message(), why) {
					t.Fatalf("level 1: PlaceWorkspace onto an old node-b: %v (reason %q), want FailedPrecondition BINARY_TOO_OLD %q", placeErr, reasonOf(placeErr), why)
				}
				if _, ok := r.m.Lifecycle().Placements.GetPlacement("fresh"); ok {
					t.Fatal("a refused placement was recorded")
				}
				if status.Code(moveErr) != codes.FailedPrecondition || !strings.Contains(status.Convert(moveErr).Message(), "move target node \"node-b\" "+why) {
					t.Fatalf("level 1: MoveWorkspace onto node-b: %v, want %q", moveErr, why)
				}
				// The typed reason names an old binary only when node-b reported one.
				wantReason := map[bool]string{true: lifecycleclient.ReasonBinaryTooOld, false: ""}[reported]
				if got := reasonOf(moveErr); got != wantReason {
					t.Fatalf("level 1: MoveWorkspace onto node-b: reason %q, want %q", got, wantReason)
				}
				// The forced move's preview answers the same typed reason.
				pv, err := r.ws.PreviewWorkspaceMove(r.ctx, &control.WorkspaceMove{RequestId: "p1", VolumeId: "placed", ExpectedReplicaId: "r1", ExpectedEpoch: 1, TargetReplicaId: "r1",
					TargetServerId: "node-b", TargetDataAddr: "127.0.0.1:19301", TargetCtrlAddr: "127.0.0.1:19302", Kind: "forced", Force: true})
				if err != nil || pv.GetAdmitted() || pv.GetReasonCode() != wantReason {
					t.Fatalf("level 1: preview of a forced move onto node-b: %+v %v, want reason_code %q", pv, err, wantReason)
				}
			})
		}
	}
}

// At level 1 the product loop never places a new volume on a host known to
// read a lower level, and does on one that reads it, or that has not
// reported yet (r2.875: unknown is placeable; the grant waits for its report).
func TestFormatGateProductLoopPlacesOnlyOnHostsThatReadTheLevel(t *testing.T) {
	const silent = ^uint32(0)
	for _, reads := range []uint32{0, 1, silent} {
		t.Run(map[uint32]string{0: "old", 1: "new", silent: "silent"}[reads], func(t *testing.T) {
			r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
			if _, err := r.m.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-c", DataAddr: "127.0.0.1:19501", CtrlAddr: "127.0.0.1:19502",
				Pools: []lifecycle.StoragePool{{PoolID: "p1", TotalBytes: 1 << 30, FreeBytes: 1 << 30, BlockSize: 4096}}}); err != nil {
				t.Fatal(err)
			}
			if reads != silent {
				if err := r.fgHeartbeat("node-c", reads); err != nil {
					t.Fatal(err)
				}
			}
			r.m.format.v.Store(1)
			r.createVolume(t, "auto")
			if _, err := r.m.RunLifecycleProductTick(); err != nil {
				t.Fatal(err)
			}
			p, ok := r.m.Lifecycle().Placements.GetPlacement("auto")
			if reads == 0 && ok {
				t.Fatalf("level 1: the product loop placed a new volume on a host that reads level 0: %+v", p)
			}
			if reads != 0 && (!ok || p.Slots[0].ServerID != "node-c") {
				t.Fatalf("level 1: the product loop did not place on node-c (reads %d): %+v ok=%v", reads, p, ok)
			}
		})
	}
}

// Every assignment carries the cluster's format level.
func TestAssignmentFactCarriesTheFormatLevel(t *testing.T) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	svc := &services{host: r.m}
	for _, level := range []uint32{0, 1} {
		r.m.format.v.Store(level)
		if got := svc.assignmentFact(adapter.AssignmentInfo{VolumeID: "v", ReplicaID: "r1", Epoch: 1}).GetFormatLevel(); got != level {
			t.Fatalf("level %d: AssignmentFact.format_level = %d", level, got)
		}
	}
}

func reasonOf(err error) string {
	for _, d := range status.Convert(err).Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			return info.Reason
		}
	}
	return ""
}

// The finalize is refused, naming each one, while a host that holds work
// (here a placement) has not reported or reads level 0, and leaves the
// attestation file in v1.0.x's form (level 0). Once every such host reads
// level 1 it writes the envelope (format_level 1), switches the publisher,
// and a second finalize writes nothing. A restarted master is still at
// level 1 (FormatGate: Finalize, FinalizeKeepsHosts, OneWay).
func TestFinalizeFormatNeedsEveryHostWithWorkOrAReportAndIsDurable(t *testing.T) {
	authDir, lcDir := upgradedStoreDir(t), t.TempDir()
	r := newIsolationRig(t, false, authDir, lcDir)
	file := filepath.Join(authDir, storeAttestationFile)
	finalize := func() (*control.FinalizeFormatResponse, error) {
		return r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	}
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	// node-b holds a placement, so its read level counts.
	r.createVolume(t, "held")
	r.place(t, "held", "node-b")
	for _, step := range []struct {
		reads *uint32
		want  string
		md    string
	}{{nil, "node-b (volume held: no report)", "volume held: no report"}, {ptr(uint32(0)), "volume held: no report; process 127.0.0.1:19311 of hb-node-b (reads level 0)", "volume held: no report; process 127.0.0.1:19311 of hb-node-b (reads level 0)"}} {
		if step.reads != nil {
			if err := r.fgHeartbeat("node-b", *step.reads); err != nil {
				t.Fatal(err)
			}
		}
		_, err := finalize()
		if status.Code(err) != codes.FailedPrecondition || reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), step.want) {
			t.Fatalf("finalize with %s: %v (reason %q)", step.want, err, reasonOf(err))
		}
		// The refused hosts are typed too: one metadata entry per host.
		if _, md := lifecycleclient.ReasonDetail(err); len(md) != 1 || md[lifecycleclient.HostMetadataPrefix+"node-b"] != step.md {
			t.Fatalf("finalize with %s: metadata %v, want node-b = %q", step.want, md, step.md)
		}
		if r.m.formatLevel() != 0 || r.m.Publisher().FormatLevel() != 0 {
			t.Fatal("a refused finalize changed the level")
		}
		if b, err := os.ReadFile(file); err == nil && bytes.Contains(b, []byte(`"format"`)) {
			t.Fatalf("a refused finalize wrote the envelope: %s", b)
		}
	}
	if err := r.fgHeartbeat("node-b", 1); err != nil {
		t.Fatal(err)
	}
	if err := r.fgProcessHeartbeat("node-b", "proc-held", "held", 1); err != nil {
		t.Fatal(err)
	}
	resp, err := finalize()
	if err != nil || resp.GetFormatLevel() != 1 || resp.GetAlready() {
		t.Fatalf("finalize with every host at level 1: %+v %v", resp, err)
	}
	if r.m.formatLevel() != 1 || r.m.Publisher().FormatLevel() != 1 {
		t.Fatal("the finalize did not switch the master and the publisher to level 1")
	}
	b, err := os.ReadFile(file)
	if err != nil || !bytes.Contains(b, []byte(`"format":2`)) || !bytes.Contains(b, []byte(`"format_level":1`)) {
		t.Fatalf("the attestation file after the finalize: %s %v", b, err)
	}
	if resp, err := finalize(); err != nil || !resp.GetAlready() {
		t.Fatalf("a second finalize: %+v %v, want already", resp, err)
	}
	r.close(t)
	r2 := newIsolationRig(t, false, authDir, lcDir)
	if r2.m.formatLevel() != 1 || r2.m.Publisher().FormatLevel() != 1 {
		t.Fatal("a restarted master is not at level 1")
	}
}

func ptr[T any](v T) *T { return &v }

// An envelope that says a level below 1 is refused at start: the level
// never drops.
func TestAnAttestationEnvelopeBelowLevel1IsRefused(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), []byte(`{"format":2,"format_level":0,"volumes":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadStoreAttestations(dir); err == nil {
		t.Fatal("an envelope at format_level 0 was read")
	}
}

// A retire is refused, naming the volume, while the host holds an
// assignment, and when confirm does not repeat the server id. A host
// holding nothing is retired, and the finalize no longer counts it.
func TestRetireHostRefusesAHostThatHoldsWork(t *testing.T) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	r.createVolume(t, "held")
	r.place(t, "held", "node-b")
	_, err := r.lc.RetireHost(r.ctx, &control.RetireHostRequest{ServerId: "node-b", Confirm: "node-b"})
	if status.Code(err) != codes.FailedPrecondition || reasonOf(err) != lifecycleclient.ReasonHostHoldsWork || !strings.Contains(status.Convert(err).Message(), "held") {
		t.Fatalf("retire of a host holding a placement: %v (reason %q)", err, reasonOf(err))
	}
	// The held volumes are typed too: one metadata entry per volume.
	if _, md := lifecycleclient.ReasonDetail(err); len(md) != 1 || md[lifecycleclient.VolumeMetadataPrefix+"held"] != "node-b" {
		t.Fatalf("retire refusal metadata %v, want volume.held = node-b", md)
	}
	if _, err := r.lc.RetireHost(r.ctx, &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-b"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("retire with a confirm that does not match: %v", err)
	}
	// A failure to remove the host's record is a storage failure (Internal),
	// not a refusal: the CLI then answers "failed", exit 1.
	r.m.Lifecycle().Nodes.SetPersistHookForTest(func() error { return errors.New("injected record removal failure") })
	if _, err := r.lc.RetireHost(r.ctx, &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-a"}); status.Code(err) != codes.Internal {
		t.Fatalf("retire whose record removal failed: %v, want Internal", err)
	}
	r.m.Lifecycle().Nodes.SetPersistHookForTest(nil)
	if _, err := r.lc.RetireHost(r.ctx, &control.RetireHostRequest{ServerId: "node-a", Confirm: "node-a"}); err != nil {
		t.Fatalf("retire of a host holding nothing: %v", err)
	}
	if _, ok := r.m.Lifecycle().Nodes.GetNode("node-a"); ok {
		t.Fatal("the retired host is still registered")
	}
	// node-b reports level 1 for "held", the volume it holds; node-a,
	// retired, never reported: the finalize goes through.
	if err := r.fgProcessHeartbeat("node-b", "proc-held", "held", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1}); err != nil {
		t.Fatalf("finalize after the silent host was retired: %v", err)
	}
}

// A finalize whose durable write fails changes no level: the publisher and
// the master stay at 0 (the switch follows the write; FormatGateMaster
// finalize_not_atomic).
func TestAFailedFinalizeWriteLeavesLevel0(t *testing.T) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	for _, s := range []string{"node-a", "node-b"} {
		if err := r.fgHeartbeat(s, 1); err != nil {
			t.Fatal(err)
		}
	}
	saved := syncAttestationDir
	t.Cleanup(func() { syncAttestationDir = saved })
	syncAttestationDir = func(string) error { return errors.New("injected directory fsync failure") }
	if _, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1}); status.Code(err) != codes.Internal {
		t.Fatalf("a finalize whose envelope write failed: %v, want Internal (a failure, not a transient answer)", err)
	}
	if r.m.formatLevel() != 0 || r.m.Publisher().FormatLevel() != 0 {
		t.Fatalf("a failed finalize switched the level: master %d, publisher %d", r.m.formatLevel(), r.m.Publisher().FormatLevel())
	}
}

// fgProcessHeartbeat sends a heartbeat of one of server's processes (its
// incarnation) for vol, reporting reads.
func (r *isolationRig) fgProcessHeartbeat(server, incarnation, vol string, reads uint32) error {
	_, err := r.obs.ReportHeartbeat(r.ctx, &control.HeartbeatReport{ServerId: server, SentAt: timestamppb.Now(), Reachable: true, Eligible: true, ReadsLevel: reads,
		Slots: []*control.HeartbeatSlot{{VolumeId: vol, ReplicaId: "r-" + incarnation, DataAddr: hbPorts[server][0], CtrlAddr: hbPorts[server][1], Incarnation: incarnation}}})
	return err
}

// One server id is shared by its per-volume processes, which may run
// different binaries: an old process's level 0 is not hidden by a new
// process's later level 1. The finalize is refused naming the old process;
// at level 1 the server takes no new work while the old process is live,
// and the new process's own heartbeat is taken (FormatGate: a host is a
// process).
func TestAServerReadsTheLowestLevelOfItsProcesses(t *testing.T) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := r.fgProcessHeartbeat("node-b", "old-proc", "va", 0); err != nil {
		t.Fatal(err)
	}
	if err := r.fgProcessHeartbeat("node-b", "new-proc", "vb", 1); err != nil {
		t.Fatal(err)
	}
	_, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	if reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), "old-proc of va (reads level 0)") {
		t.Fatalf("finalize with an old process beside a new one on node-b: %v", err)
	}
	r.m.format.v.Store(1)
	if r.m.formatEligible("node-b") {
		t.Fatal("level 1: node-b is eligible while its old process is live")
	}
	if err := r.fgProcessHeartbeat("node-b", "new-proc", "vb", 1); err != nil {
		t.Fatalf("level 1: the new process's own heartbeat was refused: %v", err)
	}
	if err := r.fgProcessHeartbeat("node-b", "old-proc", "va", 0); err != nil {
		t.Fatalf("level 1: the old process's heartbeat was refused: %v, want accepted and recorded", err)
	}
	if r.m.placementTooOld("node-b") == "" {
		t.Fatal("level 1: node-b is placeable while its old process is live")
	}
}

// Silence is not proof that a process is gone: an entry of a volume its
// server still serves stays, however long its process is silent; an
// unserved volume's silent entry leaves after the window; a later report
// for the same volume (its restarted or replaced process) supersedes it.
func TestAServerKeepsASilentProcessThatStillHoldsItsVolume(t *testing.T) {
	rl := newReadsLevels(time.Minute)
	now := time.Unix(1000, 0)
	rl.now = func() time.Time { return now }
	rl.note("s", "va", "old", 0)
	rl.note("s", "vb", "new", 1)
	now = now.Add(2 * time.Minute)
	rl.note("s", "vb", "new", 1)
	if l, ok := rl.of("s", map[string]bool{"va": true}); !ok || l != 0 {
		t.Fatalf("va still served, its process silent past the window: level %d %v, want 0", l, ok)
	}
	if l, ok := rl.of("s", map[string]bool{}); !ok || l != 1 {
		t.Fatalf("va no longer served and silent: level %d %v, want 1", l, ok)
	}
	rl.note("s", "va", "old", 0)
	rl.note("s", "va", "restarted", 1)
	if l, ok := rl.of("s", map[string]bool{"va": true}); !ok || l != 1 {
		t.Fatalf("va's process replaced by one reading 1: level %d %v, want 1", l, ok)
	}
}

// An old process holds a placed volume, a new sibling
// keeps reporting, the old one falls silent past the freshness window. The
// finalize stays refused naming the old process, and at level 1 a placement
// onto the server stays refused by the format check.
func TestASilentOldHolderKeepsTheFinalizeAndNewWorkRefused(t *testing.T) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	now := time.Now()
	r.m.reads.now = func() time.Time { return now }
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	r.createVolume(t, "va")
	r.place(t, "va", "node-b")
	if err := r.fgProcessHeartbeat("node-b", "old-proc", "va", 0); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Hour) // past any freshness window: the old process is silent
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := r.fgProcessHeartbeat("node-b", "new-proc", "vb", 1); err != nil {
		t.Fatal(err)
	}
	_, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	if reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), "volume va reads level 0") {
		t.Fatalf("finalize with a silent old holder of va: %v", err)
	}
	r.m.format.v.Store(1)
	if why := r.m.formatTooOld("node-b"); why == "" {
		t.Fatal("level 1: node-b takes new work while its silent old process still holds va")
	}
	r.createVolume(t, "fresh")
	if _, err := r.ws.RegisterWorkspaceBinding(r.ctx, &control.WorkspaceBinding{VolumeId: "fresh", ServerId: "node-b", DataAddr: "127.0.0.1:19321", CtrlAddr: "127.0.0.1:19322"}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.PlaceWorkspace(r.ctx, &control.WorkspacePlacement{VolumeId: "fresh", ServerId: "node-b", ReplicaId: "r1"}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "binary_too_old") {
		t.Fatalf("level 1: a placement onto node-b: %v, want the format refusal", err)
	}
}

// The publication boundary judges the server's level when the ask is
// published: an ask whose server reads below the cluster's level is refused
// there and its publish never runs; the control publishes (the admission
// itself, called with a recording publish).
func TestThePublicationBoundaryRefusesAnAskForAnOldServer(t *testing.T) {
	for _, tc := range []struct {
		name        string
		old, silent bool
	}{{"old-process", true, false}, {"silent (no report: no grant)", false, true}, {"control", false, false}} {
		old := tc.old || tc.silent
		t.Run(tc.name, func(t *testing.T) {
			r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
			r.createVolume(t, "v")
			r.place(t, "v", "node-b")
			level := uint32(1)
			if tc.old {
				level = 0
			}
			if !tc.silent {
				if err := r.fgProcessHeartbeat("node-b", "proc", "v", level); err != nil {
					t.Fatal(err)
				}
			}
			r.m.format.v.Store(1)
			published := false
			err := r.m.admitWorkspacePublication(authority.AssignmentAsk{VolumeID: "v", ReplicaID: "r1", DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302", Intent: authority.IntentBind},
				func() error { published = true; return nil })
			if tc.old && (err == nil || published || !strings.Contains(err.Error(), "binary_too_old")) {
				t.Fatalf("level 1, node-b's process reads 0: err %v, published %v; want refused before the publish", err, published)
			}
			if tc.silent && (err == nil || published || !strings.Contains(err.Error(), "has not reported")) {
				t.Fatalf("level 1, node-b never reported: err %v, published %v; want no grant (refused before the publish)", err, published)
			}
			if !old && (err != nil || !published) {
				t.Fatalf("control: err %v, published %v; want published", err, published)
			}
		})
	}
}

// A heartbeat that reports several volumes records the level for each: an
// old process reporting [va, vb] is kept for vb, still placed on its
// server, after va stops being served and the report ages past the
// window.
func TestEveryVolumeOfAHeartbeatKeepsItsLevel(t *testing.T) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	now := time.Now()
	r.m.reads.now = func() time.Time { return now }
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	r.createVolume(t, "vb")
	r.place(t, "vb", "node-b")
	if _, err := r.obs.ReportHeartbeat(r.ctx, &control.HeartbeatReport{ServerId: "node-b", SentAt: timestamppb.Now(), Reachable: true, Eligible: true, ReadsLevel: 0,
		Slots: []*control.HeartbeatSlot{
			{VolumeId: "va", ReplicaId: "r-a", DataAddr: hbPorts["node-b"][0], CtrlAddr: hbPorts["node-b"][1], Incarnation: "old-proc"},
			{VolumeId: "vb", ReplicaId: "r-b", DataAddr: hbPorts["node-b"][0], CtrlAddr: hbPorts["node-b"][1], Incarnation: "old-proc"},
		}}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Hour)
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := r.fgProcessHeartbeat("node-b", "new-proc", "vc", 1); err != nil {
		t.Fatal(err)
	}
	_, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	if reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), "volume vb reads level 0") {
		t.Fatalf("finalize with the old process still holding vb (its second slot): %v", err)
	}
}

// The queued-ask schedule: a bind is
// decided and reaches its publication admission while node-b's process for v
// reads level 1; it is held there; v's process is then replaced by one that
// reports level 0 (the grant reads v's own process, never a sibling's);
// released, the same ask is refused by the format check (binary_too_old)
// and no line is published. The control, with no downgrade, publishes.
func TestAHeldAskIsRefusedAfterItsServerTurnsOutOld(t *testing.T) {
	for _, downgrade := range []bool{true, false} {
		t.Run(map[bool]string{true: "downgrade", false: "control"}[downgrade], func(t *testing.T) {
			authDir, lcDir := upgradedStoreDir(t), t.TempDir()
			logs := &syncBuffer{}
			m, err := New(Config{Listen: "127.0.0.1:0", AuthorityStoreDir: authDir, LifecycleStoreDir: lcDir, WorkspaceRPC: true, LifecycleProductLoop: true, LayoutCreateVolume: testLayoutCreateVolume,
				Logger: log.New(logs, "", 0),
				WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) {
					return authority.WorkspaceHead{}, nil
				}})
			if err != nil {
				t.Fatal(err)
			}
			entered, release, hookDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
			result := make(chan error, 1)
			var once, releaseOnce sync.Once
			releaseHold := func() { releaseOnce.Do(func() { close(release) }) }
			m.testPublicationAdmission = func(ask authority.AssignmentAsk, next func() error) error {
				if ask.VolumeID != "v" {
					return next()
				}
				held := false
				once.Do(func() { held = true })
				if !held {
					return next()
				}
				defer close(hookDone)
				close(entered)
				<-release
				err := next()
				result <- err
				return err
			}
			m.format.v.Store(1)
			m.Start()
			t.Cleanup(func() { closeTestMaster(t, m) })
			// Runs before the master's close (cleanups run last-in first): a
			// failure before the release frees the held admission, and its
			// return is joined (bounded) so Publisher.Run is never stranded.
			t.Cleanup(func() {
				releaseHold()
				select {
				case <-entered:
					select {
					case <-hookDone:
					case <-time.After(10 * time.Second):
						t.Error("the held publication admission did not return after its release")
					}
				default: // the hold was never reached
				}
			})
			conn, err := grpc.NewClient(m.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			t.Cleanup(cancel)
			r := &isolationRig{m: m, logs: logs, ws: control.NewWorkspaceServiceClient(conn), lc: control.NewLifecycleServiceClient(conn), obs: control.NewObservationServiceClient(conn), ctx: ctx}
			if _, err := m.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-b", DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302"}); err != nil {
				t.Fatal(err)
			}
			r.createVolume(t, "v")
			r.place(t, "v", "node-b")
			if _, err := r.obs.ReportHeartbeat(ctx, &control.HeartbeatReport{ServerId: "node-b", SentAt: timestamppb.Now(), Reachable: true, Eligible: true, ReadsLevel: 1,
				Slots: []*control.HeartbeatSlot{{VolumeId: "v", ReplicaId: "r1", DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302", Incarnation: "new-proc", Reachable: true, Eligible: true}}}); err != nil {
				t.Fatal(err)
			}
			if _, err := m.RunLifecycleProductTick(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-time.After(20 * time.Second):
				t.Fatal("the bind never reached its publication admission")
			}
			if downgrade {
				_ = r.fgProcessHeartbeat("node-b", "old-proc", "v", 0) // v's own process, now old: refused at level 1, but its level is recorded
			}
			releaseHold()
			var got error
			select {
			case got = <-result:
			case <-time.After(20 * time.Second):
				t.Fatal("the held admission never finished")
			}
			_, bound := m.Publisher().VolumeAuthorityLine("v")
			if downgrade && (got == nil || !strings.Contains(got.Error(), "binary_too_old") || bound) {
				t.Fatalf("downgrade: admission %v, bound %v; want refused binary_too_old and no line", got, bound)
			}
			if !downgrade && (got != nil || !bound) {
				t.Fatalf("control: admission %v, bound %v; want published", got, bound)
			}
		})
	}
}

// upgradedStoreDir is an authority store directory of a cluster upgraded
// from v1.0.x: its attestation file in v1.0.x's form ({}), so the master
// starts at format level 0 and needs the finalize (a new, empty store starts
// at level 1).
func upgradedStoreDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, storeAttestationFile), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// A line with no recorded owner (no placement, no move) is granted on the
// server whose live observation shows the asked slot at the ask's endpoints:
// two servers report the same volume and replica at different endpoints, one
// process reading level 1 and one reading level 0; the ask at the first's
// endpoints is published, the ask at the second's is refused binary_too_old,
// and an ask at endpoints nobody reports is not granted (no report).
func TestAnOwnerlessGrantIsJudgedOnTheServerAtTheAsksEndpoints(t *testing.T) {
	r := newIsolationRig(t, false, t.TempDir(), t.TempDir())
	if r.m.formatLevel() != 1 {
		t.Fatalf("setup: level %d, want 1", r.m.formatLevel())
	}
	r.createVolume(t, "v")
	report := func(server, incarnation, data, ctrl string, reads uint32) {
		if _, err := r.obs.ReportHeartbeat(r.ctx, &control.HeartbeatReport{ServerId: server, SentAt: timestamppb.Now(), Reachable: true, Eligible: true, ReadsLevel: reads,
			Slots: []*control.HeartbeatSlot{{VolumeId: "v", ReplicaId: "r1", DataAddr: data, CtrlAddr: ctrl, Incarnation: incarnation}}}); err != nil {
			t.Fatal(err)
		}
	}
	report("node-b", "proc-b", "127.0.0.1:19501", "127.0.0.1:19502", 1)
	report("node-c", "proc-c", "127.0.0.1:19601", "127.0.0.1:19602", 0)
	grant := func(data, ctrl string) (bool, error) {
		published := false
		err := r.m.admitWorkspacePublication(authority.AssignmentAsk{VolumeID: "v", ReplicaID: "r1", DataAddr: data, CtrlAddr: ctrl, Intent: authority.IntentBind},
			func() error { published = true; return nil })
		return published, err
	}
	if published, err := grant("127.0.0.1:19601", "127.0.0.1:19602"); err == nil || published || !strings.Contains(err.Error(), "binary_too_old") {
		t.Fatalf("the ask at node-c's endpoints (its process reads 0): err %v, published %v; want refused binary_too_old", err, published)
	}
	if published, err := grant("127.0.0.1:19701", "127.0.0.1:19702"); err == nil || published || !strings.Contains(err.Error(), "has not reported") {
		t.Fatalf("the ask at endpoints no server reports: err %v, published %v; want no grant", err, published)
	}
	if published, err := grant("127.0.0.1:19501", "127.0.0.1:19502"); err != nil || !published {
		t.Fatalf("the ask at node-b's endpoints (its process reads 1): err %v, published %v; want granted", err, published)
	}
}

// A registered host with no placement, lease or assignment and no report (an
// idle spare: with one process per volume it never reports) does not block
// the finalize; a host that has reported a lower level does, placement or
// not, and so does a placed host that has not reported (mutant
// finalize_ignores_reports).
func TestFinalizeFormatIgnoresAnIdleUnreportedHost(t *testing.T) {
	finalize := func(r *isolationRig) error {
		_, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
		return err
	}
	// node-a reported level 1; node-b is registered and idle.
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := finalize(r); err != nil {
		t.Fatalf("finalize with node-b registered, idle and unreported: %v", err)
	}
	if r.m.formatLevel() != 1 {
		t.Fatalf("level %d after the finalize, want 1", r.m.formatLevel())
	}

	// node-b reported level 0 and holds nothing: it still blocks.
	old := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	if err := old.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := old.fgHeartbeat("node-b", 0); err != nil {
		t.Fatal(err)
	}
	if err := finalize(old); reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), "node-b") {
		t.Fatalf("finalize with node-b reporting level 0: %v", err)
	}

	// node-b holds a placement and has not reported: it blocks.
	placed := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	if err := placed.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	placed.createVolume(t, "held")
	placed.place(t, "held", "node-b")
	if err := finalize(placed); reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), "node-b (volume held: no report)") {
		t.Fatalf("finalize with node-b placed and unreported: %v", err)
	}
}

// The finalize judges per process: every volume a counted server serves
// needs its own live report at level 1. One server, two placed volumes, one
// of them reported at level 1 and the other not: refused, naming the
// unreported volume only. Work held only as an issued line (a lease or an
// assignment, its placement gone) counts the same way.
func TestFinalizeFormatJudgesEveryServedVolume(t *testing.T) {
	finalize := func(r *isolationRig) error {
		_, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
		return err
	}
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"v1", "v2"} {
		r.createVolume(t, v)
		r.place(t, v, "node-b")
	}
	if err := r.fgProcessHeartbeat("node-b", "proc-v1", "v1", 1); err != nil {
		t.Fatal(err)
	}
	err := finalize(r)
	msg := status.Convert(err).Message()
	if reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(msg, "node-b (volume v2: no report)") || strings.Contains(msg, "volume v1") {
		t.Fatalf("finalize with v2 on node-b unreported: %v", err)
	}
	if _, md := lifecycleclient.ReasonDetail(err); md[lifecycleclient.HostMetadataPrefix+"node-b"] != "volume v2: no report" {
		t.Fatalf("typed detail %v, want node-b = volume v2: no report", md)
	}
	if err := r.fgProcessHeartbeat("node-b", "proc-v2", "v2", 1); err != nil {
		t.Fatal(err)
	}
	if err := finalize(r); err != nil {
		t.Fatalf("finalize with both of node-b's volumes at level 1: %v", err)
	}

	// Work held only as an issued line: a workspace move issues "leased" to
	// node-b, then its placement is deleted. node-b reports level 1 only for
	// another volume, so the line's volume has no report of its own: refused.
	lease := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	lease.issueMove(t, "leased", "m-leased")
	if line := lease.m.Publisher().PublishedAuthorityLines()["leased"]; line.IssuedHost != "node-b" {
		t.Fatalf("fixture line: %+v, want issued to node-b", line)
	}
	if err := lease.m.Lifecycle().Placements.DeletePlacement("leased"); err != nil {
		t.Fatal(err)
	}
	lease.m.reads.forget("node-b")
	if err := lease.fgProcessHeartbeat("node-b", "proc-other", "other", 1); err != nil {
		t.Fatal(err)
	}
	if err := lease.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := finalize(lease); reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), "node-b (volume leased: no report)") {
		t.Fatalf("finalize with node-b holding only the leased line, unreported for it: %v", err)
	}
}

// An idle host (no placement, no lease) is judged by its last reported
// level, kept with its node record across a master restart: a host that
// reported 1, emptied and went quiet does not block the finalize; a host
// whose last report was 0 and then idles blocks it, naming the host.
func TestFinalizeFormatJudgesAnIdleHostByItsLastLevel(t *testing.T) {
	finalize := func(r *isolationRig) error {
		_, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
		return err
	}
	quiet := func(r *isolationRig) { // every earlier report leaves the freshness window
		now := time.Now()
		r.m.reads.mu.Lock()
		r.m.reads.now = func() time.Time { return now.Add(time.Hour) }
		r.m.reads.mu.Unlock()
	}
	for _, tc := range []struct {
		name   string
		before []uint32 // earlier reports, oldest first
		level  uint32   // the last report
		want   string   // "" passes
	}{
		{"last-1-passes", nil, 1, ""},
		{"last-0-blocks", nil, 0, "node-b (last reported level 0)"},
		{"1-then-0-blocks", []uint32{1}, 0, "node-b (last reported level 0)"},
		{"0-then-1-passes", []uint32{0}, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			authDir, lcDir := upgradedStoreDir(t), t.TempDir()
			r := newIsolationRig(t, false, authDir, lcDir)
			r.createVolume(t, "held")
			r.place(t, "held", "node-b")
			for _, l := range append(append([]uint32(nil), tc.before...), tc.level) {
				if err := r.fgProcessHeartbeat("node-b", "proc-held", "held", l); err != nil {
					t.Fatal(err)
				}
			}
			if err := r.m.Lifecycle().Placements.DeletePlacement("held"); err != nil { // emptied
				t.Fatal(err)
			}
			quiet(r)
			if err := r.fgHeartbeat("node-a", 1); err != nil {
				t.Fatal(err)
			}
			check := func(r *isolationRig, when string) {
				t.Helper()
				err := finalize(r)
				if tc.want == "" {
					if err != nil {
						t.Fatalf("%s: finalize with node-b idle, last reported 1: %v", when, err)
					}
					return
				}
				if reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), tc.want) {
					t.Fatalf("%s: finalize with node-b idle, last reported 0: %v, want %q", when, err, tc.want)
				}
			}
			if tc.want != "" {
				check(r, "before a restart") // refused: the level stays 0
			}
			// Across a restart the master has no report of node-b: its node
			// record keeps the last level.
			r.close(t)
			r2 := newIsolationRig(t, false, authDir, lcDir)
			if err := r2.fgHeartbeat("node-a", 1); err != nil {
				t.Fatal(err)
			}
			check(r2, "after a restart")
		})
	}
}

// Keeping a host's last read level is ordered and fails closed: of two
// heartbeats, the later one's level is the one left on the node record even
// when the earlier one's write is still in progress; a failed write never
// refuses the heartbeat, shows read_level_not_kept, and the finalize refuses
// the host until a later write succeeds.
func TestTheLastReadLevelIsKeptInOrderAndFailsClosed(t *testing.T) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	nodes := r.m.Lifecycle().Nodes
	level := func() (uint32, bool) {
		rec, ok := nodes.GetNode("node-b")
		if !ok || rec.ReadsLevel == nil {
			return 0, false
		}
		return *rec.ReadsLevel, true
	}

	// Ordering: the level-1 keeper is held after settling its level, before
	// it writes (a barrier ahead of the node store's own lock). A level-0
	// report comes meanwhile; its keeper must wait for the first, so 0 is the
	// level left on the record. Without that ordering the second keeper
	// writes 0 at once and the held first then writes 1 over it.
	entered, gate := make(chan struct{}), make(chan struct{})
	var opened sync.Once
	var firstTaken atomic.Bool
	openGate := func() { opened.Do(func() { close(gate) }) }
	// Only the first keeper is held; any later one passes straight through
	// (sync.Once would block it too, hiding a missing keep lock).
	r.m.testAfterReadsSettle = func() {
		if firstTaken.CompareAndSwap(false, true) {
			close(entered)
			<-gate
		}
	}
	first, second := make(chan error, 1), make(chan error, 1)
	var waiting []chan error
	defer func() { // on every exit: open the gate and join the keepers
		openGate()
		for _, ch := range waiting {
			select {
			case <-ch:
			case <-time.After(10 * time.Second):
				t.Error("a keeper did not return")
			}
		}
		r.m.testAfterReadsSettle = nil
	}()
	r.m.reads.note("node-b", "", "p1", 1)
	waiting = append(waiting, first)
	go func() { first <- r.m.recordReadsLevel("node-b") }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the first keeper never settled its level")
	}
	r.m.reads.note("node-b", "", "p1", 0)
	waiting = append(waiting, second)
	go func() { second <- r.m.recordReadsLevel("node-b") }()
	select {
	case err := <-second: // only an unordered keeper gets here first
		waiting = waiting[:1]
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(200 * time.Millisecond): // the second waits for the first
	}
	openGate()
	for _, ch := range waiting {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("a keeper did not return")
		}
	}
	waiting = nil
	if l, ok := level(); !ok || l != 0 {
		t.Fatalf("node record level %d (%v) after reports 1 then 0, want 0", l, ok)
	}

	// Fail closed without refusing: with node-record writes failing, node-b's
	// heartbeat is still accepted and ingested, its status says the level is
	// not kept, and the finalize refuses node-b by name.
	// node-a holds a lease on "renew" (granted and renewed once).
	r.createVolume(t, "renew")
	r.place(t, "renew", "node-a")
	if err := ingestV11(r.m, authority.Observation{ServerID: "node-a", ObservedAt: time.Now().UTC(),
		Slots: []authority.SlotFact{{VolumeID: "renew", ReplicaID: "r1", DataAddr: "127.0.0.1:19131", CtrlAddr: "127.0.0.1:19132"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.m.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	waitAuthorityLine(t, r.m.Publisher(), "renew")
	leaseID := &control.WorkspaceIdentity{ServerId: "node-a", VolumeId: "renew", ReplicaId: "r1", Epoch: 1}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, leaseID); err != nil {
		t.Fatal(err)
	}
	// node-b's earlier level-0 process entry goes, so its next report (level
	// 1) is a change that must be written.
	r.m.reads.forget("node-b")
	failed := errors.New("injected node record write failure")
	nodes.SetPersistHookForTest(func() error { return failed })
	if err := r.fgHeartbeat("node-b", 1); err != nil {
		t.Fatalf("heartbeat while its level cannot be kept: %v, want accepted", err)
	}
	// The heartbeat's facts were ingested, not only acknowledged: a new
	// slot it reports is in the observation store.
	if err := r.fgProcessHeartbeat("node-b", "proc-new", "seen-unkept", 1); err != nil {
		t.Fatalf("heartbeat while its level cannot be kept: %v, want accepted", err)
	}
	if _, ok := r.m.ObservationHost().Store().SlotFactOnServer("node-b", "seen-unkept", "r-proc-new"); !ok {
		t.Fatal("a heartbeat accepted while the level write failed was not ingested")
	}
	if !strings.Contains(r.logs.String(), "keeping its read level") {
		t.Fatalf("the failed level write was not logged: %q", r.logs.String())
	}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, leaseID); err != nil {
		t.Fatalf("lease renewal while node-record writes fail: %v, want renewed", err)
	}
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatalf("node-a's heartbeat while record writes fail: %v, want accepted", err)
	}
	notKept := func() bool {
		for _, n := range r.m.ObservationSnapshot(time.Now()).Nodes {
			for _, c := range n.Conditions {
				if n.NodeName == "node-b" && c.Reason == "read_level_not_kept" {
					return true
				}
			}
		}
		return false
	}
	if !notKept() {
		t.Fatal("node-b's status does not say its read level is not kept")
	}
	_, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	if reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), "node-b") || !strings.Contains(status.Convert(err).Message(), "read level not kept durably") {
		t.Fatalf("finalize with node-b's level unkept: %v", err)
	}
	nodes.SetPersistHookForTest(nil)
	// Writes work again: the next heartbeats keep both hosts' levels (node-a's
	// failed during the window too).
	if err := r.fgHeartbeat("node-b", 1); err != nil {
		t.Fatalf("heartbeat after the write recovers: %v", err)
	}
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatalf("node-a's heartbeat after the write recovers: %v", err)
	}
	if l, ok := level(); !ok || l != 1 {
		t.Fatalf("node record level %d (%v) after the recovered write, want 1", l, ok)
	}
	if notKept() {
		t.Fatal("node-b's status still says not kept after the write succeeded")
	}
	if _, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1}); err != nil {
		t.Fatalf("finalize once node-b's level is kept: %v", err)
	}
}
