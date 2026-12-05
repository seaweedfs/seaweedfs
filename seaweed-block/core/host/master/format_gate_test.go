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
// and at level 1 alike (the refusal is at the grant, never at the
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
				if level == 1 && !reported {
					// Placement alone grants nothing. A move issues a lease and
					// therefore needs this target process's own report.
					if placeErr != nil || reasonOf(moveErr) != lifecycleclient.ReasonFormatHostsTooOld {
						t.Fatalf("silent target: placement=%v move=%v", placeErr, moveErr)
					}
					return
				}
				if level == 0 {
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
// reported yet (unknown is placeable; the grant waits for its report).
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

// The finalize is refused, naming it, while a process holding a volume
// reports level 0, and leaves the attestation file in v1.0.x's form (level
// 0). Once that process reads level 1 it writes the envelope (format_level
// 1), switches the publisher, and a second finalize writes nothing. A
// restarted master is still at level 1 (FormatGate: Finalize,
// FinalizeKeepsHosts, OneWay).
func TestFinalizeFormatBlocksOnAnOldHolderAndIsDurable(t *testing.T) {
	authDir, lcDir := upgradedStoreDir(t), t.TempDir()
	r := newIsolationRig(t, false, authDir, lcDir)
	file := filepath.Join(authDir, storeAttestationFile)
	finalize := func() (*control.FinalizeFormatResponse, error) {
		return r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	}
	if err := r.fgHeartbeat("node-a", 1); err != nil {
		t.Fatal(err)
	}
	r.createVolume(t, "held")
	r.place(t, "held", "node-b")
	for _, step := range []struct {
		reads uint32
		want  string
		md    string
	}{{0, "node-b (volume held reads level 0)", "volume held reads level 0"}} {
		if err := r.fgProcessHeartbeat("node-b", "proc-held", "held", step.reads); err != nil {
			t.Fatal(err)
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
	if err := r.fgProcessHeartbeat("node-b", "proc-held", "held", 1); err != nil {
		t.Fatal(err)
	}
	resp, err := finalize()
	if err != nil || resp.GetFormatLevel() != 1 || resp.GetAlready() {
		t.Fatalf("finalize with the holder at level 1: %+v %v", resp, err)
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

// listedAs says whether resp lists server with a detail containing want.
func listedAs(resp *control.FinalizeFormatResponse, server, want string) bool {
	for _, u := range resp.GetUnconfirmed() {
		if u.GetServerId() == server && strings.Contains(u.GetDetail(), want) {
			return true
		}
	}
	return false
}

// A host the finalize cannot confirm is listed, not blocking: a held volume
// with no report, a registered host with no report, an old process that
// holds no volume. The list comes with a refusal (typed metadata) and with
// the finalize alike; only the old holder blocks.
func TestFinalizeFormatListsTheHostsItCannotConfirm(t *testing.T) {
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	r.createVolume(t, "va")
	r.place(t, "va", "node-a")
	r.createVolume(t, "held")
	r.place(t, "held", "node-b")
	if err := r.fgProcessHeartbeat("node-a", "old-stray", "vx", 0); err != nil {
		t.Fatal(err)
	}
	if err := r.fgProcessHeartbeat("node-a", "proc-va", "va", 0); err != nil {
		t.Fatal(err)
	}
	listed := map[string]string{
		"node-a": "process old-stray of vx (reads level 0), holds no volume",
		"node-b": "volume held: no report",
	}
	_, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	if reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), "node-a (volume va reads level 0)") {
		t.Fatalf("finalize with node-a's holder of va at level 0: %v", err)
	}
	_, md := lifecycleclient.ReasonDetail(err)
	if len(md) != 3 || md[lifecycleclient.HostMetadataPrefix+"node-a"] != "volume va reads level 0" {
		t.Fatalf("refusal metadata %v, want host.node-a and the listed hosts", md)
	}
	for server, why := range listed {
		if md[lifecycleclient.UnconfirmedMetadataPrefix+server] != why {
			t.Fatalf("refusal metadata %v, want unconfirmed.%s = %q", md, server, why)
		}
	}
	if err := r.fgProcessHeartbeat("node-a", "proc-va", "va", 1); err != nil {
		t.Fatal(err)
	}
	resp, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	if err != nil || resp.GetFormatLevel() != 1 {
		t.Fatalf("finalize with only unconfirmed hosts left: %+v %v, want finalized", resp, err)
	}
	got := map[string]string{}
	for _, u := range resp.GetUnconfirmed() {
		got[u.GetServerId()] = u.GetDetail()
	}
	if len(got) != len(listed) {
		t.Fatalf("finalize listed %v, want %v", got, listed)
	}
	for server, why := range listed {
		if got[server] != why {
			t.Fatalf("finalize listed %v, want %s = %q", got, server, why)
		}
	}
}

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
	// node-b (holding "held") reports level 1; node-a, retired, never
	// reported: the finalize goes through.
	if err := r.fgHeartbeat("node-b", 1); err != nil {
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
	r.createVolume(t, "va")
	r.place(t, "va", "node-b")
	if err := r.fgProcessHeartbeat("node-b", "old-proc", "va", 0); err != nil {
		t.Fatal(err)
	}
	if err := r.fgProcessHeartbeat("node-b", "new-proc", "vb", 1); err != nil {
		t.Fatal(err)
	}
	_, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	if reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(status.Convert(err).Message(), "volume va reads level 0") {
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
// finalize lists the stale report and does not block on it; at level 1 a
// placement onto the server stays refused by the format check, which still
// reads the kept entry.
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
	resp, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	if err != nil || !listedAs(resp, "node-b", "volume va: stale report (reads level 0)") {
		t.Fatalf("finalize with a silent old holder of va: %+v %v, want finalized listing node-b's stale report", resp, err)
	}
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
// window: the grant for vb is refused; the finalize lists the stale report.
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
	r.m.format.v.Store(1)
	if why := r.m.grantTooOld("node-b", "vb"); !strings.Contains(why, "binary_too_old") {
		t.Fatalf("level 1: the grant for vb, held by the silent old process: %q, want binary_too_old", why)
	}
	r.m.format.v.Store(0)
	resp, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
	if err != nil || !listedAs(resp, "node-b", "volume vb: stale report (reads level 0)") {
		t.Fatalf("finalize with the old process's stale report for vb: %+v %v, want finalized listing it", resp, err)
	}
}

// A line names the process it was issued for, and a holder of any binary
// (v1.0.0 on) adopts only a line naming its own incarnation
// (line_incarnation_test.go in core/host/volume). So a holder that restarts
// mid-lease, on an old binary, serves nothing until the line is re-issued for
// its new incarnation, and that re-issue is refused at the publication
// boundary (binary_too_old) on the new process's own report: the line keeps
// naming the dead process, though a sibling process on the same server keeps
// reporting level 1 (the grant reads p2's own report, never p1's or a
// sibling's). The control restarts on a binary that reads the level and gets
// the line re-issued for it.
func TestAHolderRestartedOnAnOldBinaryIsNotReissuedItsLine(t *testing.T) {
	for _, old := range []bool{true, false} {
		t.Run(map[bool]string{true: "old-binary", false: "control"}[old], func(t *testing.T) {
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
			var mu sync.Mutex
			var refused []string // admissions refused for the restarted process
			m.testPublicationAdmission = func(ask authority.AssignmentAsk, next func() error) error {
				err := next()
				if ask.VolumeID == "v" && ask.Incarnation == "p2" && err != nil {
					mu.Lock()
					refused = append(refused, err.Error())
					mu.Unlock()
				}
				return err
			}
			m.format.v.Store(1)
			m.Start()
			t.Cleanup(func() { closeTestMaster(t, m) })
			conn, err := grpc.NewClient(m.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			t.Cleanup(cancel)
			r := &isolationRig{m: m, logs: logs, ws: control.NewWorkspaceServiceClient(conn), lc: control.NewLifecycleServiceClient(conn), obs: control.NewObservationServiceClient(conn), ctx: ctx}
			if _, err := m.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-b", DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302"}); err != nil {
				t.Fatal(err)
			}
			r.createVolume(t, "v")
			r.place(t, "v", "node-b")
			r.createVolume(t, "w") // the control volume: its holder reads level 1
			r.place(t, "w", "node-b")
			beat := func(inc string, reads uint32) {
				t.Helper()
				if _, err := r.obs.ReportHeartbeat(ctx, &control.HeartbeatReport{ServerId: "node-b", SentAt: timestamppb.Now(), Reachable: true, Eligible: true, ReadsLevel: reads,
					Slots: []*control.HeartbeatSlot{{VolumeId: "v", ReplicaId: "r1", DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302", Incarnation: inc, Reachable: true, Eligible: true}}}); err != nil {
					t.Fatal(err)
				}
				// A sibling process on node-b, serving another volume, reads level 1.
				if err := r.fgProcessHeartbeat("node-b", "sibling", "w", 1); err != nil {
					t.Fatal(err)
				}
			}
			// waitFor ticks the product loop and heartbeats inc until cond holds.
			waitFor := func(what, inc string, reads uint32, cond func() bool) {
				t.Helper()
				deadline := time.Now().Add(30 * time.Second)
				for !cond() {
					if time.Now().After(deadline) {
						line, _ := m.Publisher().VolumeAuthorityLine("v")
						t.Fatalf("%s: never happened (line %+v)", what, line)
					}
					beat(inc, reads)
					if _, err := m.RunLifecycleProductTick(); err != nil {
						t.Fatal(err)
					}
					time.Sleep(50 * time.Millisecond)
				}
			}
			lineFor := func(inc string) func() bool {
				return func() bool {
					line, ok := m.Publisher().VolumeAuthorityLine("v")
					return ok && line.Incarnation == inc
				}
			}
			waitFor("the line issued for p1", "p1", 1, lineFor("p1"))
			// p1 dies; the same replica restarts as p2 at the same endpoints.
			if !old {
				waitFor("the line re-issued for p2 (reads level 1)", "p2", 1, lineFor("p2"))
				return
			}
			waitFor("the re-issue for p2 refused", "p2", 0, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(refused) > 0
			})
			mu.Lock()
			why := refused[0]
			mu.Unlock()
			if !strings.Contains(why, "binary_too_old") {
				t.Fatalf("the re-issue for p2 was refused with %q, want binary_too_old", why)
			}
			line, ok := m.Publisher().VolumeAuthorityLine("v")
			if !ok || line.Incarnation != "p1" {
				t.Fatalf("the line after p2's refusal: %+v %v, want it still naming p1 (p2 adopts nothing)", line, ok)
			}
			// The refusal is not silent: the master's status names the
			// refused server with its report level (binary_too_old).
			st, err := control.NewClusterEvidenceServiceClient(conn).GetClusterStatus(ctx, &control.GetClusterStatusRequest{})
			if err != nil {
				t.Fatal(err)
			}
			found, seenW := false, false
			for _, vol := range st.GetVolumes() {
				seenW = seenW || vol.GetVolumeId() == "w"
				for _, c := range vol.GetConditions() {
					if c.GetReason() != "binary_too_old" {
						continue
					}
					if vol.GetVolumeId() != "v" {
						t.Fatalf("volume %s, held by a process reading level 1, shows binary_too_old: %v", vol.GetVolumeId(), c)
					}
					if strings.Contains(c.GetMessage(), "node node-b's process for this volume reads format level 0") {
						found = true
					}
				}
			}
			if !found || !seenW {
				t.Fatalf("the master's status: v's refused holder shown %v, control volume w listed %v: %v", found, seenW, st.GetVolumes())
			}
		})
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
