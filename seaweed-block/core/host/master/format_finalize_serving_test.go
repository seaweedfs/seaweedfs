package master

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
)

// A held persistence callback and all Host teardown stay in a bounded child.
func finalizeServingChild(t *testing.T) bool {
	t.Helper()
	if os.Getenv("FINALIZE_SERVING_CHILD") == t.Name() {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1")
	cmd.Env = append(os.Environ(), "FINALIZE_SERVING_CHILD="+t.Name())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("bounded finalize child: %v\n%s", err, out)
	}
	return false
}

func TestFinalizeRequiresTheGrantedHoldersReadReport(t *testing.T) {
	if !finalizeServingChild(t) {
		return
	}
	for _, tc := range []struct {
		name     string
		reported bool
		level    uint32
	}{
		{"never-reported", false, 0}, {"stale-old", true, 0}, {"stale-capable", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := upgradedStoreDir(t)
			disk, err := authority.NewFileAuthorityStore(dir)
			if err != nil {
				t.Fatal(err)
			}
			if err := disk.Put(authority.DurableRecord{VolumeID: "v", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, WriteSeq: 1, DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302"}); err != nil {
				t.Fatal(err)
			}
			if err := disk.Close(); err != nil {
				t.Fatal(err)
			}
			r := newIsolationRig(t, false, dir, t.TempDir())
			r.createVolume(t, "v")
			r.place(t, "v", "node-b")
			var now atomic.Int64
			now.Store(time.Now().UnixNano())
			r.m.reads.now = func() time.Time { return time.Unix(0, now.Load()) }
			if tc.reported {
				if err := r.fgProcessHeartbeat("node-b", "holder-v", "v", tc.level); err != nil {
					t.Fatal(err)
				}
			}
			// This is an actual level-0 grant, not just an unserved placement.
			if _, err := r.ws.RenewWorkspaceLease(r.ctx, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", Epoch: 1, ServerId: "node-b"}); err != nil {
				t.Fatal(err)
			}
			now.Add(int64(time.Hour)) // old report remains tied to the serving volume
			response, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1})
			if tc.level == 1 {
				if err != nil || response.GetFormatLevel() != 1 {
					t.Fatalf("reported capable holder: %v %v", response, err)
				}
				return
			}
			if reasonOf(err) != lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(err.Error(), "node-b") || !strings.Contains(err.Error(), "volume v") {
				t.Fatalf("serving holder without a level-1 report: response=%v error=%v, want typed refusal naming node-b / volume v", response, err)
			}
			if r.m.formatLevel() != 0 {
				t.Fatal("refused finalize changed the level")
			}
			if err := r.fgProcessHeartbeat("node-b", "holder-v", "v", 1); err != nil {
				t.Fatal(err)
			}
			if response, err := r.lc.FinalizeFormat(r.ctx, &control.FinalizeFormatRequest{Level: 1}); err != nil || response.GetFormatLevel() != 1 {
				t.Fatalf("capable holder cannot finalize: %v %v", response, err)
			}
		})
	}
}

func TestFinalizeSerializesTheLevelZeroPublicationBoundary(t *testing.T) {
	if !finalizeServingChild(t) {
		return
	}
	dir := upgradedStoreDir(t)
	disk, err := authority.NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.Put(authority.DurableRecord{VolumeID: "v", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, WriteSeq: 1, DataAddr: hbPorts["node-b"][0], CtrlAddr: hbPorts["node-b"][1]}); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	r := newIsolationRig(t, false, dir, t.TempDir())
	r.createVolume(t, "v")
	r.place(t, "v", "node-b")
	if err := r.fgProcessHeartbeat("node-b", "capable-v", "v", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", Epoch: 1, ServerId: "node-b"}); err != nil {
		t.Fatal(err)
	}
	r.createVolume(t, "fresh")
	if _, err := r.ws.RegisterWorkspaceBinding(r.ctx, &control.WorkspaceBinding{VolumeId: "fresh", ServerId: "node-b", DataAddr: "127.0.0.1:19301", CtrlAddr: "127.0.0.1:19302"}); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	previous := syncAttestationDir
	syncAttestationDir = func(dir string) error { close(entered); <-release; return previous(dir) }
	t.Cleanup(func() { syncAttestationDir = previous })
	t.Cleanup(releaseOnce)
	finalized := make(chan error, 1)
	go func() { _, _, err := r.m.FinalizeFormat(1); finalized <- err }()
	select {
	case <-entered:
	case <-r.ctx.Done():
		t.Fatal("finalize never reached its directory barrier")
	}
	// A valid renewal must complete while the actual durable raise is held.
	renewCtx, cancelRenew := context.WithTimeout(r.ctx, time.Second)
	_, renewErr := r.ws.RenewWorkspaceLease(renewCtx, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", Epoch: 1, ServerId: "node-b"})
	cancelRenew()
	if renewErr != nil {
		t.Fatalf("renewal blocked by durable finalize: %v", renewErr)
	}
	// The holder restarts on a level-0 binary after the finalize check.
	if err := r.fgProcessHeartbeat("node-b", "old-v", "v", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", Epoch: 1, ServerId: "node-b"}); err == nil {
		t.Fatal("replacement old process renewed the still-live lease during finalize")
	}
	if err := r.fgProcessHeartbeat("node-b", "capable-v", "v", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", Epoch: 1, ServerId: "node-b"}); err != nil {
		t.Fatalf("capable process could not resume memory-only renewal during finalize: %v", err)
	}
	if err := r.fgProcessHeartbeat("node-b", "old-v", "v", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.PlaceWorkspace(r.ctx, &control.WorkspacePlacement{VolumeId: "fresh", ServerId: "node-b", ReplicaId: "r1"}); reasonOf(err) != lifecycleclient.ReasonBinaryTooOld {
		t.Fatalf("known-old placement bypassed finalize intent: %v", err)
	}
	preview, err := r.ws.PreviewWorkspaceMove(r.ctx, &control.WorkspaceMove{RequestId: "during-finalize", VolumeId: "v", ExpectedReplicaId: "r1", ExpectedEpoch: 1, TargetReplicaId: "r1", TargetServerId: "node-b", TargetDataAddr: "127.0.0.1:19301", TargetCtrlAddr: "127.0.0.1:19302", Kind: "forced", Force: true})
	if err != nil || preview.GetAdmitted() || preview.GetReasonCode() != lifecycleclient.ReasonBinaryTooOld {
		t.Fatalf("old guarded move bypassed finalize intent: %v %v", preview, err)
	}
	granted := make(chan error, 1)
	var published atomic.Bool
	go func() {
		granted <- r.m.admitWorkspacePublication(authority.AssignmentAsk{VolumeID: "v", ReplicaID: "r1", DataAddr: hbPorts["node-b"][0], CtrlAddr: hbPorts["node-b"][1], Intent: authority.IntentBind}, func() error { published.Store(true); return nil })
	}()
	// The intent must reject the old publication before the held write ends.
	select {
	case err := <-granted:
		if err == nil || published.Load() || !strings.Contains(err.Error(), "binary_too_old") {
			t.Fatalf("level-0 publication crossed the finalize barrier: published=%v error=%v", published.Load(), err)
		}
	case <-r.ctx.Done():
		t.Fatal("publication waited for the durable write instead of checking the intent")
	}
	releaseOnce()
	select {
	case err := <-finalized:
		if err != nil {
			t.Fatal(err)
		}
	case <-r.ctx.Done():
		t.Fatal("finalize did not finish")
	}
	// Completing the durable raise keeps the renewal proof gate. Unknown
	// move targets remain placeable and still face the ordinary lease barrier.
	r.m.reads.forget("node-b")
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", Epoch: 1, ServerId: "node-b"}); err == nil {
		t.Fatal("unreported process renewed after finalize completed")
	}
	preview, err = r.ws.PreviewWorkspaceMove(r.ctx, &control.WorkspaceMove{RequestId: "after-finalize", VolumeId: "v", ExpectedReplicaId: "r1", ExpectedEpoch: 1, TargetReplicaId: "r1", TargetServerId: "node-b", TargetDataAddr: "127.0.0.1:19301", TargetCtrlAddr: "127.0.0.1:19302", Kind: "forced", Force: true})
	if err != nil || !strings.Contains(preview.GetReason(), "lease expiry plus clock-skew") {
		t.Fatalf("unreported guarded move did not reach its existing lease barrier: %v %v", preview, err)
	}
	if err := r.fgProcessHeartbeat("node-b", "capable-v", "v", 1); err != nil {
		t.Fatal(err)
	}
	preview, err = r.ws.PreviewWorkspaceMove(r.ctx, &control.WorkspaceMove{RequestId: "after-finalize-capable", VolumeId: "v", ExpectedReplicaId: "r1", ExpectedEpoch: 1, TargetReplicaId: "r1", TargetServerId: "node-b", TargetDataAddr: "127.0.0.1:19301", TargetCtrlAddr: "127.0.0.1:19302", Kind: "forced", Force: true})
	if err != nil || preview.GetReasonCode() == lifecycleclient.ReasonFormatHostsTooOld || !strings.Contains(preview.GetReason(), "lease expiry plus clock-skew") {
		t.Fatalf("reported capable guarded move did not reach its existing lease barrier: %v %v", preview, err)
	}
}
