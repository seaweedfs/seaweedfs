package master

import (
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fgV100Heartbeat sends a heartbeat shaped as a v1.0 holder sends it: a slot
// with no incarnation and no reads level.
func (r *isolationRig) fgV100Heartbeat(server, vol string) error {
	_, err := r.obs.ReportHeartbeat(r.ctx, &control.HeartbeatReport{ServerId: server, SentAt: timestamppb.Now(), Reachable: true, Eligible: true,
		Slots: []*control.HeartbeatSlot{{VolumeId: vol, ReplicaId: "r1", DataAddr: hbPorts[server][0], CtrlAddr: hbPorts[server][1]}}})
	return err
}

// v100IdentityRig is a level-1 cluster whose volume v is held on node-b by a
// capable process (its own report reads 1) with a live lease.
func v100IdentityRig(t *testing.T) *isolationRig {
	t.Helper()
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
	return r
}

// Identity check (2) of the v1.1.2 bound: a v1.0-shaped heartbeat from a new
// process on the holder's server supersedes the cached report of the capable
// predecessor (as unreported or level 0), so that process's renewals are
// refused at level 1 and during the finalize intent; it never renews on its
// predecessor's proof. The capable process's next report renews again (twin).
func TestAV100HeartbeatSupersedesTheCachedReportSoItsRenewalsAreRefused(t *testing.T) {
	if !finalizeServingChild(t) {
		return
	}
	for _, phase := range []string{"level-1", "finalize-intent"} {
		t.Run(phase, func(t *testing.T) {
			r := v100IdentityRig(t)
			renew := func() error {
				_, err := r.ws.RenewWorkspaceLease(r.ctx, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", Epoch: 1, ServerId: "node-b"})
				return err
			}
			switch phase {
			case "level-1":
				if _, _, err := r.m.FinalizeFormat(1); err != nil || r.m.formatLevel() != 1 {
					t.Fatalf("finalize: level %d, %v", r.m.formatLevel(), err)
				}
			case "finalize-intent":
				// A real finalize, held at its durable barrier: the intent is
				// open (the publisher's own flag set by BeginFormatFinalize),
				// the level still 0 on disk.
				entered, release := make(chan struct{}), make(chan struct{})
				releaseOnce := sync.OnceFunc(func() { close(release) })
				previous := syncAttestationDir
				syncAttestationDir = func(dir string) error { close(entered); <-release; return previous(dir) }
				t.Cleanup(func() { syncAttestationDir = previous })
				finalized := make(chan error, 1)
				go func() { _, _, err := r.m.FinalizeFormat(1); finalized <- err }()
				t.Cleanup(func() {
					releaseOnce()
					select {
					case <-finalized:
					case <-time.After(10 * time.Second):
						t.Error("finalize did not finish")
					}
				})
				select {
				case <-entered:
				case <-r.ctx.Done():
					t.Fatal("finalize never reached its durable barrier")
				}
				if r.m.formatLevel() != 0 || !r.m.formatFinalizing.Load() {
					t.Fatalf("not in the intent: level %d finalizing %v", r.m.formatLevel(), r.m.formatFinalizing.Load())
				}
			}
			if err := renew(); err != nil {
				t.Fatalf("the capable holder could not renew: %v", err)
			}
			// A replacement process on a v1.0 binary reports before renewing.
			if err := r.fgV100Heartbeat("node-b", "v"); err != nil {
				t.Fatal(err)
			}
			if reads, reported := r.m.reads.entry("node-b", "v", r.m.servedBy("node-b")); reported && reads >= 1 {
				t.Fatalf("the v1.0-shaped heartbeat left the predecessor's report (reads %d) for the volume", reads)
			}
			if err := renew(); err == nil {
				t.Fatal("a v1.0 replacement renewed on its predecessor's proof")
			}
			// Twin: the capable process reports again and renews.
			if err := r.fgProcessHeartbeat("node-b", "capable-v", "v", 1); err != nil {
				t.Fatal(err)
			}
			if err := renew(); err != nil {
				t.Fatalf("the capable process could not renew after reporting again: %v", err)
			}
		})
	}
}
