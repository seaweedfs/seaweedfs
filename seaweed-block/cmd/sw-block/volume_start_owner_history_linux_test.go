package main

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
	"strings"
	"testing"
	"time"
)

// Registering B as a prepared target does not move the legacy line from A.
// This history uses the real placement, registration and revocation producers.
func TestVolumeStartPreparedTargetNeverBecomesTheLineOwner(t *testing.T) {
	for name, revoke := range map[string]bool{"revoked": true, "unrevoked": false} {
		t.Run(name, func(t *testing.T) {
			mh, stop := startDeleteMaster(t, master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }})
			defer stop()
			conn, e := grpc.NewClient(mh.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if e != nil {
				t.Fatal(e)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			rpc := control.NewWorkspaceServiceClient(conn)
			for _, host := range []string{"s7", "host-b"} {
				if _, e = mh.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: host, DataAddr: "127.0.0.1:9200", CtrlAddr: "127.0.0.1:9100"}); e != nil {
					t.Fatal(e)
				}
			}
			if _, e = control.NewLifecycleServiceClient(conn).CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "vol-a", SizeBytes: 1 << 20, ReplicationFactor: 1}); e != nil {
				t.Fatal(e)
			}
			// A committed legacy placement has no explicit workspace binding.
			if _, e = mh.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "vol-a", DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{{VolumeID: "vol-a", ServerID: "s7", ReplicaID: "r3", Source: lifecycle.PlacementSourceExistingReplica}}}); e != nil {
				t.Fatal(e)
			}
			if _, e = control.NewObservationServiceClient(conn).ReportHeartbeat(ctx, &control.HeartbeatReport{ReadsLevel: 1, ServerId: "s7", SentAt: timestamppb.Now(), Reachable: true, Eligible: true, Slots: []*control.HeartbeatSlot{{VolumeId: "vol-a", ReplicaId: "r3", DataAddr: "127.0.0.1:19200", CtrlAddr: "127.0.0.1:19100"}}}); e != nil {
				t.Fatal(e)
			}
			if _, e = mh.RunLifecycleProductTick(); e != nil {
				t.Fatal(e)
			}
			for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				if line, ok := mh.Publisher().VolumeAuthorityLine("vol-a"); ok && line.Epoch == 1 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("no legacy line")
				}
			}
			id := &control.WorkspaceIdentity{VolumeId: "vol-a", ReplicaId: "r3", ServerId: "s7", Epoch: 1}
			if _, e = rpc.RenewWorkspaceLease(ctx, id); e != nil {
				t.Fatal(e)
			}
			if _, e = rpc.RegisterWorkspaceBinding(ctx, &control.WorkspaceBinding{VolumeId: "vol-a", ServerId: "host-b", DataAddr: "127.0.0.1:29200", CtrlAddr: "127.0.0.1:29100"}); e != nil {
				t.Fatal(e)
			}
			if revoke {
				if _, e = rpc.RevokeWorkspace(ctx, id); e != nil {
					t.Fatal(e)
				}
			}
			ws, e := rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: "vol-a"})
			if e != nil || len(ws.GetBindings()) != 1 || len(ws.GetMoves()) != 0 || ws.GetRevocationAck() != nil {
				t.Fatalf("history=%v err=%v", ws, e)
			}
			for _, host := range []string{"s7", "host-b"} {
				t.Run(host, func(t *testing.T) {
					h := newFakeHost(t)
					env := h.env(t)
					volumeReleaseSetup = 10 * time.Second // Real disk-backed master uses the production setup budget.
					stubResolve(t, "00112233445566778899aabbccddeeff", nil)
					old := releaseQuery
					releaseQuery = func(ctx context.Context, _, v string) (*control.WorkspaceStatus, error) {
						return rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: v})
					}
					defer func() { releaseQuery = old }()
					v := h.spec(true)
					v.Master = mh.Addr()
					v.ServerID = host
					v.DataAddr, v.CtrlAddr = "127.0.0.1:19200", "127.0.0.1:19100"
					if host == "host-b" {
						v.DataAddr = "127.0.0.1:29200"
						v.CtrlAddr = "127.0.0.1:29100"
					}
					code, _, errs := runStart(env, v, startOpts{Wait: time.Second})
					if host == "s7" {
						if code != 0 || h.called("enable") != 1 || strings.Contains(errs, "served by host-b") || strings.Contains(errs, "sw-block ops workspace force-move") {
							t.Fatalf("source A: code=%d enable=%d %s", code, h.called("enable"), errs)
						}
						if !revoke {
							if c, out, er := runStop(env, stopOpts{Volume: "vol-a", NoCut: true, Timeout: time.Second}); c != 0 || !strings.Contains(out, "legacy stop") {
								t.Fatalf("legacy stop=%d %s %s", c, out, er)
							}
							if c, out, er := runStart(env, v, startOpts{Wait: time.Second}); c != 0 || h.called("enable") != 2 {
								t.Fatalf("legacy restart=%d %s %s", c, out, er)
							}
						}
					} else if code != 2 || h.called("enable") != 0 || !strings.Contains(errs, "served by s7") || strings.Contains(errs, "sw-block ops workspace force-move") {
						t.Fatalf("prepared B: code=%d enable=%d %s", code, h.called("enable"), errs)
					}
					after, e := rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: "vol-a"})
					if e != nil || len(after.GetMoves()) != 0 {
						t.Fatalf("START issued move: %v %v", after, e)
					}
				})
			}
		})
	}
}

// Creating a spec precedes the holder's first report and authority publication.
func TestVolumeStartFreshSpecBeforeAnyPublishedLine(t *testing.T) {
	mh, stop := startDeleteMaster(t, master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }})
	defer stop()
	conn, err := grpc.NewClient(mh.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err = control.NewLifecycleServiceClient(conn).CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "vol-a", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	rpc := control.NewWorkspaceServiceClient(conn)
	ws, err := rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: "vol-a"})
	if err != nil || !ws.GetNeverPublished() || ws.GetCurrentHolder() != nil || ws.GetLease() != nil || ws.GetRevocationAck() != nil || len(ws.GetMoves()) != 0 {
		t.Fatalf("fresh reply=%v err=%v", ws, err)
	}
	h := newFakeHost(t)
	env := h.env(t)
	volumeReleaseSetup = 10 * time.Second
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	old := releaseQuery
	releaseQuery = func(ctx context.Context, _, v string) (*control.WorkspaceStatus, error) {
		return rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: v})
	}
	t.Cleanup(func() { releaseQuery = old })
	v := h.spec(true)
	v.Master = mh.Addr()
	if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 || h.called("enable") != 1 {
		t.Fatalf("fresh start: code=%d enable=%d %s", code, h.called("enable"), errs)
	}
}
