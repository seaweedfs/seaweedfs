package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/wsclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Missing placement must withhold automatic start/release without hiding the
// epoch facts a repair request needs. Force admission itself is unchanged.
func TestVolumeUnreadableOwnerKeepsRepairQueryAndShow(t *testing.T) {
	mh, stop := startDeleteMaster(t, master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) {
		return authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", Detached: true, RemoteLSN: 42}, nil
	}})
	defer stop()
	seedForcedVolumeLease(t, mh, true)
	if err := mh.Lifecycle().Placements.DeletePlacement("vol-f"); err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(mh.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rpc := control.NewWorkspaceServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	reply, err := rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: "vol-f"})
	if err != nil || !reply.GetOwnerUnreadable() || reply.GetLease().GetEpoch() != 1 || len(reply.GetBindings()) != 2 {
		t.Fatalf("full unreadable status=%v %v", reply, err)
	}
	h := newFakeHost(t)
	env := h.env(t)
	volumeReleaseSetup = 10 * time.Second
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	oldQ := releaseQuery
	releaseQuery = func(ctx context.Context, _, v string) (*control.WorkspaceStatus, error) {
		return rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: v})
	}
	t.Cleanup(func() { releaseQuery = oldQ })
	v := h.spec(true)
	v.Master, v.VolumeID, v.ServerID, v.ReplicaID = mh.Addr(), "vol-f", "node-a", "r1"
	if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 2 || h.called("enable") != 0 || !strings.Contains(errs, "volume_start_owner_unknown") {
		t.Fatalf("start=%d %s", code, errs)
	}
	var out, errs bytes.Buffer
	recorder := &startMoveRecorder{WorkspaceServiceClient: rpc}
	oldDial := workspaceDial
	workspaceDial = func(string) (*wsclient.Client, error) { return wsclient.New(recorder), nil }
	t.Cleanup(func() { workspaceDial = oldDial })
	if code := runWorkspaceShow([]string{"--master", mh.Addr(), "--volume", "vol-f"}, &out, &errs); code != 0 || !strings.Contains(out.String(), "owner observation: unreadable") || !strings.Contains(out.String(), "replica: r1") || !strings.Contains(out.String(), "epoch: 1") || !strings.Contains(out.String(), "binding: host=node-b") {
		t.Fatalf("show=%d %s %s", code, out.String(), errs.String())
	}
	_, err = wsclient.New(recorder).ForceMove(ctx, wsclient.ForcedMove{VolumeID: "vol-f", RequestID: "unreadable-repair", TargetHost: "node-b", TargetDataAddr: "127.0.0.1:29200", TargetCtrlAddr: "127.0.0.1:29100", Confirm: "vol-f@1"})
	// The lease barrier or missing source can refuse. The assertion is only that
	// Query succeeded and the confirmed request reached the unchanged move RPC.
	if len(recorder.ids) != 1 || recorder.ids[0] != "unreadable-repair" {
		t.Fatalf("repair query blocked before move: ids=%v err=%v", recorder.ids, err)
	}
}
