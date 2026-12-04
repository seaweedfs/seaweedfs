package main

import (
	"context"
	"encoding/json"
	"github.com/seaweedfs/seaweed-block/core/auth"
	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Real role checks: the operator cannot prepare bindings; its START must
// retain the existing target across release; the second START must not read HEAD.
func TestVolumeStartWithOperatorMutualTLS(t *testing.T) {
	ca := authtest.NewCA(t, "start-ca")
	dir := t.TempDir()
	caFile := ca.WriteCA(t, dir)
	cert, key := ca.Issue(t, "master", time.Now().Add(time.Hour)).WriteFiles(t, dir, "master")
	files := map[string]link.TLSFiles{}
	var lines []string
	for who, role := range map[string]string{"admin": "admin", "operator": "operator", "node-a": "node"} {
		leaf := ca.Issue(t, who, time.Now().Add(time.Hour))
		c, k := leaf.WriteFiles(t, dir, who)
		files[who] = link.TLSFiles{Cert: c, Key: k, CA: caFile}
		lines = append(lines, leaf.Fingerprint+" "+role+" "+who)
	}
	roles, e := auth.ParseRoleFile(strings.NewReader(strings.Join(lines, "\n")))
	if e != nil {
		t.Fatal(e)
	}
	a := auth.NewAuthenticator(roles, nil)
	a.SetAudit(auth.NewAuditLog(io.Discard, nil))
	creds, e := link.ServerCredentials(link.TLSFiles{Cert: cert, Key: key, CA: caFile})
	if e != nil {
		t.Fatal(e)
	}
	var reads atomic.Int32
	mh, stop := startDeleteMaster(t, master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, Auth: a, ServerOptions: []grpc.ServerOption{creds}, WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) {
		reads.Add(1)
		return authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", Detached: true, RemoteLSN: 42}, nil
	}})
	defer stop()
	dial := func(who string) *grpc.ClientConn {
		c, e := link.ClientCredentials(files[who], "")
		if e != nil {
			t.Fatal(e)
		}
		conn, e := link.DialMaster(mh.Addr(), c)
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	ac, nc, oc := dial("admin"), dial("node-a"), dial("operator")
	admin, node, operator := control.NewWorkspaceServiceClient(ac), control.NewWorkspaceServiceClient(nc), control.NewWorkspaceServiceClient(oc)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, e = mh.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-a", DataAddr: "127.0.0.1:9200", CtrlAddr: "127.0.0.1:9100"}); e != nil {
		t.Fatal(e)
	}
	if _, e = control.NewLifecycleServiceClient(ac).CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "vol-f", SizeBytes: 1 << 20, ReplicationFactor: 1}); e != nil {
		t.Fatal(e)
	}
	b := &control.WorkspaceBinding{VolumeId: "vol-f", ServerId: "node-a", DataAddr: "127.0.0.1:19200", CtrlAddr: "127.0.0.1:19100"}
	if _, e = admin.RegisterWorkspaceBinding(ctx, b); e != nil {
		t.Fatal(e)
	}
	if _, e = admin.PlaceWorkspace(ctx, &control.WorkspacePlacement{VolumeId: "vol-f", ServerId: "node-a", ReplicaId: "r1"}); e != nil {
		t.Fatal(e)
	}
	if _, e = control.NewObservationServiceClient(nc).ReportHeartbeat(ctx, &control.HeartbeatReport{ReadsLevel: 1, ServerId: "node-a", SentAt: timestamppb.Now(), Reachable: true, Eligible: true, Slots: []*control.HeartbeatSlot{{VolumeId: "vol-f", ReplicaId: "r1", DataAddr: b.DataAddr, CtrlAddr: b.CtrlAddr}}}); e != nil {
		t.Fatal(e)
	}
	if _, e = mh.RunLifecycleProductTick(); e != nil {
		t.Fatal(e)
	}
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if line, ok := mh.Publisher().VolumeAuthorityLine("vol-f"); ok && line.Epoch == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no first authority line")
		}
	}
	id := &control.WorkspaceIdentity{VolumeId: "vol-f", ReplicaId: "r1", ServerId: "node-a", Epoch: 1}
	if _, e = node.RenewWorkspaceLease(ctx, id); e != nil {
		t.Fatal(e)
	}
	if _, e = operator.RevokeWorkspace(ctx, id); e != nil {
		t.Fatal(e)
	}
	if _, e = node.AckWorkspaceRevoked(ctx, &control.WorkspaceRevocationAck{Identity: id, HeadGen: 9}); e != nil {
		t.Fatal(e)
	}
	h := newFakeHost(t)
	env := h.env(t)
	volumeReleaseSetup = 10 * time.Second // Real disk-backed master uses the production setup budget.
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	old := releaseQuery
	releaseQuery = func(ctx context.Context, _, v string) (*control.WorkspaceStatus, error) {
		return operator.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: v})
	}
	defer func() { releaseQuery = old }()
	t.Setenv(link.EnvTLSCert, files["operator"].Cert)
	t.Setenv(link.EnvTLSKey, files["operator"].Key)
	t.Setenv(link.EnvTLSCA, caFile)
	v := h.spec(true)
	v.Master = mh.Addr()
	v.VolumeID = "vol-f"
	v.ServerID = "node-a"
	v.ReplicaID = "r1"
	v.DataAddr = b.DataAddr
	v.CtrlAddr = b.CtrlAddr
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, e := operator.QueryWorkspace(r.Context(), &control.WorkspaceVolume{VolumeId: "vol-f"})
		if e != nil {
			http.Error(w, e.Error(), 500)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"VolumeID": "vol-f", "ReplicaID": "r1", "Epoch": ws.GetLease().GetEpoch(), "Healthy": h.healthy.Load(), "FrontendPrimaryReady": h.healthy.Load()})
	}))
	defer srv.Close()
	v.StatusAddr = strings.TrimPrefix(srv.URL, "http://")
	if _, e = operator.RegisterWorkspaceBinding(ctx, b); status.Code(e) != codes.PermissionDenied {
		t.Fatalf("operator binding call=%v", e)
	}
	wsBefore, e := operator.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: "vol-f"})
	if e != nil {
		t.Fatal(e)
	}
	if volumeHostBinding(wsBefore, "vol-f", "node-a") == nil {
		t.Fatal("clean stop ACK retired the restart binding; an admin would be needed")
	}
	if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 {
		t.Fatalf("operator start=%d %s", code, errs)
	}
	n := reads.Load()
	if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 || reads.Load() != n {
		t.Fatalf("second start=%d HEAD reads %d->%d %s", code, n, reads.Load(), errs)
	}
	ws, e := operator.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: "vol-f"})
	if e != nil || ws.GetLease().GetEpoch() != 2 || len(ws.GetMoves()) != 1 {
		t.Fatalf("grant=%v err=%v", ws, e)
	}
}
