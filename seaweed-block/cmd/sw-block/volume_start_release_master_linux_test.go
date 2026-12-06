package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/wsclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The real master issues the move and reports the current holder. Only the unit and holder
// process are fixtures: enabling the unit renews the real assigned epoch;
// the holder's stop ACK goes through the real detached-HEAD check.
func TestVolumeStartReleaseAgainstRealMaster(t *testing.T) {
	if os.Getenv("VOLUME_START_MASTER_CHILD") != t.Name() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1")
		cmd.Env = append(os.Environ(), "VOLUME_START_MASTER_CHILD="+t.Name())
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("bounded master stop/restart/start child: %v\n%s", err, out)
		}
		return
	}
	for _, tc := range []struct{ loseAnswer, restartMaster bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		loseAnswer := tc.loseAnswer
		t.Run(fmt.Sprintf("lost-answer-%v/master-restart-%v", loseAnswer, tc.restartMaster), func(t *testing.T) {
			for _, key := range []string{"SW_BLOCK_TLS_CERT", "SW_BLOCK_TLS_KEY", "SW_BLOCK_TLS_CA"} {
				t.Setenv(key, "")
			}
			cfg := master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true,
				WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) {
					return authority.WorkspaceHead{Gen: 9, Epoch: 1, Holder: "node-a/r1", Detached: true, RemoteLSN: 42}, nil
				}}
			mh, stop := startDeleteMaster(t, cfg)
			defer stop()
			seedForcedVolumeLease(t, mh, false)
			conn, err := grpc.NewClient(mh.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			rpc := control.NewWorkspaceServiceClient(conn)
			observations := control.NewObservationServiceClient(conn)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			h := newFakeHost(t)
			env := h.env(t)
			volumeReleaseSetup = 10 * time.Second // Real disk-backed master uses the production setup budget.
			stubResolve(t, "00112233445566778899aabbccddeeff", nil)
			oldQ, oldR, oldD := releaseQuery, workspaceRevoke, workspaceDial
			releaseQuery = func(ctx context.Context, _, volume string) (*control.WorkspaceStatus, error) {
				return rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: volume})
			}
			workspaceRevoke = func(ctx context.Context, _ string, id *control.WorkspaceIdentity) (*control.WorkspaceLeaseFact, error) {
				lease, err := rpc.RevokeWorkspace(ctx, id)
				if err != nil {
					return nil, err
				}
				_, err = rpc.AckWorkspaceRevoked(ctx, &control.WorkspaceRevocationAck{Identity: id, HeadGen: 9})
				return lease, err
			}
			recorder := &startMoveRecorder{WorkspaceServiceClient: rpc, lose: loseAnswer}
			workspaceDial = func(string) (*wsclient.Client, error) { return wsclient.New(recorder), nil }
			defer func() { releaseQuery, workspaceRevoke, workspaceDial = oldQ, oldR, oldD }()
			exited79 := false
			env.Systemctl = func(ctx context.Context, args ...string) (string, error) {
				if args[0] == "enable" {
					// A real newly enabled holder reports before it can receive its
					// first serving deadline; a move record alone grants no I/O.
					if _, err := observations.ReportHeartbeat(ctx, &control.HeartbeatReport{ReadsLevel: 1, ServerId: "node-a", SentAt: timestamppb.Now(), Reachable: true, Eligible: true,
						Slots: []*control.HeartbeatSlot{{VolumeId: "vol-f", ReplicaId: "r1", DataAddr: "127.0.0.1:19200", CtrlAddr: "127.0.0.1:19100"}}}); err != nil {
						return "report", err
					}
					ws, err := rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: "vol-f"})
					if err != nil {
						return "query", err
					}
					_, err = rpc.RenewWorkspaceLease(ctx, &control.WorkspaceIdentity{VolumeId: "vol-f", ReplicaId: "r1", ServerId: "node-a", Epoch: ws.GetCurrentHolder().GetEpoch()})
					if err != nil {
						exited79 = true
						return "FINAL", fmt.Errorf("unit exit 79: %w", err)
					}
				}
				return h.systemctl(ctx, args...)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/status":
					ws, err := rpc.QueryWorkspace(r.Context(), &control.WorkspaceVolume{VolumeId: "vol-f"})
					if err != nil {
						http.Error(w, err.Error(), 500)
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"VolumeID": "vol-f", "ReplicaID": "r1", "Epoch": ws.GetLease().GetEpoch(), "Healthy": h.healthy.Load(), "FrontendPrimaryReady": h.healthy.Load()})
				case "/status/guests":
					_ = json.NewEncoder(w).Encode(map[string]any{"connected": 0})
				case "/status/durable":
					_ = json.NewEncoder(w).Encode(map[string]any{})
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			v := h.spec(true)
			v.Master, v.VolumeID, v.ServerID, v.ReplicaID = mh.Addr(), "vol-f", "node-a", "r1"
			v.DataAddr, v.CtrlAddr, v.StatusAddr = "127.0.0.1:19200", "127.0.0.1:19100", strings.TrimPrefix(srv.URL, "http://")
			initial, e := rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: v.VolumeID})
			if e != nil || len(initial.GetMoves()) != 0 || initial.GetRevocationAck() != nil || initial.GetCurrentHolder().GetServerId() != "node-a" {
				t.Fatalf("first grant owner=%v err=%v", initial, e)
			}
			if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 {
				t.Fatal(errs)
			}
			if code, out, errs := runStop(env, stopOpts{Volume: "vol-f", NoCut: true, Timeout: time.Second}); code != 0 {
				t.Fatalf("stop=%d %s %s", code, out, errs)
			}
			if tc.restartMaster {
				// Keep the configured endpoint while losing all memory-only reports.
				cfg.Listen = mh.Addr()
				stop()
				_ = conn.Close()
				restarted, restartStop := startDeleteMaster(t, cfg)
				defer restartStop()
				restartedConn, err := grpc.NewClient(restarted.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err != nil {
					t.Fatal(err)
				}
				defer restartedConn.Close()
				rpc = control.NewWorkspaceServiceClient(restartedConn)
				observations = control.NewObservationServiceClient(restartedConn)
				recorder.WorkspaceServiceClient = rpc
			}
			code, out, errs := runStart(env, v, startOpts{Wait: time.Second})
			if loseAnswer {
				if code != wsExitUnknown || h.called("enable") != 1 {
					t.Fatalf("lost move=%d %s %s", code, out, errs)
				}
				code, out, errs = runStart(env, v, startOpts{Wait: time.Second})
			}
			if code != 0 || exited79 {
				t.Fatalf("restart=%d exit79=%v %s %s", code, exited79, out, errs)
			}
			ws, err := rpc.QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: "vol-f"})
			if err != nil {
				t.Fatal(err)
			}
			if ws.GetLease().GetEpoch() != 2 || ws.GetRevocationAck() != nil || len(ws.GetMoves()) != 1 {
				t.Fatalf("master did not issue exactly one epoch: %v", ws)
			}
			wantCalls := 1
			if len(recorder.ids) != wantCalls {
				t.Fatalf("move calls=%v", recorder.ids)
			}
			for _, id := range recorder.ids {
				if id != "volume-start:vol-f@1" {
					t.Fatalf("unstable request %q", id)
				}
			}
		})
	}
}

type startMoveRecorder struct {
	control.WorkspaceServiceClient
	ids  []string
	lose bool
}

func (c *startMoveRecorder) MoveWorkspace(ctx context.Context, q *control.WorkspaceMove, opts ...grpc.CallOption) (*control.WorkspaceGrant, error) {
	c.ids = append(c.ids, q.GetRequestId())
	g, err := c.WorkspaceServiceClient.MoveWorkspace(ctx, q, opts...)
	if err == nil && c.lose {
		c.lose = false
		return nil, status.Error(codes.Unavailable, "issued answer lost")
	}
	return g, err
}
