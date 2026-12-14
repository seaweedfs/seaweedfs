package main

import (
	"context"
	"fmt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
	"sync"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// The unit models the shipped FINAL-lease refusal: enabling it at the ACKed
// epoch exits 79. Only a clean move clearing that ACK lets the start serve.
func TestVolumeStopThenStartMovesBeforeEnablingTheUnit(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	f := &fakeWorkspace{move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
		if q.GetKind() != "clean" || q.GetForce() || q.GetExpectedEpoch() != 3 || q.GetExpectedReplicaId() != "r3" || q.GetTargetServerId() != "s7" {
			t.Errorf("unexpected start move: %v", q)
		}
		g := cleanGrant(q)
		g.OldHost = "s7"
		h.lease.set(func(m *fakeLeaseMaster) { m.epoch, m.acked, m.revoking = g.GetNewEpoch(), false, false })
		return g, nil
	}}
	addr, _ := startFakeWorkspace(t, f)
	v := h.spec(true)
	v.Master = addr
	exited79 := false
	env.Systemctl = func(ctx context.Context, args ...string) (string, error) {
		if args[0] == "enable" {
			h.lease.mu.Lock()
			final := h.lease.acked
			h.lease.mu.Unlock()
			if final {
				exited79 = true
				return "workspace lease FINAL", fmt.Errorf("exit status 79")
			}
		}
		return h.systemctl(ctx, args...)
	}
	if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 {
		t.Fatal(errs)
	}
	if code, out, errs := runStop(env, stopOpts{Volume: v.VolumeID, Timeout: time.Second}); code != 0 {
		t.Fatalf("stop=%d %s %s", code, out, errs)
	}
	if code, out, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 || exited79 {
		t.Fatalf("restart=%d exited79=%v %s %s", code, exited79, out, errs)
	}
	if f.n("MoveWorkspace") != 1 {
		t.Fatalf("moves=%d, want one clean move", f.n("MoveWorkspace"))
	}
	h.lease.mu.Lock()
	epoch := h.lease.epoch
	h.lease.mu.Unlock()
	if epoch != 4 {
		t.Fatalf("epoch=%d, want 4", epoch)
	}
	if got := f.moves[0]; got.GetRequestId() == "" || !strings.Contains(got.GetRequestId(), v.VolumeID) || got.GetTargetDataAddr() != v.DataAddr || got.GetTargetCtrlAddr() != v.CtrlAddr {
		t.Fatalf("request identity/endpoints: %v", got)
	}
}

// The master issued the move but its answer was lost. The next query has
// no ACK: its stored move proves the grant without sending another move.
func TestVolumeStartLostMoveAnswerUsesTheVisibleGrant(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	h.lease.set(func(m *fakeLeaseMaster) { m.acked, m.revoking = true, true })
	var mu sync.Mutex
	var saved *control.WorkspaceGrant
	f := &fakeWorkspace{move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
		mu.Lock()
		defer mu.Unlock()
		if saved != nil {
			if q.GetRequestId() != saved.GetRequestId() || q.GetExpectedEpoch() != 3 {
				t.Errorf("replay changed request: %v", q)
			}
			return saved, nil
		}
		saved = cleanGrant(q)
		saved.OldHost = "s7"
		h.lease.set(func(m *fakeLeaseMaster) { m.epoch, m.acked, m.revoking = 4, false, false })
		return nil, status.Error(codes.Unavailable, "lost issued answer")
	}}
	addr, _ := startFakeWorkspace(t, f)
	oldQuery := releaseQuery
	releaseQuery = func(ctx context.Context, master, volume string) (*control.WorkspaceStatus, error) {
		ws, err := oldQuery(ctx, master, volume)
		mu.Lock()
		defer mu.Unlock()
		if saved != nil {
			ws.Moves = []*control.WorkspaceGrant{saved}
		}
		return ws, err
	}
	t.Cleanup(func() { releaseQuery = oldQuery })
	v := h.spec(true)
	v.Master = addr
	if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != wsExitUnknown || h.called("enable") != 0 {
		t.Fatalf("lost answer start=%d enabled=%d %s", code, h.called("enable"), errs)
	}
	if code, out, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 {
		t.Fatalf("rerun=%d %s %s", code, out, errs)
	}
	if f.n("MoveWorkspace") != 1 || len(f.moves) != 1 {
		t.Fatalf("visible grant caused another move: %v", f.moves)
	}
	h.lease.mu.Lock()
	epoch := h.lease.epoch
	h.lease.mu.Unlock()
	if epoch != 4 {
		t.Fatalf("rerun minted epoch %d, want 4", epoch)
	}
}

func TestVolumeStartRevokedWithoutReleaseRefusesBeforeTheUnit(t *testing.T) {
	for _, valid := range []int64{int64(time.Second), 0} {
		t.Run(fmt.Sprintf("valid-%d", valid), func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			stubResolve(t, "00112233445566778899aabbccddeeff", nil)
			h.lease.set(func(m *fakeLeaseMaster) { m.revoking, m.acked, m.validNs = true, false, valid })
			enables := 0
			env.Systemctl = func(ctx context.Context, args ...string) (string, error) {
				if args[0] == "enable" {
					enables++
					return "revoked", fmt.Errorf("exit status 79")
				}
				return h.systemctl(ctx, args...)
			}
			v := h.spec(true)
			code, _, errs := runStart(env, v, startOpts{Wait: time.Second})
			want := "sw-block ops workspace force-move --master 10.0.0.1:9180 --volume vol-a --target-host s7 --target-data 10.0.0.7:9201 --target-ctrl 10.0.0.7:9202 --request-id volume-start-force:vol-a@3 --confirm-forced vol-a@3"
			if code != 2 || enables != 0 || !strings.Contains(errs, "volume_start_revoked_without_release") || !strings.Contains(errs, want) || !strings.Contains(errs, "may lose writes after the last published HEAD") {
				t.Fatalf("start=%d enables=%d %s", code, enables, errs)
			}
		})
	}
}

func TestVolumeStartNeverRegistersBindings(t *testing.T) {
	for _, retired := range []bool{false, true} {
		t.Run(fmt.Sprint(retired), func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			stubResolve(t, "00112233445566778899aabbccddeeff", nil)
			h.lease.set(func(m *fakeLeaseMaster) { m.acked, m.revoking = !retired, !retired })
			f := &fakeWorkspace{move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
				g := cleanGrant(q)
				g.OldHost = "s7"
				return g, nil
			}}
			addr, _ := startFakeWorkspace(t, f)
			v := h.spec(true)
			v.Master = addr
			old := releaseQuery
			releaseQuery = func(ctx context.Context, a, b string) (*control.WorkspaceStatus, error) {
				ws, e := old(ctx, a, b)
				ws.Bindings = []*control.WorkspaceBinding{{VolumeId: v.VolumeID, ServerId: v.ServerID, DataAddr: v.DataAddr, CtrlAddr: v.CtrlAddr, Retired: retired}}
				return ws, e
			}
			t.Cleanup(func() { releaseQuery = old })
			code, _, errs := runStart(env, v, startOpts{Wait: time.Second})
			if f.n("RegisterWorkspaceBinding") != 0 {
				t.Fatal("start attempted admin binding registration")
			}
			wantMoves := 1
			if retired {
				wantMoves = 0
			}
			if code != 0 || f.n("MoveWorkspace") != wantMoves {
				t.Fatalf("retired=%v code=%d moves=%d %s", retired, code, f.n("MoveWorkspace"), errs)
			}
		})
	}
}

func TestVolumeStartMovedAwayNeverPrintsAForceCommand(t *testing.T) {
	for _, fromMove := range []bool{false, true} {
		t.Run(fmt.Sprint(fromMove), func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			stubResolve(t, "00112233445566778899aabbccddeeff", nil)
			h.lease.set(func(m *fakeLeaseMaster) { m.revoking = true; m.acked = false })
			old := releaseQuery
			releaseQuery = func(ctx context.Context, a, b string) (*control.WorkspaceStatus, error) {
				ws, e := old(ctx, a, b)
				ws.CurrentHolder = nil
				ws.Moves = nil
				ws.Bindings = []*control.WorkspaceBinding{{VolumeId: "vol-a", ServerId: "host-b"}}
				if fromMove {
					ws.Bindings = append(ws.Bindings, &control.WorkspaceBinding{VolumeId: "vol-a", ServerId: "s7"})
					ws.CurrentHolder = &control.WorkspaceIdentity{VolumeId: "vol-a", ServerId: "host-b", ReplicaId: "r3", Epoch: 3}
					ws.Moves = []*control.WorkspaceGrant{{VolumeId: "vol-a", NewReplicaId: "r3", NewEpoch: 3, OldEpoch: 2, Issued: true, NewHost: "host-b"}}
				}
				if !fromMove {
					return nil, status.Error(codes.FailedPrecondition, "workspace_owner_unknown")
				}
				return ws, e
			}
			t.Cleanup(func() { releaseQuery = old })
			v := h.spec(true)
			code, _, errs := runStart(env, v, startOpts{Wait: time.Second})
			if code != 2 || h.called("enable") != 0 || (fromMove && !strings.Contains(errs, "served by host-b")) || (!fromMove && !strings.Contains(errs, "volume_start_owner_unknown")) || strings.Contains(errs, "sw-block ops workspace force-move") {
				t.Fatalf("code=%d enable=%d %s", code, h.called("enable"), errs)
			}
		})
	}
}

func TestVolumeStartConflictingOwnerFactsNeverSuggestForce(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	h.lease.set(func(m *fakeLeaseMaster) { m.revoking, m.acked = true, true })
	old := releaseQuery
	releaseQuery = func(ctx context.Context, a, b string) (*control.WorkspaceStatus, error) {
		ws, e := old(ctx, a, b)
		ws.Moves = []*control.WorkspaceGrant{{Issued: true, VolumeId: "vol-a", NewEpoch: 3, NewReplicaId: "r3", NewHost: "another-host"}}
		return ws, e
	}
	t.Cleanup(func() { releaseQuery = old })
	code, _, errs := runStart(env, h.spec(true), startOpts{Wait: time.Second})
	if code != 2 || h.called("enable") != 0 || !strings.Contains(errs, "volume_start_owner_unknown") || strings.Contains(errs, "sw-block ops workspace force-move") {
		t.Fatalf("code=%d %s", code, errs)
	}
}

func TestVolumeStartUnreadableOwnerHasNoForceAdvice(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	h.lease.set(func(m *fakeLeaseMaster) { m.queryErr = fmt.Errorf("master unavailable") })
	code, _, errs := runStart(env, h.spec(true), startOpts{Wait: time.Second})
	if code != 2 || h.called("enable") != 0 || !strings.Contains(errs, "volume_start_owner_unknown") || strings.Contains(errs, "sw-block ops workspace force-move") {
		t.Fatalf("code=%d %s", code, errs)
	}
}

func TestVolumeStartUnknownOwnerRefusesWithoutChoosingAHost(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	old := releaseQuery
	releaseQuery = func(context.Context, string, string) (*control.WorkspaceStatus, error) {
		return nil, status.Error(codes.FailedPrecondition, "workspace_owner_unknown")
	}
	t.Cleanup(func() { releaseQuery = old })
	code, _, errs := runStart(env, h.spec(true), startOpts{Wait: time.Second})
	for _, want := range []string{"volume_start_owner_unknown", "could not prove", "operator who independently knows", "--target-host"} {
		if !strings.Contains(errs, want) {
			t.Fatalf("missing %q: %d %s", want, code, errs)
		}
	}
	if code != 2 || h.called("enable") != 0 || strings.Contains(errs, "sw-block ops workspace force-move") {
		t.Fatalf("chose a target: %d %s", code, errs)
	}
}

func TestVolumeStartOlderMasterUsesLegacyWithoutMoving(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	h.lease.set(func(m *fakeLeaseMaster) { m.acked, m.revoking = true, true })
	f := &fakeWorkspace{move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
		g := cleanGrant(q)
		g.OldHost = "s7"
		return g, nil
	}}
	addr, _ := startFakeWorkspace(t, f)
	v := h.spec(true)
	v.Master = addr
	old := releaseQuery
	f.status, _ = old(context.Background(), addr, v.VolumeID)
	f.status.CurrentHolder = nil
	f.status.Moves = []*control.WorkspaceGrant{{VolumeId: v.VolumeID, Issued: true, NewEpoch: 3, NewReplicaId: "r3", NewHost: "s7"}}
	releaseQuery = workspaceQuery // Nil field is omitted by the real gRPC/protobuf reply.
	t.Cleanup(func() { releaseQuery = old })
	// An older reply has move and ACK facts but no modern owner observation; no new move is issued.
	code, _, errs := runStart(env, v, startOpts{Wait: time.Second})
	if code != 0 || h.called("enable") != 1 || f.n("MoveWorkspace") != 0 || strings.Contains(errs, "sw-block ops workspace force-move") {
		t.Fatalf("older master: code=%d enable=%d moves=%d %s", code, h.called("enable"), f.n("MoveWorkspace"), errs)
	}
}

// Modern fresh replies use positive proof; older replies use the legacy path.
func TestVolumeStartNewFreshAndOlderMasterUseTheirOwnPaths(t *testing.T) {
	for _, proof := range []bool{false, true} {
		t.Run(fmt.Sprintf("proof-%v", proof), func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			stubResolve(t, "00112233445566778899aabbccddeeff", nil)
			old := releaseQuery
			releaseQuery = func(context.Context, string, string) (*control.WorkspaceStatus, error) {
				return &control.WorkspaceStatus{NeverPublished: proof}, nil
			}
			t.Cleanup(func() { releaseQuery = old })
			code, out, errs := runStart(env, h.spec(true), startOpts{Wait: time.Second})
			if proof {
				if code != 0 || h.called("enable") != 1 || !strings.Contains(out, "first start") {
					t.Fatalf("first launch: code=%d enable=%d %s", code, h.called("enable"), errs)
				}
			} else if code != 0 || h.called("enable") != 1 || !strings.Contains(out, "legacy start") {
				t.Fatalf("legacy: code=%d enable=%d %s", code, h.called("enable"), errs)
			}
		})
	}
}

func TestVolumeStartNeverPublishedCannotOverrideAuthorityHistory(t *testing.T) {
	for name, ws := range map[string]*control.WorkspaceStatus{
		"line":  {NeverPublished: true, CurrentHolder: &control.WorkspaceIdentity{}},
		"lease": {NeverPublished: true, Lease: &control.WorkspaceLeaseFact{}},
		"ack":   {NeverPublished: true, RevocationAck: &control.WorkspaceRevocationAck{}},
		"move":  {NeverPublished: true, Moves: []*control.WorkspaceGrant{{}}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			stubResolve(t, "00112233445566778899aabbccddeeff", nil)
			old := releaseQuery
			releaseQuery = func(context.Context, string, string) (*control.WorkspaceStatus, error) { return ws, nil }
			t.Cleanup(func() { releaseQuery = old })
			if code, _, errs := runStart(env, h.spec(true), startOpts{Wait: time.Second}); code != 2 || h.called("enable") != 0 || !strings.Contains(errs, "volume_start_owner_unknown") {
				t.Fatalf("contradiction: code=%d enable=%d %s", code, h.called("enable"), errs)
			}
		})
	}
}
