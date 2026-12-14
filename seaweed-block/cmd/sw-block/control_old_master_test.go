package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// Control: a v1.1.0 master's QueryWorkspace answer after a clean revoke+ACK.
// The ACK identity carries no server id (the old master never set it) and
// there is no current_holder. Same binding, lease and ACK epoch as a release.
func oldMasterReleased() *control.WorkspaceStatus {
	return &control.WorkspaceStatus{
		Lease:         &control.WorkspaceLeaseFact{ReplicaId: "r1", Epoch: 3, Revoking: true, ValidForNs: 0},
		RevocationAck: &control.WorkspaceRevocationAck{Identity: &control.WorkspaceIdentity{VolumeId: "v1", ReplicaId: "r1", Epoch: 3}, HeadGen: 9},
		Bindings:      []*control.WorkspaceBinding{{VolumeId: "v1", ServerId: "s1", DataAddr: "127.0.0.1:9201", CtrlAddr: "127.0.0.1:9202"}},
	}
}

func TestControl997OldMasterStopUsesLegacyWithoutRevoke(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	old := releaseQuery
	releaseQuery = func(context.Context, string, string) (*control.WorkspaceStatus, error) {
		return oldMasterReleased(), nil
	}
	t.Cleanup(func() { releaseQuery = old })
	var out bytes.Buffer
	result := releaseLease(context.Background(), env, map[string]string{"SWB_MASTER_ADDR": "master", "SWB_VOLUME_ID": "v1", "SWB_REPLICA_ID": "r1", "SWB_SERVER_ID": "s1"}, true, &out)
	if !result.Legacy || result.Released || len(h.lease.revoked()) != 0 {
		t.Fatalf("old-master stop=%+v", result)
	}
	// A server-less old ACK still cannot assert the newer exact-identity fact.
	if r, _ := leaseVerdict(oldMasterReleased(), "v1", "r1", "s1", 3); r.Released {
		t.Fatal("weakened ACK identity check")
	}
}

func TestControl997OldMasterStartRefusesTheReleasedVolume(t *testing.T) {
	old := releaseQuery
	releaseQuery = func(context.Context, string, string) (*control.WorkspaceStatus, error) {
		return oldMasterReleased(), nil
	}
	t.Cleanup(func() { releaseQuery = old })
	var out, errs bytes.Buffer
	v := volumeSpec{VolumeID: "v1", ReplicaID: "r1", ServerID: "s1", Master: "127.0.0.1:1", DataAddr: "127.0.0.1:9201", CtrlAddr: "127.0.0.1:9202"}
	code := prepareVolumeStart(context.Background(), v, &out, &errs)
	t.Logf("start against an old master: code=%d %s", code, errs.String())
	if code != 0 {
		t.Errorf("volume start of a cleanly stopped volume refuses against a v1.1.0 master")
	}
}

func TestOwnerUnreadableDoesNotSelectLegacyStartOrStop(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	old := releaseQuery
	reply := oldMasterReleased()
	reply.OwnerUnreadable = true
	releaseQuery = func(context.Context, string, string) (*control.WorkspaceStatus, error) { return reply, nil }
	t.Cleanup(func() { releaseQuery = old })
	code, _, errs := runStart(env, h.spec(true), startOpts{Wait: time.Second})
	if code != 2 || h.called("enable") != 0 || !strings.Contains(errs, "volume_start_owner_unknown") {
		t.Fatalf("unreadable start=%d %s", code, errs)
	}
	var out bytes.Buffer
	result := releaseLease(context.Background(), env, map[string]string{"SWB_MASTER_ADDR": "master", "SWB_VOLUME_ID": "v1", "SWB_REPLICA_ID": "r1", "SWB_SERVER_ID": "s1"}, true, &out)
	if result.Legacy || result.Released || !strings.Contains(result.Message, "owner unknown") || len(h.lease.revoked()) != 0 {
		t.Fatalf("unreadable stop=%+v", result)
	}
}

func TestOwnerUnreadableShowKeepsLeaseAndMoveFacts(t *testing.T) {
	newFakeHost(t)
	reply := oldMasterReleased()
	reply.OwnerUnreadable = true
	reply.Moves = []*control.WorkspaceGrant{{RequestId: "historical", VolumeId: "v1", OldEpoch: 2, NewEpoch: 3, OldReplicaId: "r1", NewReplicaId: "r1", Issued: true}}
	f := &fakeWorkspace{status: reply}
	addr, _ := startFakeWorkspace(t, f)
	var out, errs bytes.Buffer
	code := runWorkspaceShow([]string{"--master", addr, "--volume", "v1"}, &out, &errs)
	for _, want := range []string{"owner observation: unreadable", "replica: r1", "epoch: 3", "recorded ACK: r1@3", "move: request=historical", "binding: host=s1"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %q: code=%d %s %s", want, code, out.String(), errs.String())
		}
	}
	if code != 0 || f.n("MoveWorkspace") != 0 {
		t.Fatalf("show=%d %s", code, errs.String())
	}
}
