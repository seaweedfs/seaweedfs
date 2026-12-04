package main

import (
	"context"
	"fmt"
	"io"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/wsclient"
)

const unknownStartOwnerCost = "The master could not prove the current authority holder. START refuses rather than guessing from issued moves, ACKs or prepared bindings. An operator who independently knows the correct host can use the force-move operation's --target-host option; START cannot choose or print that target."

// A recorded release is final at its old epoch. Only the existing clean
// move path can issue a new epoch; start never renews the released epoch.
func prepareVolumeStart(ctx context.Context, v volumeSpec, stdout, stderr io.Writer) int {
	setup, cancel := context.WithTimeout(ctx, volumeReleaseSetup)
	defer cancel()
	ws, err := releaseQuery(setup, v.Master, v.VolumeID)
	if err != nil {
		fmt.Fprintf(stderr, "sw-block volume start: volume_start_owner_unknown: %v; the unit was not started\n", err)
		fmt.Fprintln(stderr, unknownStartOwnerCost)
		return wsExitRefusedLocally
	}
	// Modern masters answer with a holder, first-launch proof or an
	// unreadable-owner marker. Older replies omit all three.
	if legacyWorkspaceMaster(ws) {
		fmt.Fprintln(stdout, "legacy start: master predates owner observation; use the existing authority path")
		return 0
	}
	if !ws.GetOwnerUnreadable() && ws.GetNeverPublished() && ws.GetCurrentHolder() == nil && ws.GetLease() == nil && ws.GetRevocationAck() == nil && len(ws.GetMoves()) == 0 {
		fmt.Fprintln(stdout, "first start: no published authority line or workspace history")
		return 0
	}
	owner := startLineOwner(ws, v)
	if owner == "" {
		fmt.Fprintln(stderr, "sw-block volume start: volume_start_owner_unknown: the current authority holder is unknown or inconsistent; the unit was not started")
		fmt.Fprintln(stderr, unknownStartOwnerCost)
		return wsExitRefusedLocally
	}
	if owner != v.ServerID || ws.GetCurrentHolder().GetReplicaId() != v.ReplicaID {
		fmt.Fprintf(stderr, "sw-block volume start: volume_start_served_elsewhere: served by %s; the unit was not started\n", owner)
		return wsExitRefusedLocally
	}
	binding := volumeHostBinding(ws, v.VolumeID, v.ServerID)
	if binding == nil {
		fmt.Fprintln(stdout, "legacy start: no binding for this host; use the existing authority line")
		return 0
	}
	if binding.GetDataAddr() != v.DataAddr || binding.GetCtrlAddr() != v.CtrlAddr {
		fmt.Fprintln(stderr, "sw-block volume start: volume_start_binding_mismatch: settings do not match this host's binding; the unit was not started")
		return wsExitRefusedLocally
	}
	released, _ := leaseVerdict(ws, v.VolumeID, v.ReplicaID, v.ServerID, 0)
	epoch := ws.GetLease().GetEpoch()
	if !released.Released {
		if ws.GetLease().GetRevoking() {
			fmt.Fprintf(stderr, "sw-block volume start: volume_start_revoked_without_release: %s@%d has no recorded clean release for %s; the unit was not started\n", v.ReplicaID, epoch, v.ServerID)
			fmt.Fprintln(stderr, "An explicit forced move may lose writes after the last published HEAD. It moves authority only; then rerun volume start:")
			fmt.Fprintln(stderr, shellCommand("sw-block", "ops", "workspace", "force-move", "--master", v.Master, "--volume", v.VolumeID,
				"--target-host", v.ServerID, "--target-data", v.DataAddr, "--target-ctrl", v.CtrlAddr,
				"--request-id", fmt.Sprintf("volume-start-force:%s@%d", v.VolumeID, epoch), "--confirm-forced", fmt.Sprintf("%s@%d", v.VolumeID, epoch)))
			return wsExitRefusedLocally
		}
		// QueryWorkspace already proves the current issued move. Starting does
		// not resend it (which would read HEAD again) or mint another epoch.
		return 0
	}
	q := &control.WorkspaceMove{RequestId: volumeStartMoveID(v.VolumeID, epoch),
		VolumeId: v.VolumeID, ExpectedReplicaId: v.ReplicaID, ExpectedEpoch: epoch,
		TargetReplicaId: v.ReplicaID, TargetServerId: v.ServerID, TargetDataAddr: v.DataAddr, TargetCtrlAddr: v.CtrlAddr, Kind: "clean"}
	fmt.Fprintf(stdout, "+ clean same-host move %s/%s@%d (request %s)\n", v.ServerID, v.ReplicaID, epoch, q.RequestId)
	client, err := workspaceDial(v.Master)
	if err != nil {
		fmt.Fprintf(stderr, "sw-block volume start: volume_start_move_not_sent: %v\n", err)
		return 1
	}
	defer client.Close()
	grant, err := client.CleanMove(setup, q)
	if err != nil {
		fmt.Fprintf(stderr, "sw-block volume start: volume_start_move: %v; rerun the same volume start (request %s)\n", err, q.RequestId)
		return workspaceExit(wsclient.OutcomeOf(err))
	}
	if grant.GetNewEpoch() != epoch+1 || grant.GetOldHost() != v.ServerID {
		fmt.Fprintln(stderr, "sw-block volume start: volume_start_move_outcome_unknown: grant is not epoch+1; the unit was not started")
		return wsExitUnknown
	}
	fmt.Fprintf(stdout, "clean move granted: %s/%s@%d; start the unit\n", v.ServerID, v.ReplicaID, grant.GetNewEpoch())
	return 0
}

func volumeStartMoveID(volume string, epoch uint64) string {
	return fmt.Sprintf("volume-start:%s@%d", volume, epoch)
}

// Only the master's authority-line/placement projection identifies an owner.
// Prepared targets never prove current membership. Conflicting epoch facts
// cannot authorize a unit start or a forced-move recommendation.
func startLineOwner(ws *control.WorkspaceStatus, v volumeSpec) string {
	if ws.GetOwnerUnreadable() {
		return ""
	}
	h := ws.GetCurrentHolder()
	if h.GetVolumeId() != v.VolumeID || h.GetServerId() == "" || h.GetReplicaId() == "" || h.GetEpoch() == 0 {
		return ""
	}
	if l := ws.GetLease(); l != nil && (l.GetEpoch() != h.GetEpoch() || l.GetReplicaId() != h.GetReplicaId()) {
		return ""
	}
	for _, g := range ws.GetMoves() {
		if g.GetIssued() && g.GetVolumeId() == v.VolumeID && g.GetNewEpoch() == h.GetEpoch() && (g.GetNewHost() != h.GetServerId() || g.GetNewReplicaId() != h.GetReplicaId()) {
			return ""
		}
	}
	return h.GetServerId()
}
