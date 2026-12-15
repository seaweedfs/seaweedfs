package csi

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errMultipathReplicated is the refusal for host multipath, more than one
// attached path, or the mounted NVMe reconnect on a volume that is not known
// to have exactly one replica. Every replica of a volume presents the same
// device identity, so the host would continue on a promoted replica as the
// same disk after an unplanned failover, where writes that completed after
// the last flush can be missing without an error.
const errMultipathReplicated = "host multipath and the mounted NVMe reconnect are refused for a volume with more than one replica (replicationFactor=%q): after an unplanned failover the host would continue on the promoted replica as the same disk; attach one path and, after a failover, stop the workload and restage"

// singleReplicaVolume reports whether the volume context says the volume has
// exactly one replica. A context without replicationFactor counts as
// replicated.
func singleReplicaVolume(replicationFactor string) bool {
	return strings.TrimSpace(replicationFactor) == "1"
}

func refuseMultipathForReplicated(replicationFactor string) error {
	return status.Errorf(codes.FailedPrecondition, errMultipathReplicated, replicationFactor)
}

func refuseMountedSeveralPaths(volumeID, replicationFactor string, paths int) error {
	return status.Errorf(codes.FailedPrecondition,
		"volume %s (replicationFactor=%q) is mounted with %d paths joined as one disk; stop the workload, unstage and restage the volume with one path",
		volumeID, replicationFactor, paths)
}

// mountedReplicationFactor is the only place a mounted volume's replication
// factor is read. It is a node fact: the retained staged state for this same
// staging path, else the node's record. Staged state or a record for another
// staging path, or a request replicationFactor that contradicts the node fact,
// is refused. A staging with no node fact takes the request's value, as a
// fresh stage does; a record that cannot be read is refused. Empty counts as
// replicated.
func (s *NodeServer) mountedReplicationFactor(volumeContext map[string]string, volumeID, stagingPath string) (string, error) {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	s.stagedMu.Unlock()
	fact := ""
	if info != nil {
		if info.stagingPath != stagingPath {
			return "", status.Errorf(codes.FailedPrecondition,
				"volume %s is staged at %q, not %q; stop the workload, unstage and restage the volume with one path",
				volumeID, info.stagingPath, stagingPath)
		}
		fact = info.replicationFactor
	} else {
		rec, state, err := s.record(volumeID)
		switch state {
		case recordUnknown:
			return "", s.refuseOwnRecord(volumeID, err)
		case recordValid:
			if !sameStagingPath(rec.StagingPath, stagingPath) {
				return "", status.Errorf(codes.FailedPrecondition,
					"volume %s is recorded at %q, not %q; stop the workload, unstage and restage the volume with one path",
					volumeID, rec.StagingPath, stagingPath)
			}
			fact = rec.ReplicationFactor
		}
	}
	requested := strings.TrimSpace(volumeContext["replicationFactor"])
	if fact == "" {
		return requested, nil
	}
	if requested != "" && requested != strings.TrimSpace(fact) {
		return "", status.Errorf(codes.FailedPrecondition,
			"volume %s was staged with replicationFactor=%q but the request says %q; stop the workload, unstage and restage the volume with one path",
			volumeID, fact, requested)
	}
	return fact, nil
}

// checkMountedReplicatedPaths enforces the rule on every stage and publish of
// a mounted volume whose replicationFactor (mountedReplicationFactor) is not
// 1: its transport and target come only from the node's retained staged state
// or staging markers (never the request or publish context), the live
// inventory for that exact NQN or IQN must prove exactly one path, and
// anything else is refused with nothing logged out or disconnected.
func (s *NodeServer) checkMountedReplicatedPaths(ctx context.Context, volumeID, stagingPath, replicationFactor string) error {
	transport := s.mountedTransport(volumeID, stagingPath)
	target := ""
	if transport != "" {
		target = s.mountedTarget(volumeID, stagingPath, transport)
	}
	if target == "" || !targetMatchesTransport(transport, target) {
		return refuseMountedUnknownTarget(volumeID, replicationFactor)
	}
	// The inventory must prove exactly one path: an error, an empty list or
	// an entry that cannot be identified is not proof.
	var paths int
	switch transport {
	case transportISCSI:
		if s.iscsiUtil == nil {
			return refuseMountedUnknownTarget(volumeID, replicationFactor)
		}
		sessions, err := s.iscsiUtil.SessionPortals(ctx, target)
		if err != nil {
			return refuseMountedUnprovenInventory(volumeID, replicationFactor, err)
		}
		for _, p := range sessions {
			if p == "" {
				return refuseMountedUnprovenInventory(volumeID, replicationFactor, errors.New("an iSCSI session is not logged in or could not be identified"))
			}
		}
		paths = len(sessions)
	case transportNVMe:
		if s.nvmeUtil == nil {
			return refuseMountedUnknownTarget(volumeID, replicationFactor)
		}
		list, err := s.nvmeUtil.ListPaths(ctx, target)
		if err != nil {
			return refuseMountedUnprovenInventory(volumeID, replicationFactor, err)
		}
		for _, p := range list {
			if p.Addr == "" && p.Controller == "" {
				return refuseMountedUnprovenInventory(volumeID, replicationFactor, errors.New("an NVMe path could not be identified"))
			}
		}
		// Every entry is counted; a single one must also be live.
		if len(list) == 1 && list[0].State != "live" {
			return refuseMountedUnprovenInventory(volumeID, replicationFactor, errors.New("the only NVMe path is not live (state "+strconv.Quote(list[0].State)+")"))
		}
		paths = len(list)
	default:
		return refuseMountedUnknownTarget(volumeID, replicationFactor)
	}
	if paths == 0 {
		return refuseMountedUnprovenInventory(volumeID, replicationFactor, errors.New("no live path"))
	}
	if paths > 1 {
		return refuseMountedSeveralPaths(volumeID, replicationFactor, paths)
	}
	return nil
}

// mountedTransport is the transport a mounted volume was staged with: the
// retained staged state first, then the node's record.
func (s *NodeServer) mountedTransport(volumeID, stagingPath string) string {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	s.stagedMu.Unlock()
	if info != nil && info.stagingPath == stagingPath && info.transport != "" {
		return info.transport
	}
	if rec, state, _ := s.record(volumeID); state == recordValid && sameStagingPath(rec.StagingPath, stagingPath) {
		return rec.Transport
	}
	return ""
}

// mountedTarget is the IQN or NQN a mounted volume was staged with: the
// retained staged state first, then the node's record. Empty when
// neither proves it.
func (s *NodeServer) mountedTarget(volumeID, stagingPath, transport string) string {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	s.stagedMu.Unlock()
	if info != nil && info.stagingPath == stagingPath {
		if transport == transportNVMe && info.nqn != "" {
			return info.nqn
		}
		if transport == transportISCSI && info.iqn != "" {
			return info.iqn
		}
	}
	if rec, state, _ := s.record(volumeID); state == recordValid && sameStagingPath(rec.StagingPath, stagingPath) && rec.Transport == transport {
		return rec.Target
	}
	return ""
}

func refuseMountedUnknownTarget(volumeID, replicationFactor string) error {
	return status.Errorf(codes.FailedPrecondition,
		"volume %s (replicationFactor=%q) is mounted but its staged target is not known, so its paths cannot be checked; stop the workload, unstage and restage the volume with one path",
		volumeID, replicationFactor)
}

func refuseMountedUnprovenInventory(volumeID, replicationFactor string, cause error) error {
	return status.Errorf(codes.FailedPrecondition,
		"volume %s (replicationFactor=%q) is mounted but its live paths cannot be proven to be exactly one (%v); stop the workload, unstage and restage the volume with one path",
		volumeID, replicationFactor, cause)
}

// targetMatchesTransport reports whether a staged target name is of the kind
// its transport uses: an NVMe target is an NQN, an iSCSI target is not.
func targetMatchesTransport(transport, target string) bool {
	isNQN := strings.HasPrefix(target, "nqn.")
	switch transport {
	case transportNVMe:
		return isNQN
	case transportISCSI:
		return !isNQN
	}
	return false
}

// refuseAnotherStagingPath keeps one staging path per volume on this node for
// a replicated volume: a fresh stage is refused, with nothing logged out or
// disconnected, while the retained staged state names another staging path
// that is still mounted or not proven unmounted. Called under the volume's
// operation lock.
func (s *NodeServer) refuseAnotherStagingPath(ctx context.Context, volumeContext map[string]string, volumeID, stagingPath string) error {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	s.stagedMu.Unlock()
	if info == nil || info.stagingPath == "" || info.stagingPath == stagingPath {
		return nil
	}
	if singleReplicaVolume(info.replicationFactor) && singleReplicaVolume(volumeContext["replicationFactor"]) {
		return nil
	}
	if mounted, err := s.mountUtil.IsMounted(ctx, info.stagingPath); err == nil && !mounted {
		return nil
	}
	return status.Errorf(codes.FailedPrecondition,
		"volume %s (replicationFactor=%q) is still staged at %q; unstage it there before staging it at %q",
		volumeID, info.replicationFactor, info.stagingPath, stagingPath)
}

// refuseLeftoverPaths refuses a fresh stage of a replicated volume while the
// kernel holds a session or path for its target to another portal or address,
// or one that cannot be identified: the stage drops none, because nothing on
// the node can prove the old one unused.
func refuseLeftoverPaths(volumeID, replicationFactor, target string) error {
	return status.Errorf(codes.FailedPrecondition,
		"volume %s (replicationFactor=%q) has sessions or paths for %s to another replica on this node: stop what uses them, disconnect them, then retry",
		volumeID, replicationFactor, target)
}

// replicatedSessionsAdmit reports whether a replicated volume's iSCSI
// session list (one entry per SID) admits its stage at portal: before the
// login none or exactly one session to portal; after it (final) exactly one.
func replicatedSessionsAdmit(sessions []string, portal string, final bool) bool {
	if len(sessions) == 0 {
		return !final
	}
	return len(sessions) == 1 && sessions[0] == portal
}

// replicatedPathsAdmit reports whether a replicated volume's NVMe path list
// admits its stage at addr: before the connect none or exactly one identified
// path to addr over transport; after it (final) exactly one, and live.
func replicatedPathsAdmit(paths []NVMeConnectedPath, addr string, transport FrontendTransport, final bool) bool {
	if len(paths) == 0 {
		return !final
	}
	if len(paths) != 1 {
		return false
	}
	p := paths[0]
	if p.Controller == "" || p.Addr != addr || p.Transport != transport {
		return false
	}
	return !final || p.State == "live"
}

// refuseDeviceMountedElsewhere is asked before a fresh stage of a replicated
// volume formats and mounts its device: a device (or partition) already
// mounted on this node belongs to another staging path the node may no
// longer remember (a plugin restart), so the stage is refused, touching
// nothing; a mount table that cannot be read refuses too.
func (s *NodeServer) refuseDeviceMountedElsewhere(ctx context.Context, volumeID, replicationFactor, device string) error {
	if singleReplicaVolume(replicationFactor) {
		return nil
	}
	points, err := s.mountUtil.DeviceMountPoints(ctx, device)
	if err != nil {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s (replicationFactor=%q): cannot tell whether device %s is already mounted (%v); stage refused",
			volumeID, replicationFactor, device, err)
	}
	if len(points) > 0 {
		return status.Errorf(codes.FailedPrecondition,
			"volume %s (replicationFactor=%q): device %s is already mounted at %v on this node; unstage it there before staging the volume again",
			volumeID, replicationFactor, device, points)
	}
	return nil
}
