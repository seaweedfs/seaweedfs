package csi

import (
	"context"
	"strings"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"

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

// volumeReplicationFactor is the volume context's replicationFactor, else the
// one recorded when the volume was staged.
func (s *NodeServer) volumeReplicationFactor(req *csipb.NodeStageVolumeRequest, volumeID string) string {
	if rf := req.GetVolumeContext()["replicationFactor"]; rf != "" {
		return rf
	}
	s.stagedMu.Lock()
	defer s.stagedMu.Unlock()
	if info := s.staged[volumeID]; info != nil {
		return info.replicationFactor
	}
	return ""
}

// checkMountedReplicatedPaths accepts a mounted retry of a replicated volume
// only when the target it was staged with holds at most one path. The
// transport and target come from the retained staged state or the staging
// markers, never from the request's publish context; when they cannot be
// proven the retry is refused. Paths are never changed: logging out or
// disconnecting one in place would pull it from under the mounted workload.
func (s *NodeServer) checkMountedReplicatedPaths(ctx context.Context, volumeID, stagingPath, replicationFactor string) error {
	transport := s.mountedTransport(volumeID, stagingPath)
	target := ""
	if transport != "" {
		target = s.mountedTarget(volumeID, stagingPath, transport)
	}
	if target == "" {
		return refuseMountedUnknownTarget(volumeID, replicationFactor)
	}
	var paths int
	switch transport {
	case transportISCSI:
		if s.iscsiUtil == nil {
			return refuseMountedUnknownTarget(volumeID, replicationFactor)
		}
		sessions, err := s.iscsiUtil.SessionPortals(ctx, target)
		if err != nil {
			return status.Errorf(codes.Internal, "list iscsi sessions: %v", err)
		}
		paths = len(sessions)
	case transportNVMe:
		if s.nvmeUtil == nil {
			return refuseMountedUnknownTarget(volumeID, replicationFactor)
		}
		list, err := s.nvmeUtil.ListPaths(ctx, target)
		if err != nil {
			return status.Errorf(codes.Internal, "list nvme paths: %v", err)
		}
		paths = len(list)
	default:
		return refuseMountedUnknownTarget(volumeID, replicationFactor)
	}
	if paths > 1 {
		return refuseMountedSeveralPaths(volumeID, replicationFactor, paths)
	}
	return nil
}

// mountedTransport is the transport a mounted volume was staged with: the
// retained staged state first, then the staging transport marker.
func (s *NodeServer) mountedTransport(volumeID, stagingPath string) string {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	s.stagedMu.Unlock()
	if info != nil && info.stagingPath == stagingPath && info.transport != "" {
		return info.transport
	}
	return readTransportFile(stagingPath)
}

// mountedTarget is the IQN or NQN a mounted volume was staged with: the
// retained staged state first, then the staging target marker. Empty when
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
	return readTargetFile(stagingPath)
}

func refuseMountedUnknownTarget(volumeID, replicationFactor string) error {
	return status.Errorf(codes.FailedPrecondition,
		"volume %s (replicationFactor=%q) is mounted but its staged target is not known, so its paths cannot be checked; stop the workload, unstage and restage the volume with one path",
		volumeID, replicationFactor)
}
