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

// refuseMountedISCSIWithSeveralSessions fails a mounted retry of a replicated
// iSCSI volume whose target holds sessions to more than one portal. The
// sessions are left as they are: logging one out in place would pull a path
// from under the mounted workload.
func (s *NodeServer) refuseMountedISCSIWithSeveralSessions(ctx context.Context, req *csipb.NodeStageVolumeRequest, volumeID, stagingPath string) error {
	if s.iscsiUtil == nil {
		return nil
	}
	replicationFactor := req.GetVolumeContext()["replicationFactor"]
	if replicationFactor == "" {
		s.stagedMu.Lock()
		if prev := s.staged[volumeID]; prev != nil {
			replicationFactor = prev.replicationFactor
		}
		s.stagedMu.Unlock()
	}
	if singleReplicaVolume(replicationFactor) {
		return nil
	}
	iqn := readTargetFile(stagingPath)
	if iqn == "" {
		return nil
	}
	sessions, err := s.iscsiUtil.SessionPortals(ctx, iqn)
	if err != nil {
		return status.Errorf(codes.Internal, "list iscsi sessions: %v", err)
	}
	if len(sessions) > 1 {
		return refuseMountedSeveralPaths(volumeID, replicationFactor, len(sessions))
	}
	return nil
}
