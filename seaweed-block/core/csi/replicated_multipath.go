package csi

import (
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
