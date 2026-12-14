package master

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Config and the accepted static topology are immutable during a master's
// lifetime. Without either producer a first dynamic placement cannot be issued.
// Both callers hold workspaceMu and check recorded retries/conflicts before
// requiring a producer for a new record or first placement.
func (h *Host) requireAssignmentProducer(volume string) error {
	if h.cfg.LifecycleProductLoop || volume == "" {
		return nil // empty names retain the existing argument validation
	}
	for _, v := range h.topo.Volumes {
		if v.VolumeID == volume {
			return nil
		}
	}
	return status.Errorf(codes.FailedPrecondition, "volume %q is not in the static topology and the lifecycle product loop is off; start blockmaster with --lifecycle-product-loop-interval (for example 100ms)", volume)
}
