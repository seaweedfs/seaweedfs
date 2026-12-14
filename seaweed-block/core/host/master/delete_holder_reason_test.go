package master

import (
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The lifecycle delete of a volume whose holder has not released it is
// refused FailedPrecondition with the typed reason HOLDER_NOT_RELEASED, so a
// client (the CSI controller) keys on the reason, never the message text.
func TestDeleteOfAnUnreleasedVolumeCarriesTheTypedReason(t *testing.T) {
	h, c, ctx := reviewBindingHost(t)
	reviewLegacyBind(t, h, c, ctx, "vol")
	_, err := control.NewLifecycleServiceClient(c).DeleteVolume(ctx, &control.DeleteVolumeRequest{VolumeId: "vol"})
	if status.Code(err) != codes.FailedPrecondition || lifecycleclient.Reason(err) != lifecycleclient.ReasonHolderNotReleased {
		t.Fatalf("delete of an assigned volume: %v (reason %q), want FailedPrecondition %s", err, lifecycleclient.Reason(err), lifecycleclient.ReasonHolderNotReleased)
	}
}
