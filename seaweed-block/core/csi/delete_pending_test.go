package csi

import (
	"context"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A delete blockmaster refuses for the volume's state answers a typed
// FailedPrecondition "delete pending" with blockmaster's reason, never
// Internal. The note that the holder has not released the volume follows only
// blockmaster's typed live-holder refusal (reason HOLDER_NOT_RELEASED), never
// the same words without the reason; a transport failure stays Internal.
func TestControllerDeleteOfAServedVolumeAnswersDeletePending(t *testing.T) {
	refusal := "workspace delete: live authority requires clean revocation ACK: revoke the line with its sealed generation (sw-block ops workspace revoke --epoch E --sealed-gen G) and wait for the recorded ACK, then delete (holder: unknown)"
	client := &fakeLifecycleClient{deleteErr: lifecycleclient.WithReason(status.New(codes.FailedPrecondition, refusal), lifecycleclient.ReasonHolderNotReleased).Err()}
	s := NewControllerServerWithProvisioner(&stubLookup{}, NewControlLifecycleProvisioner(client))
	del := func() *status.Status {
		t.Helper()
		_, err := s.DeleteVolume(context.Background(), &csipb.DeleteVolumeRequest{VolumeId: "pvc-a"})
		return status.Convert(err)
	}

	st := del()
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("code=%v (%v), want FailedPrecondition: a served volume's delete is pending, not an internal fault", st.Code(), st.Message())
	}
	for _, want := range []string{"delete pending: blockmaster keeps the volume", "has not released it", "the PV stays", "only as long as its generated pod", "holder: unknown"} {
		if !strings.Contains(st.Message(), want) {
			t.Fatalf("message %q lacks %q", st.Message(), want)
		}
	}
	if client.deleteReq.GetVolumeId() != "pvc-a" {
		t.Fatalf("delete sent %+v", client.deleteReq)
	}

	// The same words without the typed reason claim nothing about a holder.
	client.deleteErr = status.Error(codes.FailedPrecondition, refusal)
	if st := del(); st.Code() != codes.FailedPrecondition || st.Message() != "delete pending: blockmaster keeps the volume: "+refusal {
		t.Fatalf("an untyped refusal: %v %q", st.Code(), st.Message())
	}

	// Another state refusal keeps the neutral prefix and its own reason.
	client.deleteErr = status.Error(codes.FailedPrecondition, "lifecycle store is not configured")
	if st := del(); st.Code() != codes.FailedPrecondition || st.Message() != "delete pending: blockmaster keeps the volume: lifecycle store is not configured" {
		t.Fatalf("a non-holder state refusal: %v %q", st.Code(), st.Message())
	}

	client.deleteErr = status.Error(codes.Unavailable, "connection refused")
	if st := del(); st.Code() != codes.Internal {
		t.Fatalf("a transport failure: %v, want Internal (unchanged)", st.Code())
	}
}
