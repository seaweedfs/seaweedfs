package answer_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPresentationFailsClosedForUnknownContract(t *testing.T) {
	err := answer.Present(errors.New("opaque failure"), answer.Contract("unlisted"))
	if !strings.Contains(err.Error(), "unsupported_error_code:") || !strings.Contains(err.Error(), "do not start another operation") {
		t.Fatalf("missing conservative policy: %v", err)
	}
}

func TestPresentationPreservesProtocolErrorChain(t *testing.T) {
	rpc := status.Error(codes.FailedPrecondition, "server precondition")
	shown := answer.Present(answer.Record(answer.PossiblyAdmitted, rpc), answer.Ops)
	if status.Code(shown) != codes.FailedPrecondition || !strings.Contains(shown.Error(), "server precondition") {
		t.Fatalf("lost status: %v", shown)
	}
	plain := errors.New("HTTP response failure")
	shown = answer.Present(answer.HTTPStatusFailure(503, plain), answer.Ops)
	if !errors.Is(shown, plain) {
		t.Fatalf("lost HTTP cause: %v", shown)
	}
	if _, ok := status.FromError(shown); ok {
		t.Fatalf("manufactured gRPC status: %v", shown)
	}
}

func TestUnlistedHTTPStatusFailsPolicyCheck(t *testing.T) {
	if _, err := answer.PolicyOf(answer.HTTPStatusFailure(599, errors.New("unlisted HTTP status"))); err == nil {
		t.Fatal("unlisted HTTP status passed the registry")
	}
}
