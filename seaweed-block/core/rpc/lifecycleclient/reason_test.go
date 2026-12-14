package lifecycleclient

import (
	"fmt"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A reason attached by WithReason reads back through Reason, also from a
// wrapped error; a status without one, another domain's ErrorInfo and a
// non-gRPC error read as "".
func TestReasonRoundTrip(t *testing.T) {
	err := WithReason(status.New(codes.FailedPrecondition, "refused"), ReasonRestoreSourceNotOwn).Err()
	if got := Reason(err); got != ReasonRestoreSourceNotOwn {
		t.Fatalf("Reason = %q", got)
	}
	if got := Reason(fmt.Errorf("resolve: %w", err)); got != ReasonRestoreSourceNotOwn {
		t.Fatalf("wrapped: Reason = %q", got)
	}
	other, _ := status.New(codes.FailedPrecondition, "x").WithDetails(&errdetails.ErrorInfo{Reason: ReasonRestoreSourceNotOwn, Domain: "elsewhere"})
	for name, e := range map[string]error{"no detail": status.Error(codes.FailedPrecondition, "x"), "other domain": other.Err(), "plain": fmt.Errorf("x")} {
		if got := Reason(e); got != "" {
			t.Fatalf("%s: Reason = %q; want none", name, got)
		}
	}
}
