package main

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestVolumeDeleteAdmissionRetryAnswer(t *testing.T) {
	lease := finalLeaseBarrierErr(status.Error(codes.FailedPrecondition, "workspace delete: live until 2026-12-03T13:00:00Z: lease expiry plus clock-skew margin has not elapsed"))
	for _, tc := range []struct {
		name  string
		err   error
		exit  int
		code  string
		retry bool
	}{
		{"Reserve live-holder horizon", authorityErr(status.Error(codes.FailedPrecondition, "workspace delete: live until 2026-12-03T13:00:00Z: lease expiry plus clock-skew margin has not elapsed")), 1, "not_admitted", false},
		{"HEAD boundary horizon", fmt.Errorf("%w: %w", layout.ErrHolderActive, lease), 75, "not_admitted", true},
		{"invalid admission", authorityErr(status.Error(codes.InvalidArgument, "invalid token")), 1, "not_admitted", false},
		{"dependents", layout.ErrHasDependents, 1, "snapshot_has_dependents", false},
		{"remote unknown", authorityErr(status.Error(codes.Unavailable, "connection refused")), 75, "remote_unavailable", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diag bytes.Buffer
			exit := chunkResult("volume-delete", nil, tc.err, &out, &diag)
			answer := chunkErrorOut(t, out.String())
			if exit != tc.exit || answer.Code != tc.code || answer.Retryable != tc.retry {
				t.Fatalf("exit=%d answer=%+v; want exit=%d code=%s retry=%v", exit, answer, tc.exit, tc.code, tc.retry)
			}
		})
	}
}
