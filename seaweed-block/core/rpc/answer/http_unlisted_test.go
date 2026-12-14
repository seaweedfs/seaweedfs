package answer_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

func TestUnlistedHTTPStatusPreservesUnknownOutcome(t *testing.T) {
	for _, code := range []int{408, 418, 421, 423, 431, 499, 505, 520, 524, 599} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			cause := errors.New("proxy returned an HTML error after the POST")
			err := answer.HTTPStatusFailure(code, cause)
			if answer.DefiniteAnswer(err) || !errors.Is(err, cause) {
				t.Fatalf("definite=%v cause preserved=%v", answer.DefiniteAnswer(err), errors.Is(err, cause))
			}
			for _, contract := range []answer.Contract{answer.Chunk, answer.Workspace, answer.Cluster, answer.Restore, answer.Failover, answer.VolumeJob, answer.VolumeStop, answer.VolumePlacement, answer.Shell, answer.Ops} {
				p, check := answer.PolicyOf(err, contract)
				if check != nil || p.Code != "outcome_unknown" || !p.Retryable || p.Retry != answer.Recover || p.Exit != 3 {
					t.Fatalf("contract=%s policy=%+v check=%v", contract, p, check)
				}
			}
			for _, row := range []struct {
				contract answer.Contract
				exit     int
				retry    answer.RetryRule
			}{
				{answer.ChunkVerify, 1, answer.Resend},
				{answer.VolumeCreate, 75, answer.Recover},
				{answer.VolumeResolve, 75, answer.Recover},
			} {
				p, check := answer.PolicyOf(err, row.contract)
				if check != nil || p.Code != "outcome_unknown" || !p.Retryable || p.Retry != row.retry || p.Exit != row.exit {
					t.Fatalf("legacy contract=%s policy=%+v check=%v", row.contract, p, check)
				}
			}
		})
	}
}
