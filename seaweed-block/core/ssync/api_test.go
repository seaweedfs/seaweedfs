package ssync_test

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/ssync"
	"github.com/seaweedfs/seaweed-block/internal/testutil/ssyncfake"
)

// C-SSYNC r1, CS-C w_cs_lost_reply_after_restart and CS-B m_cs_timeout_fail.
func TestSsyncOutcomeCanBeQueriedAfterLostReply(t *testing.T) {
	request := ssync.Request{
		VolumeIncarnation: "volume-a",
		ID:                ssync.RequestID{AttachmentGeneration: 4, Sequence: 17},
		Parameters:        "request-parameters",
	}
	recorded := ssync.Success{Frontier: 31, HeadGeneration: 8}
	submissions := 0
	var client ssync.Client = ssyncfake.Client{
		SubmitFunc: func(_ context.Context, got ssync.Request) (ssync.Outcome, error) {
			submissions++
			if got != request {
				t.Fatalf("submitted %+v, want %+v", got, request)
			}
			return nil, context.DeadlineExceeded
		},
		LookupFunc: func(_ context.Context, got ssync.Request) (ssync.Outcome, error) {
			if got != request {
				t.Fatalf("looked up %+v, want %+v", got, request)
			}
			return recorded, nil
		},
	}

	outcome, err := client.Submit(context.Background(), request)
	if outcome != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unobserved reply became an outcome: %v, %v", outcome, err)
	}
	outcome, err = client.Lookup(context.Background(), request)
	if err != nil || outcome != recorded || submissions != 1 {
		t.Fatalf("lookup = %v, %v; submissions = %d", outcome, err, submissions)
	}
}
