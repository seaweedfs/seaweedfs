package volume

import (
	"context"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMixedVersionWorkspaceBusyRemainsRetryable(t *testing.T) {
	plain := status.New(codes.FailedPrecondition, "workspace lease: authority writer busy; retry")
	typed, err := plain.WithDetails(&control.WorkspaceLeaseRefusal{Kind: control.WorkspaceLeaseRefusal_Kind(6), RetryAfterNs: int64(200 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		reply *status.Status
	}{
		{"legacy detail-free refusal", plain},
		{"typed BUSY refusal", typed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Both cases use this checkout's binding and explicitly drive a second
			// Refresh. The master wire control separately decodes kind 6 with
			// the legacy descriptor.
			response := status.FromProto(tc.reply.Proto()).Err()
			wait := newMasterWait(time.Now, nil)
			calls := 0
			g, err := NewWorkspaceLeaseGuard(workspaceTestView{}, workspaceTestClient{renew: func() (*control.WorkspaceLeaseFact, error) {
				calls++
				if calls == 1 {
					return nil, response
				}
				return &control.WorkspaceLeaseFact{VolumeId: "v", ReplicaId: "r", Epoch: 1, ValidForNs: int64(time.Second)}, nil
			}}, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r", Epoch: 1},
				func(context.Context) (uint64, error) { t.Error("BUSY drained the holder"); return 0, nil }, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			g.observe = wait.renewal
			if err := g.Refresh(context.Background()); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("first renewal = %v", err)
			}
			if g.Projection().Healthy || g.FenceCause() != "" || !wait.barrier.IsZero() || wait.final != "" {
				t.Fatalf("busy caused serving, fencing, a barrier or a final decision")
			}
			if err := g.Refresh(context.Background()); err != nil || !g.Projection().Healthy || calls != 2 {
				t.Fatalf("retry did not admit the valid grant: calls=%d err=%v", calls, err)
			}
		})
	}
}
