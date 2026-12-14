package master

import (
	"context"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"sync/atomic"
	"testing"
	"time"
)

func TestRevokingRenewalRPCIsFinalOnlyWhenAckIsRecorded(t *testing.T) {
	for _, recorded := range []bool{false, true} {
		var nowNS atomic.Int64
		nowNS.Store(time.Now().UnixNano())
		h, conn, ctx := reviewBindingHostBeforeStart(t, func(context.Context, string) (authority.WorkspaceHead, error) {
			return authority.WorkspaceHead{Epoch: 1, Holder: "node-a/r1", RemoteLSN: 42, Detached: true}, nil
		}, func(h *Host) {
			authority.WithWorkspaceLeaseConfig(30*time.Second, func() time.Time { return time.Unix(0, nowNS.Load()) })(h.Publisher())
		})
		reviewLegacyBind(t, h, conn, ctx, "v")
		ws := control.NewWorkspaceServiceClient(conn)
		id := &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", Epoch: 1, ServerId: "node-a"}
		if _, e := ws.RenewWorkspaceLease(ctx, id); e != nil {
			t.Fatal(e)
		}
		if _, e := ws.RevokeWorkspace(ctx, id); e != nil {
			t.Fatal(e)
		}
		if recorded {
			if _, e := ws.AckWorkspaceRevoked(ctx, &control.WorkspaceRevocationAck{Identity: id, HeadGen: 7}); e != nil {
				t.Fatal(e)
			}
		}
		reply, e := ws.RenewWorkspaceLease(ctx, id)
		if !recorded {
			if e != nil || !reply.GetRevoking() || reply.GetValidForNs() <= 0 {
				t.Fatalf("unrecorded revocation did not keep its drain/retry answer: %+v %v", reply, e)
			}
			continue
		}
		_, kind := refusalOf(t, "recorded revocation", e)
		if kind == nil || kind.GetKind() != control.WorkspaceLeaseRefusal_FINAL {
			t.Fatalf("recorded ACK lacks FINAL detail: %v", e)
		}
		before := h.Publisher().WorkspaceState("v").Lease.ExpiresAtNS
		// A restart's later renewal remains terminal; it cannot raise the horizon.
		nowNS.Add(int64(time.Hour))
		_, e = ws.RenewWorkspaceLease(ctx, id)
		_, kind = refusalOf(t, "recorded revocation after deadline", e)
		if kind == nil || kind.GetKind() != control.WorkspaceLeaseRefusal_FINAL || h.Publisher().WorkspaceState("v").Lease.ExpiresAtNS != before {
			t.Fatalf("terminal renewal changed or extended: %v", e)
		}
	}
}
