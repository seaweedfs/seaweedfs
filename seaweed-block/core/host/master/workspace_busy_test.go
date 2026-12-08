package master

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

func TestExpiredWorkspaceRegrantReportsBusyWhileWriterHeld(t *testing.T) {
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	h, conn, ctx := reviewBindingHostIn(t, upgradedStoreDir(t), func(context.Context, string) (authority.WorkspaceHead, error) {
		return authority.WorkspaceHead{}, nil
	}, func(h *Host) {
		authority.WithWorkspaceLeaseConfig(30*time.Second, func() time.Time { return time.Unix(0, now.Load()) })(h.Publisher())
	})
	reviewLegacyBind(t, h, conn, ctx, "v")
	line := waitAuthorityLine(t, h.Publisher(), "v")
	id := &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: line.ReplicaID, ServerId: "node-a", Epoch: line.Epoch}
	ws := control.NewWorkspaceServiceClient(conn)
	if _, err := ws.RenewWorkspaceLease(ctx, id); err != nil {
		t.Fatal(err)
	}
	now.Add(int64(2 * time.Minute))

	holdCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	entered := make(chan struct{})
	released := errors.New("release test writer")
	writer, release := startHeld(t, cancel, func() error {
		return h.Publisher().ReserveNeverCreatedWorkspaceDeletion(holdCtx, "unrelated", func() error {
			close(entered)
			<-holdCtx.Done()
			return released
		})
	}, 5*time.Second)
	select {
	case <-entered:
	case <-holdCtx.Done():
		t.Fatal("writer never held publisher lock")
	}
	call, stop := context.WithTimeout(ctx, time.Second)
	fact, err := ws.RenewWorkspaceLease(call, id)
	stop()
	text, detail := refusalOf(t, "busy expired re-grant", err)
	// Check numeric wire value so the control also runs before the enum is added.
	if fact != nil || text != "workspace lease: authority writer busy; retry" || detail == nil ||
		detail.GetKind() != control.WorkspaceLeaseRefusal_Kind(6) || detail.GetRetryAfterNs() != int64(200*time.Millisecond) {
		t.Fatalf("busy refusal: lease=%v message=%q detail=%v", fact, text, detail)
	}
	value := detail.GetKind().Descriptor().Values().ByNumber(6)
	if value == nil || value.Name() != "BUSY" {
		t.Fatalf("current descriptor must name kind 6 BUSY, got %v", value)
	}
	old := oldLeaseRefusalDescriptor(t)
	raw := status.Convert(err).Proto().GetDetails()
	if len(raw) != 1 || raw[0].GetTypeUrl() != "type.googleapis.com/seaweedfs.block.control.WorkspaceLeaseRefusal" {
		t.Fatalf("unexpected status detail: %v", raw)
	}
	decoded := dynamicpb.NewMessage(old)
	if err := proto.Unmarshal(raw[0].GetValue(), decoded); err != nil {
		t.Fatalf("old descriptor cannot decode BUSY: %v", err)
	}
	kind := old.Fields().ByName("kind")
	if n := decoded.Get(kind).Enum(); n != 6 || kind.Enum().Values().ByNumber(n) != nil {
		t.Fatalf("old holder should receive an unknown non-final enum value, got %d", n)
	}

	release()
	if err := within(t, writer, 5*time.Second, "writer release"); !errors.Is(err, released) {
		t.Fatalf("writer: %v", err)
	}
	grant, err := ws.RenewWorkspaceLease(ctx, id)
	if err != nil || grant.GetEpoch() != id.GetEpoch() || grant.GetValidForNs() <= 0 {
		t.Fatalf("same holder did not re-grant after release: grant=%v err=%v", grant, err)
	}
}

func oldLeaseRefusalDescriptor(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	file := protodesc.ToFileDescriptorProto(control.File_workspace_proto)
	for _, message := range file.MessageType {
		if message.GetName() != "WorkspaceLeaseRefusal" {
			continue
		}
		for _, enum := range message.EnumType {
			if enum.GetName() != "Kind" {
				continue
			}
			for i, value := range enum.Value {
				if value.GetNumber() == 6 {
					enum.Value = append(enum.Value[:i], enum.Value[i+1:]...)
					break
				}
			}
		}
	}
	legacy, err := protodesc.NewFile(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	return legacy.Messages().ByName("WorkspaceLeaseRefusal")
}
