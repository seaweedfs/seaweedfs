package master

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Configuration changes do not invalidate recorded intent. An identical
// placement still follows the publisher's existing rule: success before a line,
// "already assigned; use move" after one. This must survive a real restart.
func TestRecordedDynamicIntentRetriesAfterRestartWithTheLoopOff(t *testing.T) {
	for _, issued := range []bool{false, true} {
		name := "placement-only"
		if issued {
			name = "authority-issued"
		}
		t.Run(name, func(t *testing.T) {
			cfg := Config{Listen: "127.0.0.1:0", AuthorityStoreDir: upgradedStoreDir(t) /* level 0: placement before any heartbeat */, LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, LifecycleProductLoop: true, LayoutCreateVolume: testLayoutCreateVolume,
				WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }}
			start := func() (*Host, *grpc.ClientConn) {
				t.Helper()
				h, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				h.Start()
				conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err != nil {
					closeTestMaster(t, h)
					t.Fatal(err)
				}
				return h, conn
			}
			h, conn := start()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			create := &control.CreateVolumeRequest{VolumeId: "dynamic", SizeBytes: 1 << 20, ReplicationFactor: 1}
			created, err := control.NewLifecycleServiceClient(conn).CreateVolume(ctx, create)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-a", DataAddr: "127.0.0.1:9200", CtrlAddr: "127.0.0.1:9100"}); err != nil {
				t.Fatal(err)
			}
			ws := control.NewWorkspaceServiceClient(conn)
			binding := &control.WorkspaceBinding{VolumeId: "dynamic", ServerId: "node-a", DataAddr: "127.0.0.1:19200", CtrlAddr: "127.0.0.1:19100"}
			if _, err := ws.RegisterWorkspaceBinding(ctx, binding); err != nil {
				t.Fatal(err)
			}
			place := &control.WorkspacePlacement{VolumeId: "dynamic", ServerId: "node-a", ReplicaId: "r1"}
			if _, err := ws.PlaceWorkspace(ctx, place); err != nil {
				t.Fatal(err)
			}
			if issued {
				if _, err := control.NewObservationServiceClient(conn).ReportHeartbeat(ctx, &control.HeartbeatReport{ReadsLevel: 1, ServerId: "node-a", SentAt: timestamppb.Now(), Reachable: true, Eligible: true,
					Slots: []*control.HeartbeatSlot{{VolumeId: "dynamic", ReplicaId: "r1", DataAddr: binding.DataAddr, CtrlAddr: binding.CtrlAddr, Incarnation: "process-a"}}}); err != nil {
					t.Fatal(err)
				}
				if _, err := h.RunLifecycleProductTick(); err != nil {
					t.Fatal(err)
				}
				waitAuthorityLine(t, h.Publisher(), "dynamic")
			}
			_, before := ws.PlaceWorkspace(ctx, place)
			_ = conn.Close()
			closeTestMaster(t, h)
			cfg.LifecycleProductLoop = false
			h, conn = start()
			defer closeTestMaster(t, h)
			defer conn.Close()
			lc := control.NewLifecycleServiceClient(conn)
			ws = control.NewWorkspaceServiceClient(conn)
			t.Run("identical-create", func(t *testing.T) {
				got, err := lc.CreateVolume(ctx, create)
				if err != nil || !proto.Equal(got, created) {
					t.Fatalf("recorded create changed after restart: got %v, %v; want %v", got, err, created)
				}
			})
			t.Run("identical-placement", func(t *testing.T) {
				_, err := ws.PlaceWorkspace(ctx, place)
				if status.Code(err) != status.Code(before) || status.Convert(err).Message() != status.Convert(before).Message() {
					t.Fatalf("recorded placement changed after restart: got %v; before %v", err, before)
				}
			})
			t.Run("changed-create", func(t *testing.T) {
				changed := proto.Clone(create).(*control.CreateVolumeRequest)
				changed.SizeBytes *= 2
				if _, err := lc.CreateVolume(ctx, changed); status.Code(err) != codes.AlreadyExists {
					t.Fatalf("changed geometry lost its existing conflict: %v", err)
				}
			})
			t.Run("changed-placement", func(t *testing.T) {
				changed := proto.Clone(place).(*control.WorkspacePlacement)
				changed.ReplicaId = "r2"
				_, err := ws.PlaceWorkspace(ctx, changed)
				want := "existing intent differs"
				if issued {
					want = "volume already assigned; use move"
				}
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("changed placement lost its existing refusal %q: %v", want, err)
				}
			})
			t.Run("new-name", func(t *testing.T) {
				fresh := proto.Clone(create).(*control.CreateVolumeRequest)
				fresh.VolumeId = "new-name"
				_, err := lc.CreateVolume(ctx, fresh)
				assertNoAssignmentProducer(t, err)
				if _, ok := h.Lifecycle().Volumes.GetVolume("new-name"); ok {
					t.Fatal("refused new name left a record")
				}
			})
			got, err := lc.GetVolume(ctx, &control.GetLifecycleVolumeRequest{VolumeId: "dynamic"})
			if err != nil || !proto.Equal(got, created) {
				t.Fatalf("retries changed the recorded volume: %v %v", got, err)
			}
		})
	}
}

// A dynamic volume has no assignment producer with the loop off.
// The first door must refuse before creating its record or remote store; the
// second door must also refuse a record left by an older master/configuration.
func TestCreateVolumeRequiresAnAssignmentProducerBeforeAnyWrite(t *testing.T) {
	for _, tc := range assignmentProducerCases() {
		t.Run(tc.name, func(t *testing.T) {
			var creates atomic.Int32
			h, conn := assignmentProducerMaster(t, tc.loop, tc.static, func(ctx context.Context, spec lifecycle.VolumeSpec) error {
				creates.Add(1)
				return testLayoutCreateVolume(ctx, spec)
			})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			v, err := control.NewLifecycleServiceClient(conn).CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "new-volume", SizeBytes: 1 << 20, ReplicationFactor: 1})
			if tc.allowed {
				if err != nil || !v.GetStoreReady() {
					t.Fatalf("supported create: %v %v", v, err)
				}
				return
			}
			assertNoAssignmentProducer(t, err)
			if _, ok := h.Lifecycle().Volumes.GetVolume("new-volume"); ok || creates.Load() != 0 {
				t.Fatal("refused create wrote a record or remote store")
			}
		})
	}
}

func TestPlaceWorkspaceRequiresAnAssignmentProducerBeforePlacement(t *testing.T) {
	for _, tc := range assignmentProducerCases() {
		t.Run(tc.name, func(t *testing.T) {
			h, conn := assignmentProducerMaster(t, tc.loop, tc.static, testLayoutCreateVolume)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			// A ready record may predate this master starting with its loop off.
			// Seed that existing state without going through the first door under test.
			h.workspaceMu.Lock()
			_, seedErr := h.createLifecycleVolume(ctx, lifecycle.VolumeSpec{VolumeID: "new-volume", SizeBytes: 1 << 20, ReplicationFactor: 1})
			h.workspaceMu.Unlock()
			if seedErr != nil {
				t.Fatal(seedErr)
			}
			if _, err := h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-a", DataAddr: "127.0.0.1:9200", CtrlAddr: "127.0.0.1:9100"}); err != nil {
				t.Fatal(err)
			}
			ws := control.NewWorkspaceServiceClient(conn)
			if _, err := ws.RegisterWorkspaceBinding(ctx, &control.WorkspaceBinding{VolumeId: "new-volume", ServerId: "node-a", DataAddr: "127.0.0.1:19200", CtrlAddr: "127.0.0.1:19100"}); err != nil {
				t.Fatal(err)
			}
			_, err := ws.PlaceWorkspace(ctx, &control.WorkspacePlacement{VolumeId: "new-volume", ServerId: "node-a", ReplicaId: "r1"})
			if tc.allowed {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			assertNoAssignmentProducer(t, err)
			if _, ok := h.Lifecycle().Placements.GetPlacement("new-volume"); ok {
				t.Fatal("refused placement wrote intent")
			}
			if _, ok := h.Publisher().VolumeAuthorityLine("new-volume"); ok {
				t.Fatal("refused placement minted authority")
			}
		})
	}
}

func assignmentProducerCases() []struct {
	name    string
	loop    bool
	static  string
	allowed bool
} {
	return []struct {
		name    string
		loop    bool
		static  string
		allowed bool
	}{
		{"dynamic-loop-off", false, "", false},
		{"unrelated-static-loop-off", false, "another-volume", false},
		{"dynamic-loop-on", true, "", true},
		{"static-loop-off", false, "new-volume", true},
	}
}

func assignmentProducerMaster(t *testing.T, loop bool, static string, create func(context.Context, lifecycle.VolumeSpec) error) (*Host, *grpc.ClientConn) {
	t.Helper()
	cfg := Config{Listen: "127.0.0.1:0", AuthorityStoreDir: upgradedStoreDir(t) /* level 0: placement before any heartbeat */, LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, LifecycleProductLoop: loop, LayoutCreateVolume: create,
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }}
	if static != "" {
		cfg.Topology = authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: static, Slots: []authority.ExpectedSlot{{ReplicaID: "r1", ServerID: "node-a"}}}}}
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() { closeTestMaster(t, h) })
	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return h, conn
}

func assertNoAssignmentProducer(t *testing.T, err error) {
	t.Helper()
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "--lifecycle-product-loop-interval") {
		t.Fatalf("missing typed loop-off refusal and cure: %v", err)
	}
}
