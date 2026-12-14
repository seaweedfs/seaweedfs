package master

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/geometry"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// sizeLevelMaster starts a master on a new cluster (format level 1) or on an
// upgraded, not finalized store (level 0), with the create path wired.
func sizeLevelMaster(t *testing.T, level0 bool) (*Host, *grpc.ClientConn) {
	t.Helper()
	dir := t.TempDir()
	if level0 {
		dir = upgradedStoreDir(t)
	}
	m, err := New(Config{Listen: "127.0.0.1:0", AuthorityStoreDir: dir, LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, LifecycleProductLoop: true, LayoutCreateVolume: testLayoutCreateVolume,
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }})
	if err != nil {
		t.Fatal(err)
	}
	m.Start()
	t.Cleanup(func() { closeTestMaster(t, m) })
	want := uint32(1)
	if level0 {
		want = 0
	}
	if m.formatLevel() != want {
		t.Fatalf("setup: format level %d, want %d", m.formatLevel(), want)
	}
	conn, err := grpc.NewClient(m.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return m, conn
}

// The size cap follows the cluster's format level on the create path. At
// level 0 a CreateVolume above 256 GiB is refused, FailedPrecondition typed
// SIZE_REQUIRES_FORMAT_LEVEL_1 naming the finalize, with no record, so a
// binding for that id to a registered node is refused for the missing
// record; 256 GiB is created and binds to the same node. At level 1 (a new
// cluster) a volume above 256 GiB is created.
func TestCreateAboveTheLegacyBoundFollowsTheFormatLevel(t *testing.T) {
	const big = uint64(512) << 30
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	t.Run("level 0", func(t *testing.T) {
		m, conn := sizeLevelMaster(t, true)
		lc := control.NewLifecycleServiceClient(conn)
		_, err := lc.CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "big", SizeBytes: big, ReplicationFactor: 1})
		if status.Code(err) != codes.FailedPrecondition || reasonOf(err) != lifecycleclient.ReasonSizeRequiresFormatLevel1 || !strings.Contains(status.Convert(err).Message(), "finalize-format") {
			t.Fatalf("CreateVolume of 512 GiB at level 0: %v (reason %q), want FailedPrecondition %s naming finalize-format", err, reasonOf(err), lifecycleclient.ReasonSizeRequiresFormatLevel1)
		}
		if _, ok := m.Lifecycle().Volumes.GetVolume("big"); ok {
			t.Fatal("the refused create left a volume record")
		}
		if _, err := lc.CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "legacy-max", SizeBytes: geometry.MaxLegacyFormatVolumeBytes, ReplicationFactor: 1}); err != nil {
			t.Fatalf("CreateVolume of 256 GiB at level 0: %v, want created", err)
		}
		if _, err := m.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-a", DataAddr: "127.0.0.1:10000", CtrlAddr: "127.0.0.1:10001"}); err != nil {
			t.Fatal(err)
		}
		ws := control.NewWorkspaceServiceClient(conn)
		_, err = ws.RegisterWorkspaceBinding(ctx, &control.WorkspaceBinding{VolumeId: "big", ServerId: "node-a", DataAddr: "127.0.0.1:10000", CtrlAddr: "127.0.0.1:10001"})
		if status.Code(err) != codes.FailedPrecondition || !strings.Contains(status.Convert(err).Message(), "requires an existing RF1 volume") {
			t.Fatalf("a binding for the refused volume on registered node-a: %v, want refused for the missing record", err)
		}
		if _, err := ws.RegisterWorkspaceBinding(ctx, &control.WorkspaceBinding{VolumeId: "legacy-max", ServerId: "node-a", DataAddr: "127.0.0.1:10000", CtrlAddr: "127.0.0.1:10001"}); err != nil {
			t.Fatalf("a binding for the admitted 256 GiB volume on node-a: %v, want bound", err)
		}
	})
	t.Run("level 1", func(t *testing.T) {
		m, conn := sizeLevelMaster(t, false)
		if _, err := control.NewLifecycleServiceClient(conn).CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "big", SizeBytes: big, ReplicationFactor: 1}); err != nil {
			t.Fatalf("CreateVolume of 512 GiB at level 1: %v, want created", err)
		}
		if _, ok := m.Lifecycle().Volumes.GetVolume("big"); !ok {
			t.Fatal("the created volume has no record")
		}
	})
}

// The cluster-spec import (blockmaster's start) is admitted at the same
// guard: at level 0 a volume above 256 GiB is refused typed with no record;
// at level 1 it is imported.
func TestClusterSpecImportAboveTheLegacyBoundFollowsTheFormatLevel(t *testing.T) {
	spec := lifecycle.VolumeSpec{VolumeID: "big", SizeBytes: uint64(512) << 30, ReplicationFactor: 1}
	m0, _ := sizeLevelMaster(t, true)
	if _, err := m0.ImportLifecycleVolume(spec); !errors.Is(err, geometry.ErrSizeRequiresFormatLevel1) {
		t.Fatalf("the import of 512 GiB at level 0: %v, want %v", err, geometry.ErrSizeRequiresFormatLevel1)
	}
	if _, ok := m0.Lifecycle().Volumes.GetVolume("big"); ok {
		t.Fatal("the refused import left a volume record")
	}
	m1, _ := sizeLevelMaster(t, false)
	if imported, err := m1.ImportLifecycleVolume(spec); err != nil || !imported {
		t.Fatalf("the import of 512 GiB at level 1: imported %v, %v; want imported", imported, err)
	}
}
