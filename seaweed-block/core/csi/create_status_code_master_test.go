package csi_test

import (
	"context"
	"errors"
	"net"
	"runtime"
	"strconv"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/seaweedfs/seaweed-block/core/csi"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// A running blockmaster's own errors reach the CSI caller over gRPC with their
// codes: Unavailable while the volume's store is not ready (the caller retries,
// and the retry finishes the create), AlreadyExists for another size (final).
func TestControllerCreateVolume_BlockmasterErrorKeepsItsCode(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("blockmaster's lifecycle store needs a directory sync, which Windows refuses")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	storeCalls := 0 // blockmaster calls the writer under its create lock
	h, err := master.New(master.Config{
		Listen:               net.JoinHostPort("127.0.0.1", strconv.Itoa(weedtest.PickPair(t, map[int]bool{}, "blockmaster"))),
		AuthorityStoreDir:    t.TempDir(),
		LifecycleStoreDir:    t.TempDir(),
		LifecycleProductLoop: true,
		LayoutCreateVolume: func(context.Context, lifecycle.VolumeSpec) error {
			storeCalls++
			if storeCalls == 1 {
				return errors.New("filer unavailable")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := h.Close(closeCtx); err != nil {
			t.Errorf("close blockmaster: %v", err)
		}
	}()
	conn, err := grpc.NewClient(h.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	s := csi.NewControllerServerWithProvisioner(nil, csi.NewControlLifecycleProvisioner(control.NewLifecycleServiceClient(conn)))
	create := func(size int64) (*csipb.CreateVolumeResponse, error) {
		return s.CreateVolume(ctx, &csipb.CreateVolumeRequest{
			Name:          "pvc-a",
			CapacityRange: &csipb.CapacityRange{RequiredBytes: size},
			VolumeCapabilities: []*csipb.VolumeCapability{{
				AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{}},
				AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
			}},
		})
	}

	if _, err := create(1 << 30); status.Code(err) != codes.Unavailable {
		t.Errorf("store not ready: got %v, want Unavailable", err)
	}
	// The error does not come from the connection: blockmaster has recorded the volume.
	if rec, ok := h.Lifecycle().Volumes.GetVolume("pvc-a"); !ok || rec.StoreReady {
		t.Fatalf("record after the failed create: %+v, found %v; want one that is not store-ready", rec, ok)
	}
	resp, err := create(1 << 30)
	if err != nil || resp.GetVolume().GetVolumeId() != "pvc-a" || storeCalls != 2 {
		t.Fatalf("retry: %v, %v after %d store calls; want pvc-a after 2", resp, err, storeCalls)
	}
	if _, err := create(2 << 30); status.Code(err) != codes.AlreadyExists {
		t.Errorf("another size: got %v, want AlreadyExists", err)
	}
}
