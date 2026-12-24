package csi

import (
	"context"
	"path/filepath"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func rawBlockCapability() *csipb.VolumeCapability {
	return &csipb.VolumeCapability{
		AccessType: &csipb.VolumeCapability_Block{Block: &csipb.VolumeCapability_BlockVolume{}},
		AccessMode: testVolumeCapability().GetAccessMode(),
	}
}

func TestControllerCreateVolume_RefusesRawBlock(t *testing.T) {
	provisioner := &stubProvisioner{}
	s := NewControllerServerWithProvisioner(&stubLookup{}, provisioner)
	_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name:               "v1",
		CapacityRange:      &csipb.CapacityRange{RequiredBytes: 1 << 30},
		VolumeCapabilities: []*csipb.VolumeCapability{rawBlockCapability()},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err=%v want InvalidArgument", err)
	}
	if len(provisioner.calls) != 0 {
		t.Fatalf("provisioner calls=%v want none", provisioner.calls)
	}
}

func TestNodeStage_RefusesRawBlockBeforeAttaching(t *testing.T) {
	mi, mm := newMockISCSIUtil(), newMockMountUtil()
	ns := newTestNodeWithLookup(mi, mm, &stubLookup{target: PublishTarget{
		VolumeID: "v1", Protocol: ProtocolISCSI, ISCSIAddr: "127.0.0.1:3260", IQN: "iqn.2026-05.example.v3:v1",
	}})
	_, err := ns.NodeStageVolume(context.Background(), &csipb.NodeStageVolumeRequest{
		VolumeId:          "v1",
		StagingTargetPath: filepath.Join(t.TempDir(), "staging"),
		VolumeCapability:  rawBlockCapability(),
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err=%v want InvalidArgument", err)
	}
	if len(mi.calls) != 0 || len(mm.calls) != 0 {
		t.Fatalf("iscsi calls=%v mount calls=%v want none", mi.calls, mm.calls)
	}
}
