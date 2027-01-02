package csi

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubLookup struct {
	target PublishTarget
	err    error
	calls  []string
}

func (s *stubLookup) LookupPublishTarget(_ context.Context, volumeID, nodeID string) (PublishTarget, error) {
	s.calls = append(s.calls, volumeID+":"+nodeID)
	if s.err != nil {
		return PublishTarget{}, s.err
	}
	return s.target, nil
}

type stubProvisioner struct {
	created VolumeSpec
	err     error
	calls   []VolumeSpec
	deletes []string
}

func (s *stubProvisioner) CreateVolume(_ context.Context, spec VolumeSpec) (VolumeSpec, error) {
	s.calls = append(s.calls, spec)
	if s.err != nil {
		return VolumeSpec{}, s.err
	}
	if s.created.VolumeID != "" {
		return s.created, nil
	}
	return spec, nil
}

func (s *stubProvisioner) DeleteVolume(_ context.Context, volumeID string) error {
	s.deletes = append(s.deletes, volumeID)
	return s.err
}

type stubMetadataResolver struct {
	uid   string
	err   error
	calls []string
}

func (s *stubMetadataResolver) ResolvePVCUID(_ context.Context, name, namespace string) (string, error) {
	s.calls = append(s.calls, namespace+"/"+name)
	return s.uid, s.err
}

type stubVolumeRegistrar struct {
	err   error
	calls []VolumeSpec
}

func (s *stubVolumeRegistrar) EnsureVolumeObject(_ context.Context, spec VolumeSpec) error {
	s.calls = append(s.calls, spec)
	return s.err
}

func TestControllerPublish_ReturnsISCSIPublishContextFromTargetFact(t *testing.T) {
	lookup := &stubLookup{target: PublishTarget{
		VolumeID:  "v1",
		ReplicaID: "r1",
		Protocol:  ProtocolISCSI,
		ISCSIAddr: "127.0.0.1:3260",
		IQN:       "iqn.2026-05.example.v3:v1",
	}}
	s := NewControllerServer(lookup)

	resp, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "v1",
		NodeId:           "node-a",
		VolumeCapability: testVolumeCapability(),
	})
	if err != nil {
		t.Fatalf("ControllerPublishVolume: %v", err)
	}
	if got := resp.GetPublishContext()["iscsiAddr"]; got != "127.0.0.1:3260" {
		t.Fatalf("iscsiAddr=%q", got)
	}
	if got := resp.GetPublishContext()["iqn"]; got != "iqn.2026-05.example.v3:v1" {
		t.Fatalf("iqn=%q", got)
	}
	if len(lookup.calls) != 1 || lookup.calls[0] != "v1:node-a" {
		t.Fatalf("lookup calls=%v", lookup.calls)
	}
}

func TestControllerPublish_DoesNotExposeCHAPSecretsInPublishContext(t *testing.T) {
	lookup := &stubLookup{target: PublishTarget{
		VolumeID:  "v1",
		ReplicaID: "r1",
		Protocol:  ProtocolISCSI,
		ISCSIAddr: "127.0.0.1:3260",
		IQN:       "iqn.2026-05.example.v3:v1",
	}}
	s := NewControllerServer(lookup)

	resp, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId: "v1",
		NodeId:   "node-a",
		Secrets: map[string]string{
			"chapUsername": "user1",
			"chapSecret":   "secret1",
		},
		VolumeCapability: testVolumeCapability(),
	})
	if err != nil {
		t.Fatalf("ControllerPublishVolume: %v", err)
	}
	if _, ok := resp.GetPublishContext()["chapUsername"]; ok {
		t.Fatalf("chapUsername leaked in publish_context: %+v", resp.GetPublishContext())
	}
	if _, ok := resp.GetPublishContext()["chapSecret"]; ok {
		t.Fatalf("chapSecret leaked in publish_context: %+v", resp.GetPublishContext())
	}
}

func TestControllerPublish_DoesNotExposeAuthorityGenerationInPublishContext(t *testing.T) {
	lookup := &stubLookup{target: PublishTarget{
		VolumeID:        "v1",
		ReplicaID:       "r2",
		Epoch:           2,
		EndpointVersion: 4,
		Protocol:        ProtocolISCSI,
		ISCSIAddr:       "127.0.0.2:3260",
		IQN:             "iqn.2026-05.example.v3:v1-r2",
	}}
	s := NewControllerServer(lookup)

	resp, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "v1",
		NodeId:           "node-a",
		VolumeCapability: testVolumeCapability(),
	})
	if err != nil {
		t.Fatalf("ControllerPublishVolume: %v", err)
	}
	for _, key := range []string{"epoch", "endpointVersion", "replicaID", "primary", "ready", "healthy"} {
		if _, ok := resp.GetPublishContext()[key]; ok {
			t.Fatalf("authority field %q leaked in publish_context: %+v", key, resp.GetPublishContext())
		}
	}
}

func TestControllerPublish_CarriesStage2MultipathRequestFromVolumeContext(t *testing.T) {
	lookup := &stubLookup{target: PublishTarget{
		VolumeID:  "v1",
		ReplicaID: "r1",
		Protocol:  ProtocolNVMe,
		NVMeAddr:  "127.0.0.1:4420",
		NVMeAddrs: []string{"127.0.0.1:4420", "127.0.0.1:4421"},
		NQN:       "nqn.2026-05.io.seaweedfs:v1",
		NSID:      1,
		Multipath: true,
	}}
	s := NewControllerServer(lookup)

	resp, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId: "v1",
		NodeId:   "node-a",
		VolumeContext: map[string]string{
			"stage2_multipath":  "true",
			"replicationFactor": "1",
		},
		VolumeCapability: testVolumeCapability(),
	})
	if err != nil {
		t.Fatalf("ControllerPublishVolume: %v", err)
	}
	if got := resp.GetPublishContext()["stage2_multipath"]; got != "true" {
		t.Fatalf("stage2_multipath=%q context=%v", got, resp.GetPublishContext())
	}
}

func TestControllerPublish_Stage2MultipathWaitsForNVMeAddrsBeforePublishing(t *testing.T) {
	lookup := &sequenceLookup{targets: []PublishTarget{
		{
			VolumeID:  "v1",
			ReplicaID: "r1",
			Protocol:  ProtocolNVMe,
			NVMeAddr:  "127.0.0.1:4420",
			NQN:       "nqn.2026-05.io.seaweedfs:v1",
			NSID:      1,
		},
		{
			VolumeID:  "v1",
			ReplicaID: "r1",
			Protocol:  ProtocolNVMe,
			NVMeAddr:  "127.0.0.1:4420",
			NVMeAddrs: []string{"127.0.0.1:4420", "127.0.0.1:4421"},
			NQN:       "nqn.2026-05.io.seaweedfs:v1",
			NSID:      1,
			Multipath: true,
		},
	}}
	s := NewControllerServer(lookup)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := s.ControllerPublishVolume(ctx, &csipb.ControllerPublishVolumeRequest{
		VolumeId: "v1",
		NodeId:   "node-a",
		VolumeContext: map[string]string{
			"stage2_multipath":  "true",
			"replicationFactor": "1",
		},
		VolumeCapability: testVolumeCapability(),
	})
	if err != nil {
		t.Fatalf("ControllerPublishVolume: %v", err)
	}
	publish := resp.GetPublishContext()
	if publish["stage2_multipath"] != "true" {
		t.Fatalf("stage2_multipath=%q context=%v", publish["stage2_multipath"], publish)
	}
	if publish["nvmeAddrs"] != "127.0.0.1:4420,127.0.0.1:4421" {
		t.Fatalf("nvmeAddrs=%q context=%v", publish["nvmeAddrs"], publish)
	}
	if len(lookup.calls) < 2 {
		t.Fatalf("lookup calls=%v, want initial lookup plus multipath wait refresh", lookup.calls)
	}
}

func TestControllerPublish_Stage2MultipathFailsClosedWithSingleNVMeAddr(t *testing.T) {
	lookup := &stubLookup{target: PublishTarget{
		VolumeID:  "v1",
		ReplicaID: "r1",
		Protocol:  ProtocolNVMe,
		NVMeAddr:  "127.0.0.1:4420",
		NQN:       "nqn.2026-05.io.seaweedfs:v1",
		NSID:      1,
	}}
	s := NewControllerServer(lookup)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := s.ControllerPublishVolume(ctx, &csipb.ControllerPublishVolumeRequest{
		VolumeId: "v1",
		NodeId:   "node-a",
		VolumeContext: map[string]string{
			"stage2_multipath": "true",
		},
		VolumeCapability: testVolumeCapability(),
	})
	if err == nil {
		t.Fatal("expected stage2 multipath to fail closed with one NVMe path")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("code=%v want FailedPrecondition err=%v", st.Code(), err)
	}
}

func TestControllerPublish_FailsClosedWithoutVerifiedTarget(t *testing.T) {
	s := NewControllerServer(&stubLookup{err: ErrPublishTargetNotFound})
	_, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "v1",
		NodeId:           "node-a",
		VolumeCapability: testVolumeCapability(),
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.NotFound {
		t.Fatalf("code=%v want NotFound", st.Code())
	}
}

func TestControllerPublish_FailsClosedWhenTargetHasNoFrontendFact(t *testing.T) {
	s := NewControllerServer(&stubLookup{target: PublishTarget{VolumeID: "v1", ReplicaID: "r1"}})
	_, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId: "v1",
		NodeId:   "node-a",
		Secrets: map[string]string{
			"chapUsername": "user1",
			"chapSecret":   "secret1",
		},
		VolumeCapability: testVolumeCapability(),
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.FailedPrecondition {
		t.Fatalf("code=%v want FailedPrecondition", st.Code())
	}
}

func TestControllerPublish_PropagatesLookupErrorsAsInternal(t *testing.T) {
	s := NewControllerServer(&stubLookup{err: errors.New("backend down")})
	_, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "v1",
		NodeId:           "node-a",
		VolumeCapability: testVolumeCapability(),
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Internal {
		t.Fatalf("code=%v want Internal", st.Code())
	}
}

func TestControllerCapabilities_G15aDoesNotAdvertiseDynamicProvisioning(t *testing.T) {
	s := NewControllerServer(&stubLookup{})
	resp, err := s.ControllerGetCapabilities(context.Background(), &csipb.ControllerGetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("ControllerGetCapabilities: %v", err)
	}
	got := map[csipb.ControllerServiceCapability_RPC_Type]bool{}
	for _, cap := range resp.GetCapabilities() {
		if rpc := cap.GetRpc(); rpc != nil {
			got[rpc.Type] = true
		}
	}
	if !got[csipb.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME] {
		t.Fatal("missing PUBLISH_UNPUBLISH_VOLUME")
	}
	for _, forbidden := range []csipb.ControllerServiceCapability_RPC_Type{
		csipb.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csipb.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csipb.ControllerServiceCapability_RPC_EXPAND_VOLUME,
	} {
		if got[forbidden] {
			t.Fatalf("G15a must not advertise %v", forbidden)
		}
	}
}

func TestG15c_ControllerCapabilities_AdvertiseDynamicProvisioningWhenConfigured(t *testing.T) {
	s := NewControllerServerWithProvisioner(&stubLookup{}, &stubProvisioner{})
	resp, err := s.ControllerGetCapabilities(context.Background(), &csipb.ControllerGetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("ControllerGetCapabilities: %v", err)
	}
	got := map[csipb.ControllerServiceCapability_RPC_Type]bool{}
	for _, cap := range resp.GetCapabilities() {
		if rpc := cap.GetRpc(); rpc != nil {
			got[rpc.Type] = true
		}
	}
	if !got[csipb.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME] {
		t.Fatal("missing CREATE_DELETE_VOLUME")
	}
}

func TestG15c_ControllerCreateVolume_RecordsDesiredIntentOnly(t *testing.T) {
	prov := &stubProvisioner{}
	s := NewControllerServerWithProvisioner(&stubLookup{}, prov)

	resp, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name: "pvc-a",
		CapacityRange: &csipb.CapacityRange{
			RequiredBytes: 1 << 30,
		},
		Parameters: map[string]string{
			"replicationFactor":                      "2",
			"csi.storage.k8s.io/pvc/name":            "demo-pvc",
			"csi.storage.k8s.io/pvc/namespace":       "demo-ns",
			"csi.storage.k8s.io/pv/name":             "pvc-a",
			"csi.storage.k8s.io/pvc/uid":             "uid-123",
			"csi.storage.k8s.io/serviceAccount.name": "ignored",
		},
		VolumeCapabilities: []*csipb.VolumeCapability{
			testVolumeCapability(),
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if len(prov.calls) != 1 {
		t.Fatalf("provisioner calls=%d want 1", len(prov.calls))
	}
	if got := prov.calls[0]; got.VolumeID != "pvc-a" || got.SizeBytes != 1<<30 || got.ReplicationFactor != 2 {
		t.Fatalf("spec=%+v", got)
	}
	if got := prov.calls[0]; got.Protocol != ProtocolISCSI {
		t.Fatalf("protocol=%q want iscsi", got.Protocol)
	}
	if got := prov.calls[0]; got.PVCName != "demo-pvc" || got.PVCNamespace != "demo-ns" || got.PVCUID != "uid-123" || got.PVName != "pvc-a" {
		t.Fatalf("kubernetes metadata not preserved: %+v", got)
	}
	vol := resp.GetVolume()
	if vol.GetVolumeId() != "pvc-a" || vol.GetCapacityBytes() != 1<<30 {
		t.Fatalf("volume=%+v", vol)
	}
	if err := authorityContextGuard(vol.GetVolumeContext()); err != nil {
		t.Fatal(err)
	}
}

func TestControllerCreateVolume_KeepsTheProvisionerStatusCode(t *testing.T) {
	for _, c := range []struct {
		err  error
		want codes.Code
	}{
		{status.Error(codes.AlreadyExists, "exists with another spec"), codes.AlreadyExists},
		{status.Error(codes.InvalidArgument, "bad volume id"), codes.InvalidArgument},
		{status.Error(codes.FailedPrecondition, "id reserved"), codes.FailedPrecondition},
		{status.Error(codes.Unavailable, "store not ready; retry"), codes.Unavailable},
		{status.Error(codes.DeadlineExceeded, "deadline"), codes.DeadlineExceeded},
		{status.Error(codes.Unknown, "unknown"), codes.Internal},
		{errors.New("plain error"), codes.Internal},
		{ErrVolumeConflict, codes.AlreadyExists},
	} {
		s := NewControllerServerWithProvisioner(&stubLookup{}, &stubProvisioner{err: c.err})
		_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
			Name:               "pvc-a",
			CapacityRange:      &csipb.CapacityRange{RequiredBytes: 1 << 30},
			VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()},
		})
		if status.Code(err) != c.want {
			t.Errorf("provisioner error %v: got %v, want code %v", c.err, err, c.want)
		}
	}
}

func TestPhase44_ControllerCreateVolume_RegistersSwBlockVolumeObjectAfterProvisioning(t *testing.T) {
	prov := &stubProvisioner{}
	registrar := &stubVolumeRegistrar{}
	s := NewControllerServerWithProvisionerMetadataAndRegistrar(&stubLookup{}, prov, nil, registrar)

	_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name: "pvc-a",
		CapacityRange: &csipb.CapacityRange{
			RequiredBytes: 1 << 30,
		},
		Parameters: map[string]string{
			"replicationFactor":                         "1",
			"csi.storage.k8s.io/pvc/name":               "demo-pvc",
			"csi.storage.k8s.io/pvc/namespace":          "default",
			"csi.storage.k8s.io/pvc/uid":                "uid-123",
			"csi.storage.k8s.io/pv/name":                "pvc-a",
			"csi.storage.k8s.io/storageclass/name":      "sw-block-dynamic",
			"csi.storage.k8s.io/serviceAccount.name":    "ignored",
			"csi.storage.k8s.io/serviceAccount.secrets": "ignored",
		},
		VolumeCapabilities: []*csipb.VolumeCapability{
			testVolumeCapability(),
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if len(prov.calls) != 1 {
		t.Fatalf("provisioner calls=%d want 1", len(prov.calls))
	}
	if len(registrar.calls) != 1 {
		t.Fatalf("registrar calls=%d want 1", len(registrar.calls))
	}
	got := registrar.calls[0]
	if got.VolumeID != "pvc-a" || got.PVCName != "demo-pvc" || got.PVCNamespace != "default" || got.PVCUID != "uid-123" || got.StorageClass != "sw-block-dynamic" {
		t.Fatalf("registered spec=%+v", got)
	}
}

func TestPhase44_ControllerCreateVolume_FailsWhenSwBlockVolumeRegistrationFails(t *testing.T) {
	prov := &stubProvisioner{}
	registrar := &stubVolumeRegistrar{err: errors.New("api rejected object")}
	s := NewControllerServerWithProvisionerMetadataAndRegistrar(&stubLookup{}, prov, nil, registrar)

	_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name: "pvc-a",
		CapacityRange: &csipb.CapacityRange{
			RequiredBytes: 1 << 30,
		},
		Parameters: map[string]string{
			"replicationFactor":                "1",
			"csi.storage.k8s.io/pvc/name":      "demo-pvc",
			"csi.storage.k8s.io/pvc/namespace": "default",
		},
		VolumeCapabilities: []*csipb.VolumeCapability{
			testVolumeCapability(),
		},
	})
	if err == nil {
		t.Fatal("expected registration failure")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Internal || !strings.Contains(st.Message(), "ensure SwBlockVolume object") {
		t.Fatalf("error=%v", err)
	}
	if len(prov.calls) != 1 {
		t.Fatalf("provisioner should be called before registration: %d", len(prov.calls))
	}
}

func TestG15c_ControllerCreateVolume_RecordsProtocolSelection(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params map[string]string
	}{
		{name: "product-prefixed", params: map[string]string{storageClassProtocolParameter: "nvme"}},
		{name: "legacy-protocol", params: map[string]string{"protocol": "nvme"}},
		{name: "frontendProtocol", params: map[string]string{"frontendProtocol": "nvme"}},
		{name: "matching-duplicate-keys", params: map[string]string{storageClassProtocolParameter: "nvme", "protocol": "nvme"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prov := &stubProvisioner{}
			s := NewControllerServerWithProvisioner(&stubLookup{}, prov)

			resp, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
				Name: "pvc-a",
				CapacityRange: &csipb.CapacityRange{
					RequiredBytes: 1 << 30,
				},
				Parameters: tc.params,
				VolumeCapabilities: []*csipb.VolumeCapability{
					testVolumeCapability(),
				},
			})
			if err != nil {
				t.Fatalf("CreateVolume: %v", err)
			}
			if len(prov.calls) != 1 {
				t.Fatalf("provisioner calls=%d want 1", len(prov.calls))
			}
			if got := prov.calls[0].Protocol; got != ProtocolNVMe {
				t.Fatalf("protocol=%q want nvme", got)
			}
			if got := resp.GetVolume().GetVolumeContext()["protocol"]; got != "nvme" {
				t.Fatalf("response protocol=%q want nvme", got)
			}
		})
	}
}

func TestPhase165_ControllerCreateVolumeCarriesNVMERDMATransport(t *testing.T) {
	prov := &stubProvisioner{}
	s := NewControllerServerWithProvisioner(&stubLookup{}, prov)
	resp, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name:               "pvc-rdma",
		CapacityRange:      &csipb.CapacityRange{RequiredBytes: 1 << 30},
		VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()},
		Parameters: map[string]string{
			storageClassProtocolParameter:      "nvme",
			storageClassNVMeTransportParameter: "rdma",
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if got := prov.calls[0].FrontendTransport; got != FrontendTransportRDMA {
		t.Fatalf("provisioned transport=%q want rdma", got)
	}
	if got := resp.GetVolume().GetVolumeContext()["nvmeTransport"]; got != "rdma" {
		t.Fatalf("volume context transport=%q want rdma", got)
	}
}

func TestPhase165_ControllerCreateVolumeRejectsInvalidNVMeTransportUse(t *testing.T) {
	for _, params := range []map[string]string{
		{storageClassProtocolParameter: "iscsi", storageClassNVMeTransportParameter: "rdma"},
		{storageClassProtocolParameter: "nvme", storageClassNVMeTransportParameter: "bogus"},
	} {
		s := NewControllerServerWithProvisioner(&stubLookup{}, &stubProvisioner{})
		_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
			Name: "pvc-invalid", CapacityRange: &csipb.CapacityRange{RequiredBytes: 1 << 30},
			VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()}, Parameters: params,
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("CreateVolume params=%v error=%v want InvalidArgument", params, err)
		}
	}
}

func TestControllerCreateVolume_CarriesStage2MultipathVolumeContext(t *testing.T) {
	prov := &stubProvisioner{}
	s := NewControllerServerWithProvisioner(nil, prov)
	resp, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name: "pvc-a",
		CapacityRange: &csipb.CapacityRange{
			RequiredBytes: 1048576,
		},
		VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()},
		Parameters: map[string]string{
			"protocol":          "nvme",
			"replicationFactor": "1",
			"stage2_multipath":  "true",
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if got := resp.GetVolume().GetVolumeContext()["stage2_multipath"]; got != "true" {
		t.Fatalf("stage2_multipath=%q context=%v", got, resp.GetVolume().GetVolumeContext())
	}
}

func TestG15c_ControllerCreateVolume_RejectsConflictingProtocolParameters(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params map[string]string
	}{
		{
			name: "product-prefixed-vs-legacy",
			params: map[string]string{
				storageClassProtocolParameter: "nvme",
				"protocol":                    "iscsi",
			},
		},
		{
			name: "product-prefixed-vs-frontendProtocol",
			params: map[string]string{
				storageClassProtocolParameter: "iscsi",
				"frontendProtocol":            "nvme",
			},
		},
		{
			name: "legacy-vs-frontendProtocol",
			params: map[string]string{
				"protocol":         "nvme",
				"frontendProtocol": "iscsi",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewControllerServerWithProvisioner(&stubLookup{}, &stubProvisioner{})
			_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
				Name: "pvc-a",
				CapacityRange: &csipb.CapacityRange{
					RequiredBytes: 1 << 30,
				},
				Parameters: tc.params,
				VolumeCapabilities: []*csipb.VolumeCapability{
					testVolumeCapability(),
				},
			})
			if err == nil {
				t.Fatal("expected conflicting protocol parameters to fail")
			}
			st, _ := status.FromError(err)
			if st.Code() != codes.InvalidArgument {
				t.Fatalf("code=%v want InvalidArgument", st.Code())
			}
		})
	}
}

func TestG15c_ControllerCreateVolume_RejectsInvalidProtocol(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params map[string]string
	}{
		{name: "legacy", params: map[string]string{"protocol": "nfs"}},
		{name: "product-prefixed", params: map[string]string{storageClassProtocolParameter: "nfs"}},
		{name: "frontendProtocol", params: map[string]string{"frontendProtocol": "nfs"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewControllerServerWithProvisioner(&stubLookup{}, &stubProvisioner{})
			_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
				Name: "pvc-a",
				CapacityRange: &csipb.CapacityRange{
					RequiredBytes: 1 << 30,
				},
				Parameters: tc.params,
				VolumeCapabilities: []*csipb.VolumeCapability{
					testVolumeCapability(),
				},
			})
			if err == nil {
				t.Fatal("expected invalid protocol error")
			}
			st, _ := status.FromError(err)
			if st.Code() != codes.InvalidArgument {
				t.Fatalf("code=%v want InvalidArgument", st.Code())
			}
		})
	}
}

func TestG15c_ControllerCreateVolume_ResolvesPVCUIDWhenConfigured(t *testing.T) {
	prov := &stubProvisioner{}
	resolver := &stubMetadataResolver{uid: "uid-from-api"}
	s := NewControllerServerWithProvisionerAndMetadataResolver(&stubLookup{}, prov, resolver)

	_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name: "pvc-a",
		CapacityRange: &csipb.CapacityRange{
			RequiredBytes: 1 << 30,
		},
		Parameters: map[string]string{
			"replicationFactor":                "1",
			"csi.storage.k8s.io/pvc/name":      "demo-pvc",
			"csi.storage.k8s.io/pvc/namespace": "demo-ns",
			"csi.storage.k8s.io/pv/name":       "pvc-a",
		},
		VolumeCapabilities: []*csipb.VolumeCapability{
			testVolumeCapability(),
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}
	if len(resolver.calls) != 1 || resolver.calls[0] != "demo-ns/demo-pvc" {
		t.Fatalf("resolver calls=%v", resolver.calls)
	}
	if got := prov.calls[0]; got.PVCUID != "uid-from-api" {
		t.Fatalf("pvc uid=%q", got.PVCUID)
	}
}

func TestG15c_ControllerCreateVolume_FailsWhenConfiguredPVCUIDLookupFails(t *testing.T) {
	prov := &stubProvisioner{}
	s := NewControllerServerWithProvisionerAndMetadataResolver(&stubLookup{}, prov, &stubMetadataResolver{err: errors.New("boom")})

	_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name: "pvc-a",
		CapacityRange: &csipb.CapacityRange{
			RequiredBytes: 1 << 30,
		},
		Parameters: map[string]string{
			"replicationFactor":                "1",
			"csi.storage.k8s.io/pvc/name":      "demo-pvc",
			"csi.storage.k8s.io/pvc/namespace": "demo-ns",
		},
		VolumeCapabilities: []*csipb.VolumeCapability{
			testVolumeCapability(),
		},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Internal {
		t.Fatalf("code=%v want Internal", st.Code())
	}
	if len(prov.calls) != 0 {
		t.Fatalf("provisioner must not be called after uid lookup failure: %+v", prov.calls)
	}
}

func TestG15c_ControllerCreateVolume_RejectsMissingCapacity(t *testing.T) {
	s := NewControllerServerWithProvisioner(&stubLookup{}, &stubProvisioner{})
	_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name: "pvc-a",
		VolumeCapabilities: []*csipb.VolumeCapability{
			testVolumeCapability(),
		},
	})
	if err == nil {
		t.Fatal("expected error")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("code=%v want InvalidArgument", st.Code())
	}
}

func TestControllerCreateVolume_CapacityInWholeBlocks(t *testing.T) {
	for _, c := range []struct {
		name            string
		required, limit int64
		want            int64
		code            codes.Code
	}{
		{name: "1G", required: 1_000_000_000, want: 1_000_001_536},
		{name: "one byte", required: 1, want: 4096},
		{name: "exact", required: 1 << 30, limit: 1 << 30, want: 1 << 30},
		{name: "rounded within limit", required: 4097, limit: 8192, want: 8192},
		{name: "limit only", limit: 1_000_000_000, want: 999_997_440},
		{name: "rounded past limit", required: 4097, limit: 8191, code: codes.OutOfRange},
		{name: "required past limit", required: 8192, limit: 4096, code: codes.OutOfRange},
		{name: "limit under one block", limit: 4095, code: codes.OutOfRange},
		{name: "largest int64", required: math.MaxInt64, code: codes.OutOfRange},
	} {
		t.Run(c.name, func(t *testing.T) {
			prov := &stubProvisioner{}
			s := NewControllerServerWithProvisioner(&stubLookup{}, prov)
			req := &csipb.CreateVolumeRequest{
				Name:               "pvc-a",
				CapacityRange:      &csipb.CapacityRange{RequiredBytes: c.required, LimitBytes: c.limit},
				VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()},
			}
			resp, err := s.CreateVolume(context.Background(), req)
			if status.Code(err) != c.code {
				t.Fatalf("err=%v want code %v", err, c.code)
			}
			if c.code != codes.OK {
				if len(prov.calls) != 0 {
					t.Fatalf("provisioner called: %+v", prov.calls)
				}
				return
			}
			if got := resp.GetVolume().GetCapacityBytes(); got != c.want {
				t.Fatalf("capacity=%d want %d", got, c.want)
			}
			again, err := s.CreateVolume(context.Background(), req)
			if err != nil {
				t.Fatalf("repeat: %v", err)
			}
			if got := again.GetVolume().GetCapacityBytes(); got != c.want {
				t.Fatalf("repeat capacity=%d want %d", got, c.want)
			}
			if prov.calls[1].SizeBytes != prov.calls[0].SizeBytes {
				t.Fatalf("repeat asked for %d, first for %d", prov.calls[1].SizeBytes, prov.calls[0].SizeBytes)
			}
		})
	}
}

func TestG15c_ControllerDeleteVolume_DelegatesToProvisioner(t *testing.T) {
	prov := &stubProvisioner{}
	s := NewControllerServerWithProvisioner(&stubLookup{}, prov)
	if _, err := s.DeleteVolume(context.Background(), &csipb.DeleteVolumeRequest{VolumeId: "pvc-a"}); err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}
	if len(prov.deletes) != 1 || prov.deletes[0] != "pvc-a" {
		t.Fatalf("deletes=%v", prov.deletes)
	}
}

func TestValidateVolumeCapabilities_ConfirmsExistingTarget(t *testing.T) {
	s := NewControllerServer(&stubLookup{target: PublishTarget{VolumeID: "v1", ISCSIAddr: "127.0.0.1:3260", IQN: "iqn.x:v1"}})
	caps := []*csipb.VolumeCapability{testVolumeCapability()}
	resp, err := s.ValidateVolumeCapabilities(context.Background(), &csipb.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "v1",
		VolumeCapabilities: caps,
	})
	if err != nil {
		t.Fatalf("ValidateVolumeCapabilities: %v", err)
	}
	if len(resp.GetConfirmed().GetVolumeCapabilities()) != 1 {
		t.Fatalf("confirmed caps=%d", len(resp.GetConfirmed().GetVolumeCapabilities()))
	}
}

func TestValidateVolumeCapabilities_NotFoundWithoutPublishTarget(t *testing.T) {
	s := NewControllerServer(&stubLookup{err: ErrPublishTargetNotFound})
	_, err := s.ValidateVolumeCapabilities(context.Background(), &csipb.ValidateVolumeCapabilitiesRequest{
		VolumeId:           "v1",
		VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()},
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("err=%v want NotFound", err)
	}
}

func TestValidateVolumeCapabilities_DoesNotConfirmWhatCreateRefuses(t *testing.T) {
	s := NewControllerServer(&stubLookup{target: PublishTarget{VolumeID: "v1", ISCSIAddr: "127.0.0.1:3260", IQN: "iqn.x:v1"}})
	multiWriter := testVolumeCapability()
	multiWriter.AccessMode.Mode = csipb.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER
	for name, caps := range map[string][]*csipb.VolumeCapability{
		"multi-node writer":      {multiWriter},
		"one of two unsupported": {testVolumeCapability(), multiWriter},
		"no access type":         {{AccessMode: testVolumeCapability().AccessMode}},
	} {
		resp, err := s.ValidateVolumeCapabilities(context.Background(), &csipb.ValidateVolumeCapabilitiesRequest{
			VolumeId:           "v1",
			VolumeCapabilities: caps,
		})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if resp.GetConfirmed() != nil || resp.GetMessage() == "" {
			t.Errorf("%s: confirmed=%v message=%q", name, resp.GetConfirmed(), resp.GetMessage())
		}
	}
}

func authorityContextGuard(ctx map[string]string) error {
	for _, k := range []string{"epoch", "endpointVersion", "assignment", "primary", "ready", "healthy"} {
		if _, ok := ctx[k]; ok {
			return fmt.Errorf("volume context must not carry authority-shaped field %q", k)
		}
	}
	return nil
}

func TestControllerCreateVolume_RefusesReplicationFactorBeyondInt32(t *testing.T) {
	create := func(raw string) (*stubProvisioner, error) {
		prov := &stubProvisioner{}
		s := NewControllerServerWithProvisioner(&stubLookup{}, prov)
		_, err := s.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
			Name:               "pvc-a",
			CapacityRange:      &csipb.CapacityRange{RequiredBytes: 1 << 30},
			Parameters:         map[string]string{"replicationFactor": raw},
			VolumeCapabilities: []*csipb.VolumeCapability{testVolumeCapability()},
		})
		return prov, err
	}
	for _, raw := range []string{"4294967298", "2147483648"} {
		prov, err := create(raw)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("replicationFactor=%s: err=%v want InvalidArgument", raw, err)
		}
		if len(prov.calls) != 0 {
			t.Fatalf("replicationFactor=%s: provisioner calls=%d want 0", raw, len(prov.calls))
		}
	}
	prov, err := create("2147483647")
	if err != nil {
		t.Fatalf("replicationFactor=2147483647: %v", err)
	}
	if len(prov.calls) != 1 || prov.calls[0].ReplicationFactor != 2147483647 {
		t.Fatalf("replicationFactor=2147483647: calls=%+v", prov.calls)
	}
}
