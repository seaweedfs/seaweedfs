package csi

import (
	"context"
	"errors"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/seaweedfs/seaweed-block/core/geometry"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	storageClassProtocolParameter      = "sw-block.seaweedfs.com/protocol"
	storageClassNVMeTransportParameter = "sw-block.seaweedfs.com/nvme-transport"
	storageClassMkfsOptionsParameter   = "sw-block.seaweedfs.com/mkfs-options"

	// mkfsOptionsContextKey carries the mkfs options of the StorageClass in the
	// volume context, from CreateVolume to the stage that formats the volume.
	mkfsOptionsContextKey = "mkfsOptions"
)

// storageClassParameters are the parameters that CreateVolume reads.
var storageClassParameters = []string{
	"replicationFactor",
	storageClassProtocolParameter, "protocol", "frontendProtocol",
	storageClassNVMeTransportParameter,
	storageClassMkfsOptionsParameter,
	"stage2_multipath",
}

// provisionerParameters are old names of parameters that the external
// provisioner reads. Unlike those under csi.storage.k8s.io/, it hands them on.
var provisionerParameters = []string{
	"csiProvisionerSecretName", "csiProvisionerSecretNamespace",
	"csiControllerPublishSecretName", "csiControllerPublishSecretNamespace",
	"csiNodeStageSecretName", "csiNodeStageSecretNamespace",
	"csiNodePublishSecretName", "csiNodePublishSecretNamespace",
}

type ControllerServer struct {
	csipb.UnimplementedControllerServer
	lookup           PublishTargetLookup
	provisioner      VolumeProvisioner
	metadataResolver KubernetesMetadataResolver
	registrar        VolumeObjectRegistrar
	attacher         VolumeAttacher
	attachments      VolumeAttachments
}

func NewControllerServer(lookup PublishTargetLookup) *ControllerServer {
	return &ControllerServer{lookup: lookup}
}

func NewControllerServerWithProvisioner(lookup PublishTargetLookup, provisioner VolumeProvisioner) *ControllerServer {
	return &ControllerServer{lookup: lookup, provisioner: provisioner}
}

func NewControllerServerWithProvisionerAndMetadataResolver(lookup PublishTargetLookup, provisioner VolumeProvisioner, resolver KubernetesMetadataResolver) *ControllerServer {
	return &ControllerServer{lookup: lookup, provisioner: provisioner, metadataResolver: resolver}
}

func NewControllerServerWithProvisionerMetadataAndRegistrar(lookup PublishTargetLookup, provisioner VolumeProvisioner, resolver KubernetesMetadataResolver, registrar VolumeObjectRegistrar) *ControllerServer {
	return &ControllerServer{lookup: lookup, provisioner: provisioner, metadataResolver: resolver, registrar: registrar}
}

// UseAttacher makes publish and unpublish record the volume's node. Call it
// before serving.
func (s *ControllerServer) UseAttacher(a VolumeAttacher) { s.attacher = a }

// UseVolumeAttachments lets a publish take back a record of a node that
// Kubernetes knows nothing of. Call it before serving.
func (s *ControllerServer) UseVolumeAttachments(a VolumeAttachments) { s.attachments = a }

// attach records the volume's node. blockmaster refuses it while it has another
// node on record. Kubernetes detaches that node first, so normally this does not
// last; but it never will if its VolumeAttachment is gone: removed by hand with
// its finalizer, or ended by a driver of before these records. Then the record
// is taken back here.
func (s *ControllerServer) attach(ctx context.Context, volumeID, nodeID string) error {
	err := s.attacher.AttachVolume(ctx, volumeID, nodeID)
	reason, about := lifecycleclient.ReasonDetail(err)
	holder := about[lifecycleclient.NodeMetadata]
	if reason != lifecycleclient.ReasonAttachedElsewhere || holder == "" || s.attachments == nil {
		return err // blockmaster's code: FailedPrecondition while another node has the volume
	}
	other, lookupErr := s.attachments.OtherAttachment(ctx, volumeID, nodeID)
	if lookupErr != nil {
		log.Printf("blockcsi: volume %q: cannot tell whether Kubernetes has it attached to node %q: %v", volumeID, holder, lookupErr)
		return err
	}
	if other != "" {
		return err
	}
	log.Printf("blockcsi: volume %q: Kubernetes has no VolumeAttachment for it but that of node %q; taking it from node %q, which blockmaster has on record", volumeID, nodeID, holder)
	if err := s.attacher.DetachVolume(ctx, volumeID, holder); err != nil {
		return err
	}
	return s.attacher.AttachVolume(ctx, volumeID, nodeID)
}

func (s *ControllerServer) CreateVolume(ctx context.Context, req *csipb.CreateVolumeRequest) (*csipb.CreateVolumeResponse, error) {
	if s.provisioner == nil {
		return nil, status.Error(codes.Unimplemented, "dynamic provisioning is not configured")
	}
	spec, err := volumeSpecFromCreateRequest(req)
	if err != nil {
		return nil, err
	}
	if iscsiMultipathFromContext(req.GetParameters()) && spec.ReplicationFactor != 1 {
		return nil, status.Errorf(codes.InvalidArgument, errMultipathReplicated, strconv.Itoa(spec.ReplicationFactor))
	}
	if err := s.resolveKubernetesMetadata(ctx, &spec); err != nil {
		return nil, err
	}
	log.Printf("blockcsi: CreateVolume volume=%q protocol=%q replication_factor=%d pvc=%q namespace=%q", spec.VolumeID, spec.Protocol, spec.ReplicationFactor, spec.PVCName, spec.PVCNamespace)
	created, err := s.provisioner.CreateVolume(ctx, spec)
	if err != nil {
		if errors.Is(err, ErrVolumeConflict) {
			return nil, status.Errorf(codes.AlreadyExists, "volume %q already exists with different spec", spec.VolumeID)
		}
		// The code says whether the create may still be in progress, so
		// blockmaster's own is kept.
		code := status.Code(err)
		if code == codes.Unknown {
			code = codes.Internal
		}
		return nil, status.Errorf(code, "create volume intent: %v", err)
	}
	if s.registrar != nil {
		if err := s.registrar.EnsureVolumeObject(ctx, created); err != nil {
			return nil, status.Errorf(codes.Internal, "ensure SwBlockVolume object: %v", err)
		}
	}
	protocol := normalizeProtocol(created.Protocol)
	volumeContext := map[string]string{
		"replicationFactor": strconv.Itoa(created.ReplicationFactor),
		"protocol":          string(protocol),
	}
	if protocol == ProtocolNVMe {
		volumeContext["nvmeTransport"] = string(normalizeFrontendTransport(protocol, created.FrontendTransport))
	}
	if iscsiMultipathFromContext(req.GetParameters()) {
		volumeContext["stage2_multipath"] = "true"
	}
	if options := req.GetParameters()[storageClassMkfsOptionsParameter]; options != "" {
		volumeContext[mkfsOptionsContextKey] = options
	}
	return &csipb.CreateVolumeResponse{
		Volume: &csipb.Volume{
			VolumeId:      created.VolumeID,
			CapacityBytes: int64(created.SizeBytes),
			VolumeContext: volumeContext,
		},
	}, nil
}

func (s *ControllerServer) resolveKubernetesMetadata(ctx context.Context, spec *VolumeSpec) error {
	if s.metadataResolver == nil || spec == nil || spec.PVCUID != "" || spec.PVCName == "" || spec.PVCNamespace == "" {
		return nil
	}
	uid, err := s.metadataResolver.ResolvePVCUID(ctx, spec.PVCName, spec.PVCNamespace)
	if err != nil {
		return status.Errorf(codes.Internal, "lookup pvc uid: %v", err)
	}
	if uid == "" {
		return status.Errorf(codes.Internal, "lookup pvc uid: empty uid for %s/%s", spec.PVCNamespace, spec.PVCName)
	}
	spec.PVCUID = uid
	return nil
}

// DeletePendingPrefix starts the answer to a delete blockmaster refuses for
// the volume's state (FailedPrecondition): blockmaster's reason follows it.
const DeletePendingPrefix = "delete pending: blockmaster keeps the volume"

// HolderNotReleasedNote follows a live-holder refusal: in this release a
// Kubernetes volume's holder has no lease to release, so its delete stays
// pending, and the note says how long the data stays.
const HolderNotReleasedNote = "the volume's holder has not released it; the PV stays, and the volume's data stays only as long as its generated pod (ephemeral, the default) or on its node (hostpath restart persistence)"

func (s *ControllerServer) DeleteVolume(ctx context.Context, req *csipb.DeleteVolumeRequest) (*csipb.DeleteVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if s.provisioner == nil {
		return nil, status.Error(codes.Unimplemented, "dynamic provisioning is not configured")
	}
	if err := s.provisioner.DeleteVolume(ctx, req.GetVolumeId()); err != nil {
		// blockmaster refuses a delete for the volume's state (a holder that
		// has not released it, a pending move or placement, no lifecycle
		// store): answer it typed with its reason, never as Internal.
		if status.Code(err) == codes.FailedPrecondition {
			reason := status.Convert(err).Message()
			if lifecycleclient.Reason(err) == lifecycleclient.ReasonHolderNotReleased {
				return nil, status.Errorf(codes.FailedPrecondition, "%s (%s): %s", DeletePendingPrefix, HolderNotReleasedNote, reason)
			}
			return nil, status.Errorf(codes.FailedPrecondition, "%s: %s", DeletePendingPrefix, reason)
		}
		return nil, status.Errorf(codes.Internal, "delete volume intent: %v", err)
	}
	return &csipb.DeleteVolumeResponse{}, nil
}

func (s *ControllerServer) ControllerPublishVolume(ctx context.Context, req *csipb.ControllerPublishVolumeRequest) (*csipb.ControllerPublishVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if req.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node ID is required")
	}
	if req.GetVolumeCapability() == nil {
		return nil, status.Error(codes.InvalidArgument, "volume capability is required")
	}
	if s.lookup == nil {
		return nil, status.Error(codes.FailedPrecondition, "publish target lookup is not configured")
	}
	target, err := s.lookup.LookupPublishTarget(ctx, req.GetVolumeId(), req.GetNodeId())
	if err != nil {
		if errors.Is(err, ErrPublishTargetNotFound) {
			return nil, status.Errorf(codes.NotFound, "volume %q has no publish target", req.GetVolumeId())
		}
		return nil, status.Errorf(codes.Internal, "lookup publish target: %v", err)
	}
	pubCtx := publishContext(target)
	severalPortals := len(nvmeAddrsFromContext(pubCtx)) > 1 || len(iscsiPortalsFromContext(pubCtx)) > 1
	if (iscsiMultipathFromContext(req.GetVolumeContext()) || iscsiMultipathFromContext(pubCtx) || severalPortals) &&
		!singleReplicaVolume(req.GetVolumeContext()["replicationFactor"]) {
		return nil, refuseMultipathForReplicated(req.GetVolumeContext()["replicationFactor"])
	}
	if iscsiMultipathFromContext(req.GetVolumeContext()) {
		target, pubCtx, err = s.waitForControllerMultipathPublishContext(ctx, req.GetVolumeId(), req.GetNodeId(), target, pubCtx, 2)
		if err != nil {
			return nil, err
		}
	}
	if len(pubCtx) == 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "volume %q has no attachable frontend target", req.GetVolumeId())
	}
	if iscsiMultipathFromContext(req.GetVolumeContext()) {
		pubCtx["stage2_multipath"] = "true"
	}
	// A static PV can ask for an access mode for several nodes, which the driver
	// does not support but never refused here: such a volume has no one node.
	if s.attacher != nil && supportsVolumeCapabilities([]*csipb.VolumeCapability{req.GetVolumeCapability()}) {
		if err := s.attach(ctx, req.GetVolumeId(), req.GetNodeId()); err != nil {
			return nil, err
		}
	}
	return &csipb.ControllerPublishVolumeResponse{PublishContext: pubCtx}, nil
}

func (s *ControllerServer) waitForControllerMultipathPublishContext(ctx context.Context, volumeID, nodeID string, target PublishTarget, pubCtx map[string]string, minPaths int) (PublishTarget, map[string]string, error) {
	if hasControllerMultipathPaths(pubCtx, minPaths) {
		return target, pubCtx, nil
	}
	if s.lookup == nil {
		return target, pubCtx, status.Errorf(codes.FailedPrecondition, "volume %q multipath publish target requires at least %d paths", volumeID, minPaths)
	}
	deadline := time.NewTimer(stage2MultipathPublishWait)
	defer deadline.Stop()
	ticker := time.NewTicker(stage2MultipathPublishPoll)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return target, pubCtx, status.Errorf(codes.FailedPrecondition, "volume %q multipath publish target did not reach %d paths: %v", volumeID, minPaths, ctx.Err())
		case <-deadline.C:
			return target, pubCtx, status.Errorf(codes.FailedPrecondition, "volume %q multipath publish target did not reach %d paths", volumeID, minPaths)
		case <-ticker.C:
		}

		refreshedTarget, err := s.lookup.LookupPublishTarget(ctx, volumeID, nodeID)
		if err != nil {
			continue
		}
		refreshedCtx := publishContext(refreshedTarget)
		if len(refreshedCtx) == 0 {
			continue
		}
		target, pubCtx = refreshedTarget, refreshedCtx
		if hasControllerMultipathPaths(pubCtx, minPaths) {
			return target, pubCtx, nil
		}
	}
}

func hasControllerMultipathPaths(ctx map[string]string, minPaths int) bool {
	if !iscsiMultipathFromContext(ctx) {
		return false
	}
	if len(iscsiPortalsFromContext(ctx)) >= minPaths {
		return true
	}
	return len(nvmeAddrsFromContext(ctx)) >= minPaths
}

func (s *ControllerServer) ControllerUnpublishVolume(ctx context.Context, req *csipb.ControllerUnpublishVolumeRequest) (*csipb.ControllerUnpublishVolumeResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if s.attacher != nil {
		if err := s.attacher.DetachVolume(ctx, req.GetVolumeId(), req.GetNodeId()); err != nil {
			return nil, err
		}
	}
	return &csipb.ControllerUnpublishVolumeResponse{}, nil
}

func (s *ControllerServer) ControllerGetCapabilities(context.Context, *csipb.ControllerGetCapabilitiesRequest) (*csipb.ControllerGetCapabilitiesResponse, error) {
	caps := []csipb.ControllerServiceCapability_RPC_Type{
		csipb.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
	}
	if s.provisioner != nil {
		caps = append(caps, csipb.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME)
	}
	out := make([]*csipb.ControllerServiceCapability, 0, len(caps))
	for _, capType := range caps {
		out = append(out, &csipb.ControllerServiceCapability{
			Type: &csipb.ControllerServiceCapability_Rpc{
				Rpc: &csipb.ControllerServiceCapability_RPC{Type: capType},
			},
		})
	}
	return &csipb.ControllerGetCapabilitiesResponse{Capabilities: out}, nil
}

func (s *ControllerServer) ValidateVolumeCapabilities(ctx context.Context, req *csipb.ValidateVolumeCapabilitiesRequest) (*csipb.ValidateVolumeCapabilitiesResponse, error) {
	if req.GetVolumeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume ID is required")
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}
	if s.lookup == nil {
		return nil, status.Error(codes.FailedPrecondition, "publish target lookup is not configured")
	}
	if _, err := s.lookup.LookupPublishTarget(ctx, req.GetVolumeId(), ""); err != nil {
		if errors.Is(err, ErrPublishTargetNotFound) {
			return nil, status.Errorf(codes.NotFound, "volume %q has no publish target", req.GetVolumeId())
		}
		return nil, status.Errorf(codes.Internal, "lookup publish target: %v", err)
	}
	if !supportsVolumeCapabilities(req.GetVolumeCapabilities()) {
		return &csipb.ValidateVolumeCapabilitiesResponse{Message: "unsupported volume capability"}, nil
	}
	return &csipb.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csipb.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeCapabilities: req.GetVolumeCapabilities(),
		},
	}, nil
}

func volumeSpecFromCreateRequest(req *csipb.CreateVolumeRequest) (VolumeSpec, error) {
	if req.GetName() == "" {
		return VolumeSpec{}, status.Error(codes.InvalidArgument, "volume name is required")
	}
	size, err := capacityFromRange(req.GetCapacityRange())
	if err != nil {
		return VolumeSpec{}, err
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return VolumeSpec{}, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}
	if !supportsVolumeCapabilities(req.GetVolumeCapabilities()) {
		return VolumeSpec{}, status.Error(codes.InvalidArgument, "unsupported volume capability")
	}
	for key := range req.GetParameters() {
		if slices.Contains(storageClassParameters, key) || slices.Contains(provisionerParameters, key) ||
			strings.HasPrefix(key, "csi.storage.k8s.io/") || strings.EqualFold(key, "fstype") { // the provisioner's as well
			continue
		}
		return VolumeSpec{}, status.Errorf(codes.InvalidArgument, "unknown StorageClass parameter %q: there are %s", key, strings.Join(storageClassParameters, ", "))
	}
	rf := 1
	if raw := req.GetParameters()["replicationFactor"]; raw != "" {
		v, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || v <= 0 {
			return VolumeSpec{}, status.Errorf(codes.InvalidArgument, "invalid replicationFactor %q", raw)
		}
		rf = int(v)
	}
	protocol, err := protocolFromParameters(req.GetParameters())
	if err != nil {
		return VolumeSpec{}, err
	}
	frontendTransport, err := frontendTransportFromParameters(protocol, req.GetParameters())
	if err != nil {
		return VolumeSpec{}, err
	}
	return VolumeSpec{
		VolumeID:          req.GetName(),
		SizeBytes:         size,
		ReplicationFactor: rf,
		Protocol:          protocol,
		FrontendTransport: frontendTransport,
		PVCName:           req.GetParameters()["csi.storage.k8s.io/pvc/name"],
		PVCNamespace:      req.GetParameters()["csi.storage.k8s.io/pvc/namespace"],
		PVCUID:            req.GetParameters()["csi.storage.k8s.io/pvc/uid"],
		PVName:            req.GetParameters()["csi.storage.k8s.io/pv/name"],
		StorageClass:      req.GetParameters()["csi.storage.k8s.io/storageclass/name"],
	}, nil
}

// capacityFromRange picks a size in whole blocks within the CSI capacity
// range: required_bytes rounded up, or else limit_bytes rounded down.
func capacityFromRange(r *csipb.CapacityRange) (uint64, error) {
	const block = 4096 // the master's volume block size
	required, limit := r.GetRequiredBytes(), r.GetLimitBytes()
	size := required
	if size <= 0 {
		size = limit
	}
	if size <= 0 {
		return 0, status.Error(codes.InvalidArgument, "capacity is required")
	}
	rounded := uint64(size) / block * block
	if required > 0 && rounded < uint64(size) {
		rounded += block
	}
	if rounded == 0 || limit > 0 && rounded > uint64(limit) {
		return 0, status.Errorf(codes.OutOfRange, "no multiple of %d bytes satisfies required_bytes %d and limit_bytes %d", block, required, limit)
	}
	if err := geometry.ValidateVolumeSize(rounded); err != nil {
		return 0, status.Error(codes.OutOfRange, err.Error())
	}
	return rounded, nil
}

func frontendTransportFromParameters(protocol Protocol, params map[string]string) (FrontendTransport, error) {
	raw := params[storageClassNVMeTransportParameter]
	if protocol != ProtocolNVMe {
		if raw != "" {
			return "", status.Errorf(codes.InvalidArgument, "%s is valid only with protocol=nvme", storageClassNVMeTransportParameter)
		}
		return "", nil
	}
	if raw == "" {
		return FrontendTransportTCP, nil
	}
	switch FrontendTransport(raw) {
	case FrontendTransportTCP, FrontendTransportRDMA:
		return FrontendTransport(raw), nil
	default:
		return "", status.Errorf(codes.InvalidArgument, "invalid NVMe frontend transport %q", raw)
	}
}

func protocolFromParameters(params map[string]string) (Protocol, error) {
	protocol := Protocol("")
	source := ""
	for _, key := range []string{
		storageClassProtocolParameter,
		"protocol",
		"frontendProtocol",
	} {
		raw := params[key]
		if raw == "" {
			continue
		}
		switch Protocol(raw) {
		case ProtocolISCSI, ProtocolNVMe:
			if protocol != "" && protocol != Protocol(raw) {
				return "", status.Errorf(codes.InvalidArgument, "conflicting protocol parameters %q=%q and %q=%q", source, protocol, key, raw)
			}
			protocol = Protocol(raw)
			source = key
		default:
			return "", status.Errorf(codes.InvalidArgument, "invalid protocol %q", raw)
		}
	}
	if protocol != "" {
		return protocol, nil
	}
	return ProtocolISCSI, nil
}

func supportsVolumeCapabilities(caps []*csipb.VolumeCapability) bool {
	for _, cap := range caps {
		if cap == nil {
			return false
		}
		switch cap.GetAccessType().(type) {
		case *csipb.VolumeCapability_Mount:
		default:
			return false
		}
		mode := cap.GetAccessMode()
		if mode == nil || mode.GetMode() != csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER {
			return false
		}
	}
	return true
}
