package csi

import (
	"context"
	"fmt"
	"net"
	"strconv"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ControlStatusLookup reads master EvidenceService status and
// converts observed frontend facts into CSI publish targets. It is
// intentionally read-only: it does not call lifecycle, placement, or
// authority mutation APIs.
type ControlStatusLookup struct {
	client          control.EvidenceServiceClient
	enableMultipath bool
	rejectLoopback  bool
}

type ControlStatusLookupOption func(*ControlStatusLookup)

func NewControlStatusLookup(client control.EvidenceServiceClient) *ControlStatusLookup {
	return &ControlStatusLookup{client: client}
}

func NewControlStatusLookupWithMultipath(client control.EvidenceServiceClient) *ControlStatusLookup {
	return &ControlStatusLookup{client: client, enableMultipath: true}
}

func NewControlStatusLookupWithOptions(client control.EvidenceServiceClient, opts ...ControlStatusLookupOption) *ControlStatusLookup {
	out := &ControlStatusLookup{client: client}
	for _, opt := range opts {
		if opt != nil {
			opt(out)
		}
	}
	return out
}

func WithMultipathPublishTargets() ControlStatusLookupOption {
	return func(l *ControlStatusLookup) { l.enableMultipath = true }
}

func WithLoopbackPublishTargetsRejected() ControlStatusLookupOption {
	return func(l *ControlStatusLookup) { l.rejectLoopback = true }
}

type ControlLifecycleProvisioner struct {
	client control.LifecycleServiceClient
}

type ControlEventReporter struct {
	client control.ObservationServiceClient
}

func NewControlLifecycleProvisioner(client control.LifecycleServiceClient) *ControlLifecycleProvisioner {
	return &ControlLifecycleProvisioner{client: client}
}

func NewControlEventReporter(client control.ObservationServiceClient) *ControlEventReporter {
	return &ControlEventReporter{client: client}
}

func (r *ControlEventReporter) ReportEvent(ctx context.Context, event ClusterEvent) error {
	if r == nil || r.client == nil {
		return fmt.Errorf("csi: event reporter not configured")
	}
	_, err := r.client.ReportClusterEvent(ctx, &control.ClusterEvent{
		VolumeId:        event.VolumeID,
		ReplicaId:       event.ReplicaID,
		NodeName:        event.NodeName,
		EventType:       event.Type,
		Severity:        event.Severity,
		Message:         event.Message,
		ReasonCode:      event.Reason,
		OldValue:        event.OldValue,
		NewValue:        event.NewValue,
		Epoch:           event.Epoch,
		EndpointVersion: event.EndpointVersion,
		CorrelationId:   event.CorrelationID,
		EvidenceRef:     event.EvidenceRef,
	})
	return err
}

func (p *ControlLifecycleProvisioner) CreateVolume(ctx context.Context, spec VolumeSpec) (VolumeSpec, error) {
	if p == nil || p.client == nil {
		return VolumeSpec{}, fmt.Errorf("csi: lifecycle provisioner not configured")
	}
	resp, err := p.client.CreateVolume(ctx, &control.CreateVolumeRequest{
		VolumeId:          spec.VolumeID,
		SizeBytes:         spec.SizeBytes,
		ReplicationFactor: int32(spec.ReplicationFactor),
		Protocol:          string(spec.Protocol),
		FrontendTransport: string(spec.FrontendTransport),
		PvcName:           spec.PVCName,
		PvcNamespace:      spec.PVCNamespace,
		PvcUid:            spec.PVCUID,
		PvName:            spec.PVName,
	})
	if err != nil {
		return VolumeSpec{}, err
	}
	return VolumeSpec{
		VolumeID:          resp.GetVolumeId(),
		SizeBytes:         resp.GetSizeBytes(),
		ReplicationFactor: int(resp.GetReplicationFactor()),
		Protocol:          normalizeProtocol(Protocol(resp.GetProtocol())),
		FrontendTransport: normalizeFrontendTransport(normalizeProtocol(Protocol(resp.GetProtocol())), FrontendTransport(resp.GetFrontendTransport())),
		PVCName:           resp.GetPvcName(),
		PVCNamespace:      resp.GetPvcNamespace(),
		PVCUID:            resp.GetPvcUid(),
		PVName:            resp.GetPvName(),
	}, nil
}

func (p *ControlLifecycleProvisioner) DeleteVolume(ctx context.Context, volumeID string) error {
	if p == nil || p.client == nil {
		return fmt.Errorf("csi: lifecycle provisioner not configured")
	}
	_, err := p.client.DeleteVolume(ctx, &control.DeleteVolumeRequest{VolumeId: volumeID})
	return err
}

// AttachVolume implements VolumeAttacher.
func (p *ControlLifecycleProvisioner) AttachVolume(ctx context.Context, volumeID, nodeID string) error {
	_, err := p.client.AttachVolume(ctx, &control.AttachVolumeRequest{VolumeId: volumeID, NodeId: nodeID})
	return unlessOldMaster(err)
}

// DetachVolume implements VolumeAttacher.
func (p *ControlLifecycleProvisioner) DetachVolume(ctx context.Context, volumeID, nodeID string) error {
	_, err := p.client.DetachVolume(ctx, &control.DetachVolumeRequest{VolumeId: volumeID, NodeId: nodeID})
	return unlessOldMaster(err)
}

// unlessOldMaster: a blockmaster without the call keeps no attachments, so
// there is nothing to record and nothing to take back.
func unlessOldMaster(err error) error {
	if status.Code(err) == codes.Unimplemented {
		return nil
	}
	return err
}

func (l *ControlStatusLookup) LookupPublishTarget(ctx context.Context, volumeID, nodeID string) (PublishTarget, error) {
	if l == nil || l.client == nil {
		return PublishTarget{}, fmt.Errorf("csi: control status lookup not configured")
	}
	resp, err := l.client.QueryVolumeStatus(ctx, &control.StatusRequest{VolumeId: volumeID})
	if err != nil {
		return PublishTarget{}, err
	}
	if !resp.GetAssigned() || resp.GetReplicaId() == "" {
		return PublishTarget{}, ErrPublishTargetNotFound
	}
	if t, ok := publishTargetFromStatus(resp, l.enableMultipath, l.rejectLoopback); ok {
		return t, nil
	}
	return PublishTarget{}, ErrPublishTargetNotFound
}

func publishTargetFromStatus(resp *control.StatusResponse, enableMultipath bool, rejectLoopback bool) (PublishTarget, bool) {
	if resp == nil {
		return PublishTarget{}, false
	}
	if fronts, tagged := primaryOwnedFrontends(resp, rejectLoopback); tagged {
		if len(fronts) == 0 {
			return PublishTarget{}, false
		}
		resp = &control.StatusResponse{VolumeId: resp.GetVolumeId(), ReplicaId: resp.GetReplicaId(), Epoch: resp.GetEpoch(),
			EndpointVersion: resp.GetEndpointVersion(), Assigned: resp.GetAssigned(), Frontends: fronts}
	}
	base := PublishTarget{
		VolumeID:        resp.GetVolumeId(),
		ReplicaID:       resp.GetReplicaId(),
		Epoch:           resp.GetEpoch(),
		EndpointVersion: resp.GetEndpointVersion(),
	}
	if enableMultipath {
		iscsiByIQN := map[string][]*control.FrontendTarget{}
		iscsiOrder := []string{}
		for _, ft := range resp.GetFrontends() {
			if ft == nil {
				continue
			}
			if ft.GetProtocol() != string(ProtocolISCSI) || ft.GetAddr() == "" || ft.GetIqn() == "" || rejectFrontendAddr(ft.GetAddr(), rejectLoopback) {
				continue
			}
			// one multipath target is one IQN AND LUN: paths to another LUN of the same IQN are another unit
			// (INV-AUTH-HOLDER-IDENTITY-001)
			key := ft.GetIqn() + "\x00" + strconv.FormatUint(uint64(ft.GetLun()), 10)
			if _, ok := iscsiByIQN[key]; !ok {
				iscsiOrder = append(iscsiOrder, key)
			}
			iscsiByIQN[key] = append(iscsiByIQN[key], ft)
		}
		for _, key := range iscsiOrder {
			frontends := iscsiByIQN[key]
			if len(frontends) == 0 {
				continue
			}
			out := base
			out.Protocol = ProtocolISCSI
			out.ISCSIAddr = frontends[0].GetAddr()
			out.IQN = frontends[0].GetIqn()
			out.LUN = frontends[0].GetLun()
			if len(frontends) > 1 {
				out.Multipath = true
				for _, ft := range frontends {
					out.ISCSIAddrs = append(out.ISCSIAddrs, ft.GetAddr())
				}
			}
			return out, true
		}
		nvmeByKey := map[string][]*control.FrontendTarget{}
		nvmeOrder := []string{}
		for _, ft := range resp.GetFrontends() {
			if ft == nil {
				continue
			}
			if ft.GetProtocol() != string(ProtocolNVMe) || ft.GetAddr() == "" || ft.GetNqn() == "" || rejectFrontendAddr(ft.GetAddr(), rejectLoopback) {
				continue
			}
			transport := normalizeFrontendTransport(ProtocolNVMe, FrontendTransport(ft.GetTransport()))
			key := ft.GetNqn() + "\x00" + strconv.FormatUint(uint64(ft.GetNsid()), 10) + "\x00" + string(transport)
			if _, ok := nvmeByKey[key]; !ok {
				nvmeOrder = append(nvmeOrder, key)
			}
			nvmeByKey[key] = append(nvmeByKey[key], ft)
		}
		for _, key := range nvmeOrder {
			frontends := nvmeByKey[key]
			if len(frontends) == 0 {
				continue
			}
			out := base
			out.Protocol = ProtocolNVMe
			out.FrontendTransport = normalizeFrontendTransport(ProtocolNVMe, FrontendTransport(frontends[0].GetTransport()))
			out.NVMeAddr = frontends[0].GetAddr()
			out.NQN = frontends[0].GetNqn()
			out.NSID = frontends[0].GetNsid()
			if len(frontends) > 1 {
				out.Multipath = true
				for _, ft := range frontends {
					out.NVMeAddrs = append(out.NVMeAddrs, ft.GetAddr())
				}
			}
			return out, true
		}
	} else {
		for _, ft := range resp.GetFrontends() {
			if ft == nil || ft.GetProtocol() != string(ProtocolISCSI) || ft.GetAddr() == "" || ft.GetIqn() == "" || rejectFrontendAddr(ft.GetAddr(), rejectLoopback) {
				continue
			}
			out := base
			out.Protocol = ProtocolISCSI
			out.ISCSIAddr = ft.GetAddr()
			out.IQN = ft.GetIqn()
			out.LUN = ft.GetLun()
			return out, true
		}
	}
	for _, ft := range resp.GetFrontends() {
		if ft == nil || ft.GetProtocol() != string(ProtocolNVMe) || ft.GetAddr() == "" || ft.GetNqn() == "" || rejectFrontendAddr(ft.GetAddr(), rejectLoopback) {
			continue
		}
		out := base
		out.Protocol = ProtocolNVMe
		out.FrontendTransport = normalizeFrontendTransport(ProtocolNVMe, FrontendTransport(ft.GetTransport()))
		out.NVMeAddr = ft.GetAddr()
		out.NQN = ft.GetNqn()
		out.NSID = ft.GetNsid()
		return out, true
	}
	return PublishTarget{}, false
}

// primaryOwnedFrontends applies INV-AUTH-HOLDER-IDENTITY-001 when the master tags each frontend with its replica: the
// usable frontends of the primary replica come first, and another replica's frontend is kept only as an extra path to a
// target the primary itself serves (same IQN and LUN, or same NQN/NSID/transport). No usable primary frontend: none at all, so
// a supporting replica is never published under the primary identity. An untagged (older) response is returned as is.
func primaryOwnedFrontends(resp *control.StatusResponse, rejectLoopback bool) ([]*control.FrontendTarget, bool) {
	tagged := false
	for _, ft := range resp.GetFrontends() {
		if ft != nil && ft.GetReplicaId() != "" {
			tagged = true
		}
	}
	if !tagged {
		return nil, false
	}
	key := func(ft *control.FrontendTarget) (string, bool) {
		switch {
		case ft.GetAddr() == "" || rejectFrontendAddr(ft.GetAddr(), rejectLoopback):
			return "", false
		case ft.GetProtocol() == string(ProtocolISCSI) && ft.GetIqn() != "":
			return "iscsi\x00" + ft.GetIqn() + "\x00" + strconv.FormatUint(uint64(ft.GetLun()), 10), true // IQN AND LUN
		case ft.GetProtocol() == string(ProtocolNVMe) && ft.GetNqn() != "":
			return "nvme\x00" + ft.GetNqn() + "\x00" + strconv.FormatUint(uint64(ft.GetNsid()), 10) + "\x00" +
				string(normalizeFrontendTransport(ProtocolNVMe, FrontendTransport(ft.GetTransport()))), true
		}
		return "", false
	}
	var out []*control.FrontendTarget
	served := map[string]bool{}
	for _, ft := range resp.GetFrontends() {
		if ft != nil && ft.GetReplicaId() == resp.GetReplicaId() {
			if k, ok := key(ft); ok {
				served[k] = true
				out = append(out, ft)
			}
		}
	}
	for _, ft := range resp.GetFrontends() {
		if ft != nil && ft.GetReplicaId() != resp.GetReplicaId() {
			if k, ok := key(ft); ok && served[k] {
				out = append(out, ft)
			}
		}
	}
	return out, true
}

func rejectFrontendAddr(addr string, rejectLoopback bool) bool {
	if !rejectLoopback {
		return false
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return true
	}
	if host == "" {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	return ip.IsLoopback()
}
