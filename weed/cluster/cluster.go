package cluster

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

const (
	MasterType       = "master"
	VolumeServerType = "volumeServer"
	FilerType        = "filer"
	BrokerType       = "broker"
	MountType        = "mount"
	S3Type           = "s3"
	VectorType       = "vector"
)

type FilerGroupName string
type DataCenter string
type Rack string

type ClusterNode struct {
	Address    pb.ServerAddress
	Version    string
	Lance      atomic.Pointer[LanceEndpoint] // set after the node is listed, so read atomically
	S3Endpoint atomic.Pointer[string]
	S3Port     atomic.Pointer[S3Port]
	counter    int
	CreatedTs  time.Time
	DataCenter DataCenter
	Rack       Rack
}

type LanceEndpoint struct {
	Port uint32
	TLS  bool
}

// S3Port is where a gateway itself serves the S3 API.
type S3Port struct {
	Port uint32
	TLS  bool
}

type ClusterNodeGroups struct {
	groupMembers map[FilerGroupName]*GroupMembers
	sync.RWMutex
}
type Cluster struct {
	filerGroups  *ClusterNodeGroups
	brokerGroups *ClusterNodeGroups
	s3Groups     *ClusterNodeGroups
	vectorGroups *ClusterNodeGroups
}

func newClusterNodeGroups() *ClusterNodeGroups {
	return &ClusterNodeGroups{
		groupMembers: map[FilerGroupName]*GroupMembers{},
	}
}
func (g *ClusterNodeGroups) getGroupMembers(filerGroup FilerGroupName, createIfNotFound bool) *GroupMembers {
	members, found := g.groupMembers[filerGroup]
	if !found && createIfNotFound {
		members = newGroupMembers()
		g.groupMembers[filerGroup] = members
	}
	return members
}

func (g *ClusterNodeGroups) AddClusterNode(filerGroup FilerGroupName, nodeType string, dataCenter DataCenter, rack Rack, address pb.ServerAddress, version string) []*master_pb.KeepConnectedResponse {
	g.Lock()
	defer g.Unlock()
	m := g.getGroupMembers(filerGroup, true)
	if t := m.addMember(dataCenter, rack, address, version); t != nil {
		return buildClusterNodeUpdateMessage(true, filerGroup, nodeType, address)
	}
	return nil
}
func (g *ClusterNodeGroups) RemoveClusterNode(filerGroup FilerGroupName, nodeType string, address pb.ServerAddress) []*master_pb.KeepConnectedResponse {
	g.Lock()
	defer g.Unlock()
	m := g.getGroupMembers(filerGroup, false)
	if m == nil {
		return nil
	}
	if m.removeMember(address) {
		return buildClusterNodeUpdateMessage(false, filerGroup, nodeType, address)
	}
	return nil
}
func (g *ClusterNodeGroups) ListClusterNode(filerGroup FilerGroupName) (nodes []*ClusterNode) {
	g.Lock()
	defer g.Unlock()
	m := g.getGroupMembers(filerGroup, false)
	if m == nil {
		return nil
	}
	for _, node := range m.members {
		nodes = append(nodes, node)
	}
	return
}

// listFilerGroups returns the groups that have a member now, sorted.
func (g *ClusterNodeGroups) listFilerGroups() (filerGroups []FilerGroupName) {
	g.RLock()
	defer g.RUnlock()
	for filerGroup, m := range g.groupMembers {
		if len(m.members) > 0 {
			filerGroups = append(filerGroups, filerGroup)
		}
	}
	slices.Sort(filerGroups)
	return
}

func NewCluster() *Cluster {
	return &Cluster{
		filerGroups:  newClusterNodeGroups(),
		brokerGroups: newClusterNodeGroups(),
		s3Groups:     newClusterNodeGroups(),
		vectorGroups: newClusterNodeGroups(),
	}
}

func (cluster *Cluster) AddClusterNode(ns, nodeType string, dataCenter DataCenter, rack Rack, address pb.ServerAddress, version string) []*master_pb.KeepConnectedResponse {
	filerGroup := FilerGroupName(ns)
	switch nodeType {
	case FilerType:
		return cluster.filerGroups.AddClusterNode(filerGroup, nodeType, dataCenter, rack, address, version)
	case BrokerType:
		return cluster.brokerGroups.AddClusterNode(filerGroup, nodeType, dataCenter, rack, address, version)
	case S3Type:
		return cluster.s3Groups.AddClusterNode(filerGroup, nodeType, dataCenter, rack, address, version)
	case VectorType:
		return cluster.vectorGroups.AddClusterNode(filerGroup, nodeType, dataCenter, rack, address, version)
	case MasterType:
		return buildClusterNodeUpdateMessage(true, filerGroup, nodeType, address)
	}
	return nil
}

func (cluster *Cluster) RemoveClusterNode(ns string, nodeType string, address pb.ServerAddress) []*master_pb.KeepConnectedResponse {
	filerGroup := FilerGroupName(ns)
	switch nodeType {
	case FilerType:
		return cluster.filerGroups.RemoveClusterNode(filerGroup, nodeType, address)
	case BrokerType:
		return cluster.brokerGroups.RemoveClusterNode(filerGroup, nodeType, address)
	case S3Type:
		return cluster.s3Groups.RemoveClusterNode(filerGroup, nodeType, address)
	case VectorType:
		return cluster.vectorGroups.RemoveClusterNode(filerGroup, nodeType, address)
	case MasterType:
		return buildClusterNodeUpdateMessage(false, filerGroup, nodeType, address)
	}
	return nil
}

// groupsOf returns the registry of one node type, nil for a type without one.
func (cluster *Cluster) groupsOf(nodeType string) *ClusterNodeGroups {
	switch nodeType {
	case FilerType:
		return cluster.filerGroups
	case BrokerType:
		return cluster.brokerGroups
	case S3Type:
		return cluster.s3Groups
	case VectorType:
		return cluster.vectorGroups
	}
	return nil
}

func (cluster *Cluster) ListClusterNode(filerGroup FilerGroupName, nodeType string) (nodes []*ClusterNode) {
	if groups := cluster.groupsOf(nodeType); groups != nil {
		return groups.ListClusterNode(filerGroup)
	}
	return
}

// ListFilerGroups returns the filer groups that have a node of nodeType now,
// sorted. The default group is the empty name.
func (cluster *Cluster) ListFilerGroups(nodeType string) []FilerGroupName {
	if groups := cluster.groupsOf(nodeType); groups != nil {
		return groups.listFilerGroups()
	}
	return nil
}

// ListClusterNodeUpdates reports the current members as add updates, so a
// client that just connected can rebuild the membership it missed while it was
// away.
func (cluster *Cluster) ListClusterNodeUpdates(filerGroup FilerGroupName, nodeType string) (updates []*master_pb.KeepConnectedResponse) {
	for _, node := range cluster.ListClusterNode(filerGroup, nodeType) {
		updates = append(updates, buildClusterNodeUpdateMessage(true, filerGroup, nodeType, node.Address)...)
	}
	return
}

// IsKnownNode reports whether address is currently registered under nodeType
// in any filer group. The lookup is intentionally group-agnostic because callers
// (e.g. Ping admission) only know the target address, not the group it joined.
func (cluster *Cluster) IsKnownNode(nodeType string, address pb.ServerAddress) bool {
	groups := cluster.groupsOf(nodeType)
	if groups == nil {
		return false
	}
	groups.RLock()
	defer groups.RUnlock()
	for _, members := range groups.groupMembers {
		if _, found := members.members[address]; found {
			return true
		}
		// fall back to a port-tolerant comparison so callers that omit the
		// grpc-port suffix still match a registered peer
		for stored := range members.members {
			if stored.Equals(address) {
				return true
			}
		}
	}
	return false
}

func buildClusterNodeUpdateMessage(isAdd bool, filerGroup FilerGroupName, nodeType string, address pb.ServerAddress) (result []*master_pb.KeepConnectedResponse) {
	result = append(result, &master_pb.KeepConnectedResponse{
		ClusterNodeUpdate: &master_pb.ClusterNodeUpdate{
			FilerGroup: string(filerGroup),
			NodeType:   nodeType,
			Address:    string(address),
			IsAdd:      isAdd,
		},
	})
	return
}

// SetLancePort records the Lance Namespace port a registered S3 gateway serves,
// and whether it serves it over TLS.
func (cluster *Cluster) SetLancePort(ns string, address pb.ServerAddress, port uint32, tls bool) {
	g := cluster.s3Groups
	g.RLock()
	defer g.RUnlock()
	if m := g.getGroupMembers(FilerGroupName(ns), false); m != nil {
		if node, found := m.members[address]; found {
			node.Lance.Store(&LanceEndpoint{Port: port, TLS: tls})
		}
	}
}

// SetS3Endpoint records the URL a registered S3 gateway serves the S3 API on.
func (cluster *Cluster) SetS3Endpoint(ns string, address pb.ServerAddress, endpoint string) {
	g := cluster.s3Groups
	g.RLock()
	defer g.RUnlock()
	if m := g.getGroupMembers(FilerGroupName(ns), false); m != nil {
		if node, found := m.members[address]; found {
			node.S3Endpoint.Store(&endpoint)
		}
	}
}

// SetS3Port records the port a registered S3 gateway itself serves the S3 API on.
func (cluster *Cluster) SetS3Port(ns string, address pb.ServerAddress, port uint32, tls bool) {
	g := cluster.s3Groups
	g.RLock()
	defer g.RUnlock()
	if m := g.getGroupMembers(FilerGroupName(ns), false); m != nil {
		if node, found := m.members[address]; found {
			node.S3Port.Store(&S3Port{Port: port, TLS: tls})
		}
	}
}

func (node *ClusterNode) GetS3Port() S3Port {
	if port := node.S3Port.Load(); port != nil {
		return *port
	}
	return S3Port{}
}

func (node *ClusterNode) GetLance() LanceEndpoint {
	if lance := node.Lance.Load(); lance != nil {
		return *lance
	}
	return LanceEndpoint{}
}

func (node *ClusterNode) GetS3Endpoint() string {
	if endpoint := node.S3Endpoint.Load(); endpoint != nil {
		return *endpoint
	}
	return ""
}
