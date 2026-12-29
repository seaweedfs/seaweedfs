package topology

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

/*
This package is created to resolve these replica placement issues:
1. growth factor for each replica level, e.g., add 10 volumes for 1 copy, 20 volumes for 2 copies, 30 volumes for 3 copies
2. in time of tight storage, how to reduce replica level
3. optimizing for hot data on faster disk, cold data on cheaper storage,
4. volume allocation for each bucket
*/

type VolumeGrowRequest struct {
	Option *VolumeGrowOption
	Count  uint32
	Force  bool
	Reason string
}

func (vg *VolumeGrowRequest) Equals(req *VolumeGrowRequest) bool {
	a, b := *vg.Option, *req.Option
	a.collection, a.deletesSeen = nil, 0
	b.collection, b.deletesSeen = nil, 0
	return reflect.DeepEqual(a, b) && vg.Count == req.Count && vg.Force == req.Force
}

const DefaultReservationTimeout = 5 * time.Minute

type volumeGrowthStrategy struct {
	Copy1Count         uint32
	Copy2Count         uint32
	Copy3Count         uint32
	CopyOtherCount     uint32
	Threshold          float64
	ReservationTimeout time.Duration
}

func (s *volumeGrowthStrategy) GetReservationTimeout() time.Duration {
	if s != nil && s.ReservationTimeout > 0 {
		return s.ReservationTimeout
	}
	return DefaultReservationTimeout
}

var (
	VolumeGrowStrategy = volumeGrowthStrategy{
		Copy1Count:         7,
		Copy2Count:         6,
		Copy3Count:         3,
		CopyOtherCount:     1,
		Threshold:          0.9,
		ReservationTimeout: DefaultReservationTimeout,
	}
)

type VolumeGrowOption struct {
	// layoutLoad is set only during one grow request: the writable
	// volumes of the layout being grown on each data node. See lessLoaded.
	layoutLoad map[*DataNode]int
	// refused holds the data nodes that refused an allocation earlier in the
	// same grow request; they offer no free slots for the rest of it.
	refused map[*DataNode]bool
	// collection is the collection the grow request started in, so a delete
	// of it stops the request instead of the request recreating it.
	collection *Collection
	// deletesSeen is Topology.deletes when collection was resolved.
	deletesSeen uint64

	Collection         string                        `json:"collection,omitempty"`
	ReplicaPlacement   *super_block.ReplicaPlacement `json:"replication,omitempty"`
	Ttl                *needle.TTL                   `json:"ttl,omitempty"`
	DiskType           types.DiskType                `json:"disk,omitempty"`
	Preallocate        int64                         `json:"preallocate,omitempty"`
	DataCenter         string                        `json:"dataCenter,omitempty"`
	Rack               string                        `json:"rack,omitempty"`
	DataNode           string                        `json:"dataNode,omitempty"`
	MemoryMapMaxSizeMb uint32                        `json:"memoryMapMaxSizeMb,omitempty"`
	Version            uint32                        `json:"version,omitempty"`
}

type VolumeGrowth struct {
	accessLock sync.Mutex
}

// VolumeGrowReservation tracks capacity reservations for a volume creation operation
type VolumeGrowReservation struct {
	servers        []*DataNode
	reservationIds []string
	diskType       types.DiskType
}

// releaseAllReservations releases all reservations in this volume grow operation
func (vgr *VolumeGrowReservation) releaseAllReservations() {
	for i, server := range vgr.servers {
		if i < len(vgr.reservationIds) && vgr.reservationIds[i] != "" {
			server.ReleaseReservedCapacity(vgr.reservationIds[i])
		}
	}
}

func (o *VolumeGrowOption) String() string {
	blob, _ := json.Marshal(o)
	return string(blob)
}

func NewDefaultVolumeGrowth() *VolumeGrowth {
	return &VolumeGrowth{}
}

// VolumeGrowthCountForCopies returns the configured number of logical volumes
// to create at once for a given replica copy count (master.volume_growth.copy_N).
func VolumeGrowthCountForCopies(copyCount int) uint32 {
	switch copyCount {
	case 1:
		return VolumeGrowStrategy.Copy1Count
	case 2:
		return VolumeGrowStrategy.Copy2Count
	case 3:
		return VolumeGrowStrategy.Copy3Count
	default:
		return VolumeGrowStrategy.CopyOtherCount
	}
}

// one replication type may need rp.GetCopyCount() actual volumes
// given copyCount, how many logical volumes to create
func (vg *VolumeGrowth) findVolumeCount(copyCount int) (count uint32) {
	return VolumeGrowthCountForCopies(copyCount)
}

func (vg *VolumeGrowth) AutomaticGrowByType(option *VolumeGrowOption, grpcDialOption grpc.DialOption, topo *Topology, targetCount uint32) (result []*master_pb.VolumeLocation, err error) {
	if targetCount == 0 {
		targetCount = vg.findVolumeCount(option.ReplicaPlacement.GetCopyCount())
	}
	result, err = vg.GrowByCountAndType(grpcDialOption, targetCount, option, topo)
	// result only holds fully created volumes; degraded ones have fewer
	// locations than the placement's copy count.
	if len(result) > 0 {
		return result, nil
	}
	return result, err
}
func (vg *VolumeGrowth) GrowByCountAndType(grpcDialOption grpc.DialOption, targetCount uint32, option *VolumeGrowOption, topo *Topology) (result []*master_pb.VolumeLocation, err error) {
	// Taken before waiting for the lock, or by the assign that queued this
	// request: a delete that lands in between stops it as well.
	collection, deletesSeen := option.collection, option.deletesSeen
	if collection == nil {
		deletesSeen = topo.deletes.Load()
		collection = topo.getOrCreateCollection(option.Collection)
	}
	vg.accessLock.Lock()
	defer vg.accessLock.Unlock()

	// findAndGrow scans the layout for its load once per request, after
	// warmup, and adds each volume it creates, so the scan does not hold the
	// layout's lock, which assigns need, once per volume. The copy keeps that
	// load out of the caller's option.
	placed := *option
	placed.layoutLoad = nil
	placed.refused = nil
	placed.collection = collection
	placed.deletesSeen = deletesSeen
	option = &placed
	retries := 0
	for i := uint32(0); i < targetCount; i++ {
		res, e := vg.findAndGrow(grpcDialOption, topo, option)
		if e == nil {
			result = append(result, res...)
			stats.MasterVolumeCreationCounter.WithLabelValues("success").Inc()
			continue
		}
		stats.MasterVolumeCreationCounter.WithLabelValues("failure").Inc()
		// A server that refused the allocation is left out of the next
		// attempt, so it places the volume elsewhere if it can.
		var refused *allocateError
		if errors.As(e, &refused) && retries < maxAllocateRetries {
			retries++
			i--
			continue
		}
		glog.V(0).Infof("create %d volume, created %d: %v", targetCount, len(result), e)
		return result, e
	}
	return
}

// maxAllocateRetries bounds how many refused allocations one grow request
// retries on other servers.
const maxAllocateRetries = 3

// allocateError is a volume allocation that one server refused.
type allocateError struct {
	server *DataNode
	err    error
}

func (e *allocateError) Error() string { return e.err.Error() }

func (e *allocateError) Unwrap() error { return e.err }

func (vg *VolumeGrowth) findAndGrow(grpcDialOption grpc.DialOption, topo *Topology, option *VolumeGrowOption) (result []*master_pb.VolumeLocation, err error) {
	// Wait for warmup to complete before searching for slots so the
	// topology has all volume servers registered.
	for topo.IsWarmingUp() {
		glog.V(0).Infof("wait for volume servers to join back")
		time.Sleep(topo.WarmupDuration() / WarmupPulseMultiplier / 2)
	}
	if !topo.lockForGrowth(option) {
		return nil, fmt.Errorf("collection %q is being deleted", option.Collection)
	}
	defer option.collection.unlockForGrowth()
	if option.layoutLoad == nil {
		option.layoutLoad = option.withLayoutLoad(topo).layoutLoad
	}

	servers, reservation, e := vg.findEmptySlotsForOneVolume(topo, option, true) // use reservations
	if e != nil && len(option.refused) > 0 {
		// Only servers that refused are left, so try them again.
		retry := *option
		retry.refused = nil
		servers, reservation, e = vg.findEmptySlotsForOneVolume(topo, &retry, true)
	}
	var degraded *super_block.ReplicaPlacement
	if e != nil {
		if s, r, rp, ok := vg.findDegradedSlots(topo, option); ok {
			servers, reservation, degraded, e = s, r, rp, nil
		}
	}
	if e != nil {
		return nil, e
	}
	// Ensure reservations are released if anything goes wrong
	defer func() {
		if err != nil && reservation != nil {
			reservation.releaseAllReservations()
		}
	}()
	vid, raftErr := topo.NextVolumeId()
	if raftErr != nil {
		return nil, raftErr
	}
	if degraded != nil {
		// Flag before grow registers the volume, so it turns writable with
		// the copies it gets; the super block keeps the requested placement.
		vl := topo.GetVolumeLayout(option.Collection, option.ReplicaPlacement, option.Ttl, option.DiskType)
		vl.markDegraded(vid, servers)
		topo.degradedGrown.Store(true)
		defer func() {
			if err != nil {
				vl.unmarkDegraded(vid)
			}
		}()
		glog.V(0).Infof("topology cannot hold replication %s: growing volume %d with %d copies (%s)", option.ReplicaPlacement, vid, len(servers), degraded)
	}
	if err = vg.grow(grpcDialOption, topo, vid, option, reservation, servers...); err == nil {
		for _, server := range servers {
			if option.layoutLoad != nil {
				option.layoutLoad[server]++
			}
			result = append(result, &master_pb.VolumeLocation{
				Url:        server.Url(),
				PublicUrl:  server.PublicUrl,
				DataCenter: server.GetDataCenterId(),
				GrpcPort:   uint32(server.GrpcPort),
				NewVids:    []uint32{uint32(vid)},
			})
		}
	} else if refused := (*allocateError)(nil); errors.As(err, &refused) {
		if option.refused == nil {
			option.refused = make(map[*DataNode]bool)
		}
		option.refused[refused.server] = true
	}
	return
}

// 1. find the main data node
// 1.1 collect all data nodes that have 1 slots
// 2.2 collect all racks that have rp.SameRackCount+1
// 2.2 collect all data centers that have DiffRackCount+rp.SameRackCount+1
// 2. find rest data nodes
// If useReservations is true, reserves capacity on each server and returns reservation info
func (vg *VolumeGrowth) findEmptySlotsForOneVolume(topo *Topology, option *VolumeGrowOption, useReservations bool) (servers []*DataNode, reservation *VolumeGrowReservation, err error) {
	if option.layoutLoad == nil {
		option = option.withLayoutLoad(topo)
	}

	//find main datacenter and other data centers
	rp := option.ReplicaPlacement

	// Track tentative reservations to make the process atomic
	var tentativeReservation *VolumeGrowReservation

	// Select appropriate functions based on useReservations flag
	var availableSpaceFunc func(Node, *VolumeGrowOption) int64
	var reserveOneVolumeFunc func(Node, int64, *VolumeGrowOption) (*DataNode, error)

	if useReservations {
		// Initialize tentative reservation tracking
		tentativeReservation = &VolumeGrowReservation{
			servers:        make([]*DataNode, 0),
			reservationIds: make([]string, 0),
			diskType:       option.DiskType,
		}

		// For reservations, we make actual reservations during node selection
		availableSpaceFunc = func(node Node, option *VolumeGrowOption) int64 {
			return node.AvailableSpaceForReservation(option)
		}
		reserveOneVolumeFunc = func(node Node, r int64, option *VolumeGrowOption) (*DataNode, error) {
			return node.ReserveOneVolumeForReservation(r, option)
		}
	} else {
		availableSpaceFunc = func(node Node, option *VolumeGrowOption) int64 {
			return node.AvailableSpaceFor(option)
		}
		reserveOneVolumeFunc = func(node Node, r int64, option *VolumeGrowOption) (*DataNode, error) {
			return node.ReserveOneVolume(r, option)
		}
	}

	// Ensure cleanup of partial reservations on error
	defer func() {
		if err != nil && tentativeReservation != nil {
			tentativeReservation.releaseAllReservations()
		}
	}()
	// freeDataNodes counts the rack's data nodes with a free slot, and tells
	// whether the preferred data node is one of them.
	freeDataNodes := func(rack Node) (count int, hasPreferred bool) {
		hasPreferred = option.DataNode == ""
		for _, n := range rack.Children() {
			if availableSpaceFunc(n, option) >= 1 {
				count++
				hasPreferred = hasPreferred || n.Id() == NodeId(option.DataNode)
			}
		}
		return
	}

	mainDataCenter, otherDataCenters, dc_err := topo.PickNodesByWeight(rp.DiffDataCenterCount+1, option, func(node Node) error {
		if option.DataCenter != "" && node.IsDataCenter() && node.Id() != NodeId(option.DataCenter) {
			return fmt.Errorf("Not matching preferred data center:%s", option.DataCenter)
		}
		if len(node.Children()) < rp.DiffRackCount+1 {
			return fmt.Errorf("Only has %d racks, not enough for %d.", len(node.Children()), rp.DiffRackCount+1)
		}
		if availableSpaceFunc(node, option) < int64(rp.DiffRackCount+rp.SameRackCount+1) {
			return fmt.Errorf("Free:%d < Expected:%d", availableSpaceFunc(node, option), rp.DiffRackCount+rp.SameRackCount+1)
		}
		possibleRacksCount, possibleMainRacksCount := 0, 0
		for _, rack := range node.Children() {
			possibleDataNodesCount, hasPreferredDataNode := freeDataNodes(rack)
			if possibleDataNodesCount >= 1 {
				possibleRacksCount++
			}
			// the preferred rack and data node bind the main rack
			if possibleDataNodesCount >= rp.SameRackCount+1 && hasPreferredDataNode &&
				(option.Rack == "" || rack.Id() == NodeId(option.Rack)) {
				possibleMainRacksCount++
			}
		}
		if possibleMainRacksCount == 0 {
			if option.Rack != "" || option.DataNode != "" {
				return fmt.Errorf("No rack has %d free data nodes for preferred rack:%s data node:%s", rp.SameRackCount+1, option.Rack, option.DataNode)
			}
			return fmt.Errorf("No rack has %d free data nodes.", rp.SameRackCount+1)
		}
		if possibleRacksCount < rp.DiffRackCount+1 {
			return fmt.Errorf("Only has %d racks with a free data node, not enough for %d.", possibleRacksCount, rp.DiffRackCount+1)
		}
		return nil
	})
	if dc_err != nil {
		return nil, nil, dc_err
	}

	//find main rack and other racks
	mainRack, otherRacks, rackErr := mainDataCenter.(*DataCenter).PickNodesByWeight(rp.DiffRackCount+1, option, func(node Node) error {
		if option.Rack != "" && node.IsRack() && node.Id() != NodeId(option.Rack) {
			return fmt.Errorf("Not matching preferred rack:%s", option.Rack)
		}
		if availableSpaceFunc(node, option) < int64(rp.SameRackCount+1) {
			return fmt.Errorf("Free:%d < Expected:%d", availableSpaceFunc(node, option), rp.SameRackCount+1)
		}
		if len(node.Children()) < rp.SameRackCount+1 {
			// a bit faster way to test free racks
			return fmt.Errorf("Only has %d data nodes, not enough for %d.", len(node.Children()), rp.SameRackCount+1)
		}
		possibleDataNodesCount, hasPreferredDataNode := freeDataNodes(node)
		if !hasPreferredDataNode {
			return fmt.Errorf("Not matching preferred data node:%s", option.DataNode)
		}
		if possibleDataNodesCount < rp.SameRackCount+1 {
			return fmt.Errorf("Only has %d data nodes with a slot, not enough for %d.", possibleDataNodesCount, rp.SameRackCount+1)
		}
		return nil
	})
	if rackErr != nil {
		return nil, nil, rackErr
	}

	//find main server and other servers
	mainServer, otherServers, serverErr := mainRack.(*Rack).PickNodesByWeight(rp.SameRackCount+1, option, func(node Node) error {
		if option.DataNode != "" && node.IsDataNode() && node.Id() != NodeId(option.DataNode) {
			return fmt.Errorf("Not matching preferred data node:%s", option.DataNode)
		}

		if useReservations {
			// For reservations, atomically check and reserve capacity
			if node.IsDataNode() {
				reservationId, success := node.TryReserveCapacity(option.DiskType, 1)
				if !success {
					return fmt.Errorf("Cannot reserve capacity on node %s", node.Id())
				}
				// Track the reservation for later cleanup if needed
				tentativeReservation.servers = append(tentativeReservation.servers, node.(*DataNode))
				tentativeReservation.reservationIds = append(tentativeReservation.reservationIds, reservationId)
			} else if availableSpaceFunc(node, option) < 1 {
				return fmt.Errorf("Free:%d < Expected:%d", availableSpaceFunc(node, option), 1)
			}
		} else if availableSpaceFunc(node, option) < 1 {
			return fmt.Errorf("Free:%d < Expected:%d", availableSpaceFunc(node, option), 1)
		}
		return nil
	})
	if serverErr != nil {
		return nil, nil, serverErr
	}

	servers = append(servers, mainServer.(*DataNode))
	for _, server := range otherServers {
		servers = append(servers, server.(*DataNode))
	}
	for _, rack := range otherRacks {
		available := availableSpaceFunc(rack, option)
		if available <= 0 {
			return servers, nil, fmt.Errorf("no available capacity in rack %s", rack.Id())
		}
		r := rand.Int64N(available)
		if server, e := reserveOneVolumeFunc(rack, r, option); e == nil {
			servers = append(servers, server)

			// If using reservations, also make a reservation on the selected server
			if useReservations {
				reservationId, success := server.TryReserveCapacity(option.DiskType, 1)
				if !success {
					return servers, nil, fmt.Errorf("failed to reserve capacity on server %s from other rack", server.Id())
				}
				tentativeReservation.servers = append(tentativeReservation.servers, server)
				tentativeReservation.reservationIds = append(tentativeReservation.reservationIds, reservationId)
			}
		} else {
			return servers, nil, e
		}
	}
	for _, datacenter := range otherDataCenters {
		available := availableSpaceFunc(datacenter, option)
		if available <= 0 {
			return servers, nil, fmt.Errorf("no available capacity in data center %s", datacenter.Id())
		}
		r := rand.Int64N(available)
		if server, e := reserveOneVolumeFunc(datacenter, r, option); e == nil {
			servers = append(servers, server)

			// If using reservations, also make a reservation on the selected server
			if useReservations {
				reservationId, success := server.TryReserveCapacity(option.DiskType, 1)
				if !success {
					return servers, nil, fmt.Errorf("failed to reserve capacity on server %s from other datacenter", server.Id())
				}
				tentativeReservation.servers = append(tentativeReservation.servers, server)
				tentativeReservation.reservationIds = append(tentativeReservation.reservationIds, reservationId)
			}
		} else {
			return servers, nil, e
		}
	}

	// If reservations were made, return the tentative reservation
	if useReservations && tentativeReservation != nil {
		reservation = tentativeReservation
		glog.V(1).Infof("Successfully reserved capacity on %d servers for volume creation", len(servers))
	}

	return servers, reservation, nil
}

// grow creates volumes on the provided servers, optionally managing capacity reservations
func (vg *VolumeGrowth) grow(grpcDialOption grpc.DialOption, topo *Topology, vid needle.VolumeId, option *VolumeGrowOption, reservation *VolumeGrowReservation, servers ...*DataNode) (growErr error) {
	var createdVolumes []storage.VolumeInfo
	for _, server := range servers {
		if err := AllocateVolume(server, grpcDialOption, vid, option); err == nil {
			createdVolumes = append(createdVolumes, storage.VolumeInfo{
				Id:               vid,
				Size:             0,
				Collection:       option.Collection,
				ReplicaPlacement: option.ReplicaPlacement,
				Ttl:              option.Ttl,
				Version:          needle.Version(option.Version),
				DiskType:         option.DiskType.String(),
				ModifiedAtSecond: time.Now().Unix(),
			})
			glog.V(0).Infof("Created Volume %d on %s", vid, server.NodeImpl.String())
		} else {
			glog.Warningf("Failed to assign volume %d on %s: %v", vid, server.NodeImpl.String(), err)
			growErr = &allocateError{server: server, err: fmt.Errorf("failed to assign volume %d on %s: %v", vid, server.NodeImpl.String(), err)}
			break
		}
	}

	if growErr == nil {
		for i, vi := range createdVolumes {
			server := servers[i]
			server.AddProvisionalVolume(vi)
			topo.RegisterVolumeLayout(vi, server)
			glog.V(0).Infof("Registered Volume %d on %s", vid, server.NodeImpl.String())
		}
		// Release reservations on success since volumes are now registered
		if reservation != nil {
			reservation.releaseAllReservations()
		}
	} else {
		// cleaning up created volume replicas
		for i, vi := range createdVolumes {
			server := servers[i]
			if err := DeleteVolume(server, grpcDialOption, vi.Id); err != nil {
				glog.Warningf("Failed to clean up volume %d on %s", vid, server.NodeImpl.String())
			}
		}
		// Reservations will be released by the caller in case of failure
	}

	return growErr
}
