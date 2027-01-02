package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/cluster"

	"github.com/seaweedfs/seaweedfs/weed/cluster/maintenance"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/server/constants"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// A volume moved between the node's disks appears in both lists, and clients
// apply additions before deletions, so passing the removal on would drop a
// location that is still good. Not HasVolumesById, which answers for ec shards
// too: clients hold those separately and prefer the normal location, so a
// replica that became ec shards has to be reported gone.
func shouldBroadcastVolumeRemoval(dn *topology.DataNode, vid needle.VolumeId) bool {
	_, err := dn.GetVolumesById(vid)
	return err != nil
}

// heartbeatResponse carries the options a volume server takes from every
// response it receives. A response that left them out would be read as the
// master turning them off, so anything sent mid-stream has to start here.
func (ms *MasterServer) heartbeatResponse() *master_pb.HeartbeatResponse {
	return &master_pb.HeartbeatResponse{
		VolumeSizeLimit: uint64(ms.option.VolumeSizeLimitMB) * 1024 * 1024,
		Preallocate:     ms.preallocateSize > 0,
		MaxVolumeId:     uint32(ms.Topo.GetMaxVolumeId()),
		TopologyId:      ms.Topo.GetTopologyId(),
		PulsePeriodMs:   uint32(masterPulsePeriod / time.Millisecond),
	}
}

// RegisterUuids returns the data node of heartbeat's volume server with its
// directories recorded, or the directories another node has already loaded.
func (ms *MasterServer) RegisterUuids(heartbeat *master_pb.Heartbeat, rack *topology.Rack) (dn *topology.DataNode, duplicated_uuids []string, err error) {
	ms.Topo.UuidAccessLock.Lock()
	defer ms.Topo.UuidAccessLock.Unlock()
	if ms.Topo.UuidMap == nil {
		ms.Topo.UuidMap = make(map[*topology.DataNode][][]string)
	}
	reconnected := reconnectedNode(heartbeat, rack)
	// find whether new uuid exists
	for node, v := range ms.Topo.UuidMap {
		if node == reconnected {
			continue
		}
		for _, id := range heartbeat.LocationUuids {
			if slices.ContainsFunc(v, func(uuids []string) bool { return slices.Contains(uuids, id) }) {
				duplicated_uuids = append(duplicated_uuids, id)
				glog.Errorf("directory of %s on %s has been loaded", id, node.Url())
			}
		}
	}
	if len(duplicated_uuids) > 0 {
		return nil, duplicated_uuids, errors.New("volume: Duplicated volume directories were loaded")
	}

	dn = rack.GetOrCreateDataNode(heartbeat.Ip, int(heartbeat.Port), int(heartbeat.GrpcPort), heartbeat.PublicUrl, heartbeat.Id, heartbeat.MaxVolumeCounts)
	ms.Topo.UuidMap[dn] = append(ms.Topo.UuidMap[dn], heartbeat.LocationUuids)
	glog.V(0).Infof("found new uuid:%v %v", dn.Url(), heartbeat.LocationUuids)
	return dn, nil, nil
}

// reconnectedNode returns the data node that heartbeat registers again, or nil.
// A server restarted under another id, address, data center or rack is not one:
// its directories stay the old node's until that node's stream ends.
func reconnectedNode(heartbeat *master_pb.Heartbeat, rack *topology.Rack) *topology.DataNode {
	dn := rack.FindDataNodeById(util.GetVolumeServerId(heartbeat.Id, heartbeat.Ip, int(heartbeat.Port)))
	if dn == nil {
		// a node still named by its address takes on the id the server now sends
		dn = rack.FindDataNodeById(util.JoinHostPort(heartbeat.Ip, int(heartbeat.Port)))
	}
	if dn == nil || !dn.MatchLocation(heartbeat.Ip, int(heartbeat.Port)) {
		return nil
	}
	return dn
}

// UnRegisterUuids drops the directories one stream of dn registered. Those of
// its other streams stay.
func (ms *MasterServer) UnRegisterUuids(dn *topology.DataNode, uuids []string) {
	ms.Topo.UuidAccessLock.Lock()
	defer ms.Topo.UuidAccessLock.Unlock()
	registered := ms.Topo.UuidMap[dn]
	if i := slices.IndexFunc(registered, func(v []string) bool { return slices.Equal(v, uuids) }); i >= 0 {
		registered = slices.Delete(registered, i, i+1)
	}
	if len(registered) > 0 {
		ms.Topo.UuidMap[dn] = registered
		return
	}
	delete(ms.Topo.UuidMap, dn)
	glog.V(0).Infof("remove volume server %v, online volume servers: %d", dn.Url(), len(ms.Topo.UuidMap))
}

// announceVolume records vid on the broadcast message. A remote-tier volume
// goes on both lists: RemoteVids carries the classification, and NewVids keeps
// a client too old to read RemoteVids from losing the volume altogether during
// a rolling upgrade.
func announceVolume(message *master_pb.VolumeLocation, vid uint32, isRemote, isReadOnly, readOnlyCanDelete bool) {
	message.NewVids = append(message.NewVids, vid)
	if isRemote {
		message.RemoteVids = append(message.RemoteVids, vid)
	}
	if isReadOnly {
		message.ReadOnlyVids = append(message.ReadOnlyVids, vid)
		if readOnlyCanDelete {
			message.ReadOnlyCanDeleteVids = append(message.ReadOnlyCanDeleteVids, vid)
		}
	}
}

// reportsPriorClusterState tells whether a heartbeat could come from a server
// still carrying cluster state from before this leader's term: it holds a
// volume or shard id above the bound this master has issued, has seen a
// higher volume id bound, or last synced with a different topology id.
// Echoes of this term's own allocations stay under the bound and do not count.
func reportsPriorClusterState(heartbeat *master_pb.Heartbeat, topologyId string, bound needle.VolumeId) bool {
	if needle.VolumeId(heartbeat.MaxVolumeIdSeen) > bound ||
		(heartbeat.LastSeenTopologyId != "" && heartbeat.LastSeenTopologyId != topologyId) {
		return true
	}
	unissued := func(id uint32) bool { return needle.VolumeId(id) > bound }
	for _, v := range heartbeat.Volumes {
		if unissued(v.Id) {
			return true
		}
	}
	for _, v := range heartbeat.NewVolumes {
		if unissued(v.Id) {
			return true
		}
	}
	for _, v := range heartbeat.ChangedVolumes {
		if unissued(v.Id) {
			return true
		}
	}
	for _, v := range heartbeat.DeletedVolumes {
		if unissued(v.Id) {
			return true
		}
	}
	for _, s := range heartbeat.EcShards {
		if unissued(s.Id) {
			return true
		}
	}
	for _, s := range heartbeat.NewEcShards {
		if unissued(s.Id) {
			return true
		}
	}
	for _, s := range heartbeat.DeletedEcShards {
		if unissued(s.Id) {
			return true
		}
	}
	return false
}

// masterPulsePeriod is how often a leading master pulses each client stream
// (KeepConnected) and each volume server stream (SendHeartbeat):
// constants.MasterPulsePeriod, a variable for tests.
var masterPulsePeriod = constants.MasterPulsePeriod

// heartbeatSender serializes the sends on a SendHeartbeat stream, so that a
// pulse can go out while SendHeartbeat is busy applying a heartbeat.
type heartbeatSender struct {
	stream master_pb.Seaweed_SendHeartbeatServer
	mu     sync.Mutex
	stop   chan struct{}
	pulsed chan struct{} // closed once the pulse has stopped; nil without one
}

// heartbeatSenderCloseWait bounds how long close waits for a pulse to stop.
var heartbeatSenderCloseWait = time.Second

func newHeartbeatSender(stream master_pb.Seaweed_SendHeartbeatServer) *heartbeatSender {
	return &heartbeatSender{stream: stream, stop: make(chan struct{})}
}

func (s *heartbeatSender) send(resp *master_pb.HeartbeatResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stream.Send(resp)
}

// sendBuilt builds the response under the send lock, so that it is never
// older than one sent before it: a stale topology id would reach the volume
// server, which reports it back as a mismatch. Nothing is sent once close has
// begun.
func (s *heartbeatSender) sendBuilt(build func() *master_pb.HeartbeatResponse) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.stop:
		return errHeartbeatSenderClosed
	default:
	}
	if resp := build(); resp != nil {
		return s.stream.Send(resp)
	}
	return nil
}

var errHeartbeatSenderClosed = errors.New("heartbeat stream closed")

// pulse sends what response returns every period until close, skipping a
// period when it returns nil. Applying a heartbeat can wait on topology locks
// for a long time while many volume servers register at once, after a master
// takes over, so the pulse cannot wait for it: a volume server would take the
// busy leader for a stopped one, and send its whole volume list again to it.
// Called at most once per stream, from SendHeartbeat.
func (s *heartbeatSender) pulse(period time.Duration, response func() *master_pb.HeartbeatResponse) {
	s.pulsed = make(chan struct{})
	go func() {
		defer close(s.pulsed)
		ticker := time.NewTicker(period)
		defer ticker.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-ticker.C:
			}
			if err := s.sendBuilt(response); err != nil {
				return
			}
		}
	}()
}

// close stops the pulse, and waits for a pulse being sent so that none goes
// out once SendHeartbeat has returned. It does not wait for long: a send held
// by gRPC flow control (a volume server that stopped reading) fails only
// once the stream ends, and the stream ends only when SendHeartbeat returns.
func (s *heartbeatSender) close() {
	close(s.stop)
	if s.pulsed == nil {
		return
	}
	select {
	case <-s.pulsed:
	case <-time.After(heartbeatSenderCloseWait):
	}
}

// volumeHeartbeatTimeout is how long SendHeartbeat waits for the next
// heartbeat before it ends the stream and unregisters the volume server.
var volumeHeartbeatTimeout = 3 * constants.VolumePulsePeriod

// heartbeatReceiver returns a function that receives the next heartbeat from
// stream, or fails with DeadlineExceeded once none has arrived for timeout,
// and a function that releases the receiving goroutine. A volume server sends
// a heartbeat every VolumePulsePeriod. One that goes silent without closing
// its connection (a hung host, a network partition) leaves Recv blocked until
// gRPC keepalive closes the connection, which takes 80 s or more, and until
// then the master keeps assigning writes to its volumes.
func heartbeatReceiver(stream master_pb.Seaweed_SendHeartbeatServer, timeout time.Duration) (recv func() (*master_pb.Heartbeat, error), stop func()) {
	type received struct {
		heartbeat *master_pb.Heartbeat
		err       error
	}
	ch := make(chan received)
	done := make(chan struct{})
	go func() {
		for {
			heartbeat, err := stream.Recv()
			select {
			case ch <- received{heartbeat, err}:
			case <-done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	recv = func() (*master_pb.Heartbeat, error) {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case r := <-ch:
			return r.heartbeat, r.err
		case <-timer.C:
			return nil, status.Errorf(codes.DeadlineExceeded, "no heartbeat for %v", timeout)
		}
	}
	return recv, func() { close(done) }
}

func (ms *MasterServer) SendHeartbeat(stream master_pb.Seaweed_SendHeartbeatServer) error {
	var dn *topology.DataNode
	var uuids []string // what this stream registered for dn
	recv, stopRecv := heartbeatReceiver(stream, volumeHeartbeatTimeout)
	defer stopRecv()

	defer func() {
		if dn != nil {
			ms.heartbeatRegistrationLock.Lock()
			defer ms.heartbeatRegistrationLock.Unlock()
			ms.UnRegisterUuids(dn, uuids)
			if remaining := dn.Counter.Add(-1); remaining > 0 {
				glog.V(0).Infof("disconnect phantom volume server %s:%d remaining %d", dn.Ip, dn.Port, remaining)
				return
			}

			message := &master_pb.VolumeLocation{
				DataCenter: dn.GetDataCenterId(),
				Url:        dn.Url(),
				PublicUrl:  dn.PublicUrl,
				GrpcPort:   uint32(dn.GrpcPort),
			}
			volumes, ecShards := dn.GetVolumes(), dn.GetEcShards()

			// Registration shares this lock through reference acquisition, so
			// no reconnect can reuse this node while it is being detached.
			ms.Topo.UnRegisterDataNode(dn)
			glog.V(0).Infof("unregister disconnected volume server %s:%d", dn.Ip, dn.Port)

			for _, s := range ecShards {
				message.DeletedEcVids = append(message.DeletedEcVids, uint32(s.VolumeId))
			}
			if ms.Topo.IsLeader() {
				ms.broadcastNodeChanges(message, dn, volumes)
			}
		}
	}()

	sender := newHeartbeatSender(stream)
	defer sender.close()

	var echoedVid needle.VolumeId
	var echoedTopoId string
	for {
		heartbeat, err := recv()
		if err != nil {
			// Graceful shutdown on either side cancels the stream; don't warn.
			canceled := errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled
			switch {
			case canceled && dn != nil:
				glog.V(1).Infof("SendHeartbeat.Recv server %s:%d canceled: %v", dn.Ip, dn.Port, err)
			case canceled:
				glog.V(1).Infof("SendHeartbeat.Recv canceled: %v", err)
			case dn != nil:
				glog.Warningf("SendHeartbeat.Recv server %s:%d : %v", dn.Ip, dn.Port, err)
			default:
				glog.Warningf("SendHeartbeat.Recv: %v", err)
			}
			stats.MasterReceivedHeartbeatCounter.WithLabelValues("error").Inc()
			return err
		}

		if !ms.Topo.IsLeader() {
			// tell the volume servers about the leader we know of right now, so
			// that a follower without one hands the heartbeat back immediately
			// instead of holding it through an election
			newLeader, err := ms.Topo.MaybeLeader()
			if err != nil || newLeader == "" {
				glog.V(1).Infof("SendHeartbeat find leader: %v", err)
				return raft.NotLeaderError
			}
			if err := sender.send(&master_pb.HeartbeatResponse{
				Leader: string(newLeader),
			}); err != nil {
				if dn != nil {
					glog.Warningf("SendHeartbeat.Send response to %s:%d %v", dn.Ip, dn.Port, err)
				} else {
					glog.Warningf("SendHeartbeat.Send response %v", err)
				}
				return err
			}
			continue
		}

		if dn == nil {
			// An unregistered heartbeat carries no address to admit; under
			// the pinned single reporter it can never be the embedded one,
			// so it must not move allocation or topology state either.
			addr := ""
			if heartbeat.Ip != "" {
				addr = util.JoinHostPort(heartbeat.Ip, int(heartbeat.Port))
			}
			if !ms.Topo.AdmitVolumeReporter(addr) {
				err := fmt.Errorf("volume server %s rejected: this master admits a single volume-server reporter", addr)
				glog.Warningf("SendHeartbeat: %v", err)
				return err
			}
		}
		// The leader change this heartbeat's lists are applied under: they
		// count only for its warm-up.
		warmupTerm := ms.Topo.WarmupTerm()
		priorState := reportsPriorClusterState(heartbeat, ms.Topo.GetTopologyId(), ms.Topo.GetMaxVolumeId())
		if (dn == nil && heartbeat.Ip != "") || priorState {
			ms.Topo.NoteAllocationEvidence()
		}
		reporter := util.JoinHostPort(heartbeat.Ip, int(heartbeat.Port))
		if dn != nil {
			reporter = dn.Url()
		}
		// Only a volume report tells the largest needle id. A delta, an EC list
		// or a bare address must not count as the server's first report of it.
		if heartbeat.MaxFileKey > 0 || heartbeat.VolumeDigest != nil || len(heartbeat.Volumes) > 0 || heartbeat.HasNoVolumes {
			ms.Topo.ReportMaxFileKey(reporter, heartbeat.MaxFileKey)
		}
		ms.Topo.UpAdjustMaxVolumeId(needle.VolumeId(heartbeat.MaxVolumeIdSeen))
		// A HasNoVolumes report still carries the reporter's LastSeenTopologyId;
		// skipping it would let an EC-only veteran's stale id miss the mismatch
		// freeze before the hold release below.
		if len(heartbeat.Volumes) > 0 || heartbeat.HasNoVolumes {
			ms.Topo.CheckReportedTopologyId(heartbeat.LastSeenTopologyId)
		}
		if dn == nil {
			// Skip delta heartbeat for volume server versions  better than 3.28 https://github.com/seaweedfs/seaweedfs/pull/3630
			if heartbeat.Ip == "" {
				continue
			} // ToDo must be removed after update major version
			dcName, rackName := ms.Topo.Configuration.Locate(heartbeat.Ip, heartbeat.DataCenter, heartbeat.Rack)
			dc := ms.Topo.GetOrCreateDataCenter(dcName)
			rack := dc.GetOrCreateRack(rackName)
			ms.heartbeatRegistrationLock.Lock()
			registered, uuidlist, err := ms.RegisterUuids(heartbeat, rack)
			if err != nil {
				ms.heartbeatRegistrationLock.Unlock()
				if stream_err := sender.send(&master_pb.HeartbeatResponse{
					DuplicatedUuids: uuidlist,
				}); stream_err != nil {
					glog.Warningf("SendHeartbeat.Send DuplicatedDirectory response to %s:%d %v", heartbeat.Ip, heartbeat.Port, stream_err)
					return stream_err
				}
				return err
			}
			dn, uuids = registered, heartbeat.LocationUuids
			// Own a reference before assigning any fallible stream work to the
			// defer. A failed initial send releases only this stream's reference.
			dn.Counter.Add(1)
			ms.heartbeatRegistrationLock.Unlock()
			glog.V(0).Infof("added volume server %d: %v (id=%s, ip=%v:%d) %v", dn.Counter.Load(), dn.Id(), heartbeat.Id, heartbeat.GetIp(), heartbeat.GetPort(), heartbeat.LocationUuids)
			if ms.Topo.DefaultPlacementStandsOut(dcName, rackName) {
				glog.Warningf("volume server %v registered in data center %q rack %q while other volume servers name theirs; set -dataCenter and -rack on it", dn.Id(), dcName, rackName)
			}

			response := ms.heartbeatResponse()
			response.VolumeDigestSupported = true
			if err := sender.send(response); err != nil {
				glog.Warningf("SendHeartbeat.Send volume size to %s:%d %v", dn.Ip, dn.Port, err)
				return err
			}
			echoedVid, echoedTopoId = needle.VolumeId(response.MaxVolumeId), response.TopologyId
			stats.MasterReceivedHeartbeatCounter.WithLabelValues("dataNode").Inc()
			// Without a pulse a volume server could not tell this leader from
			// one that stopped answering (a stopped process, a hung host) until
			// gRPC keepalive gives up on the connection, more than a minute
			// later: a leader answers a heartbeat only when something changed.
			sender.pulse(masterPulsePeriod, func() *master_pb.HeartbeatResponse {
				if !ms.Topo.IsLeader() {
					return nil
				}
				return ms.heartbeatResponse()
			})
		}

		dn.ReportLock.Lock()
		dn.AdjustMaxVolumeCounts(heartbeat.MaxVolumeCounts)
		dn.AdjustDiskUsageBytes(heartbeat.DiskTotalBytes, heartbeat.DiskFreeBytes)
		dn.UpdateDiskTags(heartbeat.DiskTags)

		glog.V(4).Infof("master received heartbeat %v", heartbeat)
		stats.MasterReceivedHeartbeatCounter.WithLabelValues("total").Inc()
		dn.SetLastHeartbeat(time.Now())

		// Every heartbeat may carry the state, so a master that just took over
		// learns about a server already in maintenance from the first one.
		if heartbeat.State != nil && ms.Topo.SetDataNodeMaintenanceMode(dn, heartbeat.State.GetMaintenance()) {
			stats.MasterReceivedHeartbeatCounter.WithLabelValues("stateUpdates").Inc()
			glog.V(1).Infof("master sees state update from %s: %v", dn.Url(), heartbeat.State)
		}

		message := &master_pb.VolumeLocation{
			Url:        dn.Url(),
			PublicUrl:  dn.PublicUrl,
			DataCenter: dn.GetDataCenterId(),
			GrpcPort:   uint32(dn.GrpcPort),
		}
		var removed []storage.VolumeInfo
		var warmupReport topology.WarmupReport
		if len(heartbeat.NewVolumes) > 0 {
			stats.MasterReceivedHeartbeatCounter.WithLabelValues("newVolumes").Inc()
		}
		if len(heartbeat.DeletedVolumes) > 0 {
			stats.MasterReceivedHeartbeatCounter.WithLabelValues("deletedVolumes").Inc()
		}
		if len(heartbeat.NewVolumes) > 0 || len(heartbeat.DeletedVolumes) > 0 {
			// first, so the removals below see where the volumes ended up
			ms.Topo.IncrementalSyncDataNodeRegistration(heartbeat.NewVolumes, heartbeat.DeletedVolumes, dn)

			// process delta volume ids if exists for fast volume id updates
			for _, volInfo := range heartbeat.NewVolumes {
				// The short form carries no remote-storage name, so the volume
				// reads as local until a changed or full report names its tier.
				announceVolume(message, volInfo.Id, false, volInfo.ReadOnly, volInfo.ReadOnlyCanDelete)
			}
			for _, volInfo := range heartbeat.DeletedVolumes {
				if !shouldBroadcastVolumeRemoval(dn, needle.VolumeId(volInfo.Id)) {
					continue
				}
				removed = append(removed, storage.VolumeInfo{Id: needle.VolumeId(volInfo.Id), Collection: volInfo.Collection})
			}
		}

		if len(heartbeat.ChangedVolumes) > 0 {
			stats.MasterReceivedHeartbeatCounter.WithLabelValues("changedVolumes").Inc()
			for _, v := range ms.Topo.ApplyVolumeChanges(heartbeat.ChangedVolumes, dn) {
				// Changed volumes include both newly-added replicas and existing
				// replicas whose tier classification flipped, which the client
				// has to be told about to refresh its replica priority.
				announceVolume(message, uint32(v.Id), v.IsRemote(), v.ReadOnly, v.ReadOnlyCanDelete)
			}
		}

		if len(heartbeat.Volumes) > 0 || heartbeat.HasNoVolumes {
			if heartbeat.Ip != "" {
				dcName, rackName := ms.Topo.Configuration.Locate(heartbeat.Ip, heartbeat.DataCenter, heartbeat.Rack)
				ms.Topo.DataNodeRegistration(dcName, rackName, dn)
			}

			// process heartbeat.Volumes
			stats.MasterReceivedHeartbeatCounter.WithLabelValues("Volumes").Inc()
			newVolumes, deletedVolumes, changedVolumes := ms.Topo.SyncDataNodeRegistration(heartbeat.Volumes, dn)

			for _, v := range newVolumes {
				glog.V(1).Infof("master see new volume %d from %s", uint32(v.Id), dn.Url())
				announceVolume(message, uint32(v.Id), v.IsRemote(), v.ReadOnly, v.ReadOnlyCanDelete)
			}
			// A full reconciliation is the digest mismatch recovery path, and
			// the only way a re-tiered replica reaches the master without a
			// separate ChangedVolumes heartbeat. Announcing the changed set
			// too is what stops the client keeping the old classification.
			for _, v := range changedVolumes {
				glog.V(1).Infof("master see tier/readonly change on volume %d from %s", uint32(v.Id), dn.Url())
				announceVolume(message, uint32(v.Id), v.IsRemote(), v.ReadOnly, v.ReadOnlyCanDelete)
			}
			for _, v := range deletedVolumes {
				glog.V(1).Infof("master see deleted volume %d from %s", uint32(v.Id), dn.Url())
				if !shouldBroadcastVolumeRemoval(dn, v.Id) {
					continue
				}
				removed = append(removed, v)
			}
			warmupReport |= topology.WarmupVolumes
		}

		// A full volume list is the heartbeat section that settles what a
		// reporter holds; once applied, a post-mint allocation hold kept for
		// prior cluster state only owes other reporters a confirm pulse. A
		// report carrying such state is itself the evidence the hold exists
		// for, so it keeps the window for other veterans still due.
		if (len(heartbeat.Volumes) > 0 || heartbeat.HasNoVolumes) && !priorState {
			ms.Topo.NoteInventoryApplied(dn.Url())
		}

		if len(heartbeat.NewEcShards) > 0 || len(heartbeat.DeletedEcShards) > 0 {
			stats.MasterReceivedHeartbeatCounter.WithLabelValues("newEcShards").Inc()
			// update master internal volume layouts
			ms.Topo.IncrementalSyncDataNodeEcShards(heartbeat.NewEcShards, heartbeat.DeletedEcShards, dn)

			for _, s := range heartbeat.NewEcShards {
				message.NewEcVids = append(message.NewEcVids, s.Id)
			}
			for _, s := range heartbeat.DeletedEcShards {
				message.DeletedEcVids = append(message.DeletedEcVids, s.Id)
			}

		}

		if len(heartbeat.EcShards) > 0 || heartbeat.HasNoEcShards {
			stats.MasterReceivedHeartbeatCounter.WithLabelValues("ecShards").Inc()
			glog.V(4).Infof("master received ec shards from %s: %+v", dn.Url(), heartbeat.EcShards)
			newShards, deletedShards := ms.Topo.SyncDataNodeEcShards(heartbeat.EcShards, dn)

			// broadcast the ec vid changes to master clients
			for _, s := range newShards {
				message.NewEcVids = append(message.NewEcVids, uint32(s.VolumeId))
			}
			for _, s := range deletedShards {
				if dn.HasVolumesById(s.VolumeId) {
					continue
				}
				message.DeletedEcVids = append(message.DeletedEcVids, uint32(s.VolumeId))
			}
			warmupReport |= topology.WarmupEcShards
		}
		ms.Topo.SetStalledDisks(dn, heartbeat.DiskTags)
		ms.broadcastNodeChanges(message, dn, removed)
		// After the broadcast: clients hear of the volumes before they hear
		// that the warm-up is over.
		if warmupReport != 0 {
			ms.Topo.NoteWarmupReport(warmupTerm, dn, warmupReport)
		}
		dn.ReportLock.Unlock()

		// Checked after everything the heartbeat carried has been applied, so a
		// match means the master is current, not that nothing changed.
		if resend := ms.checkVolumeDigest(heartbeat, dn); resend {
			var response *master_pb.HeartbeatResponse
			if err := sender.sendBuilt(func() *master_pb.HeartbeatResponse {
				response = ms.heartbeatResponse()
				response.ResendFullVolumeList = true
				return response
			}); err != nil {
				glog.Warningf("SendHeartbeat.Send resend request to %s:%d %v", dn.Ip, dn.Port, err)
				return err
			}
			echoedVid, echoedTopoId = needle.VolumeId(response.MaxVolumeId), response.TopologyId
		}

		// Every connected server keeps a durable copy of the bound. Echo it
		// whenever it moved so one veteran can restore it after state loss,
		// even while the offline server that held the high ids never rejoins.
		if vid, topoId := ms.Topo.GetMaxVolumeId(), ms.Topo.GetTopologyId(); vid != echoedVid || topoId != echoedTopoId {
			var response *master_pb.HeartbeatResponse
			if err := sender.sendBuilt(func() *master_pb.HeartbeatResponse {
				response = ms.heartbeatResponse()
				return response
			}); err != nil {
				glog.Warningf("SendHeartbeat.Send bound echo %v", err)
				return err
			}
			echoedVid, echoedTopoId = needle.VolumeId(response.MaxVolumeId), response.TopologyId
		}
	}
}

// checkVolumeDigest compares the digest a volume server reported against the
// master's own, and reports whether the master needs the full volume list to
// recover. Servers that report no digest are left alone: they still send the
// whole list every time.
func (ms *MasterServer) checkVolumeDigest(heartbeat *master_pb.Heartbeat, dn *topology.DataNode) bool {
	if heartbeat.VolumeDigest == nil {
		return false
	}

	reported := heartbeat.GetVolumeDigest()
	held := dn.VolumeDigest()
	needsFullList, reason := true, ""
	switch {
	case dn.HasDuplicateVolumeIds():
		// Reported twice but stored once, so the digests can never agree. The
		// server has to keep sending its whole list, since nothing else would
		// tell the master what it had stopped holding.
		stats.MasterReceivedHeartbeatCounter.WithLabelValues("volumeDigestNotComparable").Inc()
	case !dn.HasConsistentVolumeIndex():
		// The lookup index has drifted from the disks, which the server cannot
		// see and its digest cannot show. Only a full report re-registers the
		// volumes that stopped being servable.
		stats.MasterReceivedHeartbeatCounter.WithLabelValues("volumeIndexInconsistent").Inc()
		reason = "lookup index disagrees with the volumes held"
	case held != reported:
		stats.MasterReceivedHeartbeatCounter.WithLabelValues("volumeDigestMismatch").Inc()
		reason = fmt.Sprintf("reported digest %d, master holds %d", reported, held)
	default:
		stats.MasterReceivedHeartbeatCounter.WithLabelValues("volumeDigestMatch").Inc()
		needsFullList = false
	}
	if !needsFullList {
		return false
	}

	// A heartbeat that already carried the full list has nothing more to give.
	if len(heartbeat.Volumes) > 0 || heartbeat.HasNoVolumes {
		if reason != "" {
			glog.Warningf("volume server %s still disagrees after a full volume list: %s", dn.Url(), reason)
		}
		return false
	}
	if reason != "" {
		glog.V(0).Infof("volume server %s: %s, requesting the full volume list", dn.Url(), reason)
	}
	return true
}

// KeepConnected keep a stream gRPC call to the master. Used by clients to know the master is up.
// And clients gets the up-to-date list of volume locations
func (ms *MasterServer) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {

	req, recvErr := stream.Recv()
	if recvErr != nil {
		return recvErr
	}

	if !ms.Topo.IsLeader() {
		return ms.informNewLeader(stream)
	}

	clientAddress := req.ClientAddress
	// Ensure that the clientAddress is unique.
	if clientAddress == "" {
		clientAddress = uuid.New().String()
	}
	peerAddress := pb.ServerAddress(clientAddress)

	if req.ClientType == cluster.MasterType && !ms.isConfiguredMaster(peerAddress) {
		if err := ms.checkGrpcAdminAuth(stream.Context()); err != nil {
			return err
		}
	}

	// buffer by 1 so we don't end up getting stuck writing to stopChan forever
	stopChan := make(chan bool, 1)

	ms.clusterNodeLock.Lock()
	clientName, messageChan := ms.addClient(req.FilerGroup, req.ClientType, peerAddress)
	for _, update := range ms.Cluster.AddClusterNode(req.FilerGroup, req.ClientType, cluster.DataCenter(req.DataCenter), cluster.Rack(req.Rack), peerAddress, req.Version) {
		glog.V(1).Infof("Cluster: %s node %s added to group '%s'", req.ClientType, peerAddress, req.FilerGroup)
		ms.broadcastToClients(update)
	}
	if req.ClientType == cluster.S3Type {
		ms.Cluster.SetLancePort(req.FilerGroup, peerAddress, req.LancePort, req.LanceTls)
		ms.Cluster.SetS3Endpoint(req.FilerGroup, peerAddress, req.S3Endpoint)
		ms.Cluster.SetS3Port(req.FilerGroup, peerAddress, req.S3Port, req.S3Tls)
	}
	ms.updateLockRing(req, peerAddress)
	ms.clusterNodeLock.Unlock()
	if req.ClientType == cluster.MasterType {
		// Only the leader gets this far, and a master that starts with no raft
		// state cannot campaign its way in, so this registration is where it
		// joins the quorum. The broadcast below is not enough: it only reaches
		// masters already connected to us.
		ms.AdmitRaftPeer(peerAddress)
	}

	defer func() {
		ms.removeClusterNode(req, peerAddress)
		ms.deleteClient(clientName, messageChan)
	}()

	// Send volume locations to the client. A delete that fences a collection
	// after this read announces it to the channel registered above.
	volumeLocations := ms.Topo.ToVolumeLocations()
	ms.Topo.MarkFencedVolumesReadOnly(volumeLocations...)
	if len(volumeLocations) == 0 {
		// Always send at least one message with leader info so the client can unblock
		leader, _ := ms.Topo.Leader()
		if sendErr := stream.Send(&master_pb.KeepConnectedResponse{
			VolumeLocation: &master_pb.VolumeLocation{
				Leader: string(leader),
			},
		}); sendErr != nil {
			return sendErr
		}
	} else {
		for i, message := range volumeLocations {
			if i == 0 {
				if leader, err := ms.Topo.Leader(); err == nil {
					message.Leader = string(leader)
				}
			}
			if sendErr := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: message}); sendErr != nil {
				return sendErr
			}
		}
	}

	// Cluster node changes are only broadcast to the clients connected at that
	// moment, so a client that reconnects has to be told who is around now.
	for _, update := range ms.Cluster.ListClusterNodeUpdates(cluster.FilerGroupName(req.FilerGroup), cluster.FilerType) {
		if sendErr := stream.Send(update); sendErr != nil {
			return sendErr
		}
	}

	if initialLockRingUpdate := ms.initialLockRingUpdate(req.ClientType, req.FilerGroup); initialLockRingUpdate != nil {
		if sendErr := stream.Send(initialLockRingUpdate); sendErr != nil {
			return sendErr
		}
	}

	// Pulse once now as well: the ticker's first pulse is a full period away,
	// and a client times the stream out only once it has seen one.
	if sendErr := stream.Send(&master_pb.KeepConnectedResponse{}); sendErr != nil {
		return sendErr
	}

	// Not part of a pulse, which older clients only know by its being empty.
	toldWarmedUp := req.ClientType != cluster.MasterType
	tellWarmedUp := func() error {
		// What was learned in the warm-up is queued by the time it is over, so
		// the queue is looked at last.
		if toldWarmedUp || !ms.Topo.IsLeader() || !ms.Topo.WarmedUp() || len(messageChan) > 0 {
			return nil
		}
		toldWarmedUp = true
		return stream.Send(&master_pb.KeepConnectedResponse{WarmedUp: true})
	}
	if sendErr := tellWarmedUp(); sendErr != nil {
		return sendErr
	}

	go func() {
		for {
			message, err := stream.Recv()
			if err != nil {
				glog.V(2).Infof("- client %v: %v", clientName, err)
				go func() {
					// consume message chan to avoid deadlock, go routine exit when message chan is closed
					for range messageChan {
						// no op
					}
				}()
				close(stopChan)
				return
			}
			ms.clusterNodeLock.Lock()
			// The client may have registered again, on a stream that is ahead of this one.
			if ms.isRegisteredClient(clientName, messageChan) {
				ms.onKeepConnectedMessage(req, peerAddress, message)
			}
			ms.clusterNodeLock.Unlock()
		}
	}()

	// A dropped update leaves the client's vid map short of it, while the
	// pulses that follow still read as a whole view, which a follower's
	// master client uses to end the warm-up should this leader stop: end the
	// stream instead, with ResourceExhausted, on which the client forgets its
	// view and reconnects to start over from a full snapshot.
	dropped := ms.clientDropped(messageChan)
	missedUpdates := func() error {
		glog.V(0).Infof("=> client %v missed volume location updates, ending its stream", clientName)
		return status.Error(codes.ResourceExhausted, "missed volume location updates; reconnect for a full snapshot")
	}
	ticker := time.NewTicker(masterPulsePeriod)
	defer ticker.Stop()
	for {
		select {
		case <-dropped:
			return missedUpdates()
		case message, ok := <-messageChan:
			if !ok {
				// a closed channel receives nil forever; without this check the
				// loop would flood the client with empty messages at wire speed
				return nil
			}
			if err := stream.Send(message); err != nil {
				// The error, not the message: it carries every volume id on a
				// newly connected node, and formatting a proto that size to
				// say a client went away costs more than the send did.
				glog.V(0).Infof("=> client %v: %v", clientName, err)
				return err
			}
			if err := tellWarmedUp(); err != nil {
				glog.V(0).Infof("=> client %v: %v", clientName, err)
				return err
			}
		case <-ticker.C:
			// Ahead of a redirect, which the client follows without
			// forgetting its view.
			select {
			case <-dropped:
				return missedUpdates()
			default:
			}
			if !ms.Topo.IsLeader() {
				stats.MasterRaftIsleader.Set(0)
				stats.MasterAdminLock.Reset()
				stats.MasterReplicaPlacementMismatch.Reset()
				return ms.informNewLeader(stream)
			}
			stats.MasterRaftIsleader.Set(1)
			// The stream is quiet while nothing changes, so without a pulse a
			// client could not tell this leader from one that stopped
			// answering (a stopped process, a hung host) until gRPC keepalive
			// gives up on the connection, more than a minute later.
			if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
				glog.V(0).Infof("=> client %v: %v", clientName, err)
				return err
			}
			if err := tellWarmedUp(); err != nil {
				glog.V(0).Infof("=> client %v: %v", clientName, err)
				return err
			}
		case <-stopChan:
			return nil
		}
	}

}

// A filer that reconnects while leaving may overlap a stream that has not ended
// yet, so its registration takes the address out of the ring itself.
func (ms *MasterServer) updateLockRing(req *master_pb.KeepConnectedRequest, peerAddress pb.ServerAddress) {
	if req.ClientType != cluster.FilerType {
		return
	}
	if req.LeaveLockRing {
		ms.LockRingManager.RemoveServer(cluster.FilerGroupName(req.FilerGroup), peerAddress)
		return
	}
	ms.LockRingManager.AddServer(cluster.FilerGroupName(req.FilerGroup), peerAddress)
}

func (ms *MasterServer) removeClusterNode(req *master_pb.KeepConnectedRequest, peerAddress pb.ServerAddress) {
	ms.clusterNodeLock.Lock()
	defer ms.clusterNodeLock.Unlock()
	removed := ms.Cluster.RemoveClusterNode(req.FilerGroup, req.ClientType, peerAddress)
	for _, update := range removed {
		ms.broadcastToClients(update)
	}
	// A replacement that registered before this stream ended still holds the
	// address, so only its last registration leaves the ring.
	if req.ClientType == cluster.FilerType && len(removed) > 0 {
		ms.LockRingManager.RemoveServer(cluster.FilerGroupName(req.FilerGroup), peerAddress)
	}
}

func (ms *MasterServer) onKeepConnectedMessage(registered *master_pb.KeepConnectedRequest, peerAddress pb.ServerAddress, message *master_pb.KeepConnectedRequest) {
	if registered.ClientType == cluster.FilerType && message.LeaveLockRing {
		glog.V(0).Infof("LockRing: filer %s leaving group '%s'", peerAddress, registered.FilerGroup)
		ms.LockRingManager.RemoveServer(cluster.FilerGroupName(registered.FilerGroup), peerAddress)
	}
}

func (ms *MasterServer) initialLockRingUpdate(clientType string, filerGroup string) *master_pb.KeepConnectedResponse {
	if ms.LockRingManager == nil {
		return nil
	}
	// Filers are ring members; S3 gateways, mounts and MQ brokers are lock
	// clients that need the same view to dial a key's primary directly. All get
	// the initial snapshot; later membership changes already broadcast to every client.
	if clientType != cluster.FilerType && clientType != cluster.S3Type && clientType != cluster.MountType && clientType != cluster.BrokerType {
		return nil
	}

	update := ms.LockRingManager.GetLastUpdate(cluster.FilerGroupName(filerGroup))
	if update == nil {
		return nil
	}

	return &master_pb.KeepConnectedResponse{
		LockRingUpdate: update,
	}
}

func (ms *MasterServer) broadcastToClients(message *master_pb.KeepConnectedResponse) {
	ms.clientChansLock.RLock()
	for client, ch := range ms.clientChans {
		select {
		case ch <- message:
			glog.V(4).Infof("send message to %s", client)
		default:
			stats.MasterBroadcastToFullErrorCounter.Inc()
			glog.Errorf("broadcastToClients %s message full", client)
			if overflow, ok := ms.clientOverflows.Load(ch); ok {
				overflow.(*clientOverflow).drop()
			}
		}
	}
	ms.clientChansLock.RUnlock()
}

// clientOverflow is closed once a broadcast to a client found the client's
// channel full and was dropped: the client's vid map then misses that
// update, while the pulses that follow still read as a whole view.
type clientOverflow struct {
	once    sync.Once
	dropped chan struct{}
}

func (o *clientOverflow) drop() { o.once.Do(func() { close(o.dropped) }) }

// clientDropped returns what is closed once a broadcast to the client
// receiving on messageChan is dropped, or nil, never ready, for a channel
// that addClient did not register.
func (ms *MasterServer) clientDropped(messageChan chan *master_pb.KeepConnectedResponse) <-chan struct{} {
	if overflow, ok := ms.clientOverflows.Load(messageChan); ok {
		return overflow.(*clientOverflow).dropped
	}
	return nil
}

// broadcastVolumeLocationsToClients notifies connected clients about newly created volume locations.
func (ms *MasterServer) broadcastVolumeLocationsToClients(locations []*master_pb.VolumeLocation) {
	for _, location := range locations {
		ms.broadcastVolumeLocation(location)
	}
}

// broadcastWritableChanges tells the clients the volumes that left or rejoined
// a writable list, which heartbeats do not carry when the master decided it:
// maintenance mode, a vacuum drain, an assignment that filled the volume.
func (ms *MasterServer) broadcastWritableChanges(ctx context.Context) {
	changed := ms.Topo.WritableChanged()
	for {
		select {
		case <-ctx.Done():
			return
		case <-changed:
			ms.broadcastVolumeLocationsToClients(ms.Topo.TakeWritableChanges())
		}
	}
}

// broadcastNodeChanges tells the clients what changed on dn, with the removed
// volumes and message.DeletedEcVids as the removals. Clients know locations by
// address, so what another node serves at dn's has not gone.
func (ms *MasterServer) broadcastNodeChanges(message *master_pb.VolumeLocation, dn *topology.DataNode, removed []storage.VolumeInfo) {
	if len(message.NewVids) == 0 && len(removed) == 0 && len(message.NewEcVids) == 0 && len(message.DeletedEcVids) == 0 {
		return
	}
	ms.nodeChangesLock.Lock()
	defer ms.nodeChangesLock.Unlock()
	for _, v := range removed {
		if !ms.Topo.HasVolumeAtAddress(v.Collection, v.Id, dn) {
			message.DeletedVids = append(message.DeletedVids, uint32(v.Id))
		}
	}
	message.DeletedEcVids = slices.DeleteFunc(message.DeletedEcVids, func(vid uint32) bool {
		return ms.Topo.HasEcShardsAtAddress(needle.VolumeId(vid), dn)
	})
	if len(message.NewVids) > 0 || len(message.DeletedVids) > 0 || len(message.NewEcVids) > 0 || len(message.DeletedEcVids) > 0 {
		ms.broadcastVolumeLocation(message)
	}
}

// broadcastVolumeLocation sends volume changes to the clients, listing the
// volumes of a collection being deleted as read-only. It reads the fences and
// sends in one shared hold of fenceAnnouncementLock, so a change that read no
// fence reaches the clients before the delete's announcement, not after it.
func (ms *MasterServer) broadcastVolumeLocation(location *master_pb.VolumeLocation) {
	ms.fenceAnnouncementLock.RLock()
	defer ms.fenceAnnouncementLock.RUnlock()
	ms.Topo.MarkFencedVolumesReadOnly(location)
	ms.broadcastToClients(&master_pb.KeepConnectedResponse{VolumeLocation: location})
}

func (ms *MasterServer) informNewLeader(stream master_pb.Seaweed_KeepConnectedServer) error {
	// Answer from what raft knows now. Waiting out an election here pins the
	// client to a master that cannot serve it, right when it should be moving
	// on to the next peer to find the one that can.
	leader, err := ms.Topo.MaybeLeader()
	if err != nil || leader == "" {
		glog.V(1).Infof("topo leader: %v", err)
		return raft.NotLeaderError
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{
		VolumeLocation: &master_pb.VolumeLocation{
			Leader: string(leader),
		},
	}); err != nil {
		return err
	}
	return nil
}

func (ms *MasterServer) addClient(filerGroup, clientType string, clientAddress pb.ServerAddress) (clientName string, messageChan chan *master_pb.KeepConnectedResponse) {
	clientName = filerGroup + "." + clientType + "@" + string(clientAddress)
	glog.V(0).Infof("+ client %v", clientName)

	// we buffer this because otherwise we end up in a potential deadlock where
	// the KeepConnected loop is no longer listening on this channel but we're
	// trying to send to it in SendHeartbeat and so we can't lock the
	// clientChansLock to remove the channel and we're stuck writing to it
	messageChan = make(chan *master_pb.KeepConnectedResponse, 10000)
	ms.clientOverflows.Store(messageChan, &clientOverflow{dropped: make(chan struct{})})

	ms.clientChansLock.Lock()
	ms.clientChans[clientName] = messageChan
	ms.clientChansLock.Unlock()
	return
}

func (ms *MasterServer) isRegisteredClient(clientName string, messageChan chan *master_pb.KeepConnectedResponse) bool {
	ms.clientChansLock.RLock()
	defer ms.clientChansLock.RUnlock()
	return ms.clientChans[clientName] == messageChan
}

func (ms *MasterServer) deleteClient(clientName string, messageChan chan *master_pb.KeepConnectedResponse) {
	glog.V(0).Infof("- client %v", clientName)
	ms.clientChansLock.Lock()
	// a client that reconnects before the old handler exits re-registers the
	// same name, so the map may already hold the new stream's channel: close
	// only our own, and leave the entry alone unless it is still ours
	if ms.clientChans[clientName] == messageChan {
		delete(ms.clientChans, clientName)
	}
	// safe under the write lock: broadcasters send while holding the read
	// lock and only to channels found in the map
	close(messageChan)
	ms.clientOverflows.Delete(messageChan)
	ms.clientChansLock.Unlock()
}

func findClientAddress(ctx context.Context, grpcPort uint32) string {
	// fmt.Printf("FromContext %+v\n", ctx)
	pr, ok := peer.FromContext(ctx)
	if !ok {
		glog.Error("failed to get peer from ctx")
		return ""
	}
	if pr.Addr == net.Addr(nil) {
		glog.Error("failed to get peer address")
		return ""
	}
	if grpcPort == 0 {
		return pr.Addr.String()
	}
	if tcpAddr, ok := pr.Addr.(*net.TCPAddr); ok {
		externalIP := tcpAddr.IP
		return util.JoinHostPort(externalIP.String(), int(grpcPort))
	}
	return pr.Addr.String()

}

func (ms *MasterServer) GetMasterConfiguration(ctx context.Context, req *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {

	// tell the volume servers about the leader
	leader, _ := ms.Topo.MaybeLeader()

	// MIGRATION: expose maintenance scripts for admin server seeding. Remove after March 2027.
	v := util.GetViper()
	maintenanceScripts := v.GetString("master.maintenance.scripts")
	maintenanceSleepMinutes := v.GetInt("master.maintenance.sleep_minutes")
	if maintenanceSleepMinutes <= 0 {
		maintenanceSleepMinutes = maintenance.DefaultMaintenanceSleepMinutes
	}

	resp := &master_pb.GetMasterConfigurationResponse{
		MetricsAddress:          ms.option.MetricsAddress,
		MetricsIntervalSeconds:  uint32(ms.option.MetricsIntervalSec),
		StorageBackends:         backend.ToPbStorageBackends(),
		DefaultReplication:      ms.option.DefaultReplicaPlacement,
		VolumeSizeLimitMB:       uint32(ms.option.VolumeSizeLimitMB),
		VolumePreallocate:       ms.option.VolumePreallocate,
		Leader:                  string(leader),
		MaintenanceScripts:      maintenanceScripts,
		MaintenanceSleepMinutes: uint32(maintenanceSleepMinutes),
	}

	return resp, nil
}
