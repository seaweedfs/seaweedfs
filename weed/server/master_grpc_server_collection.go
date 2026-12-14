package weed_server

import (
	"context"
	"time"

	"github.com/seaweedfs/raft"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// deleteCollectionTimeout bounds one DeleteCollection RPC to a volume server, so
// a server that accepts the connection and then stops answering cannot hold the
// fan-out open with nothing to end it. Same bound as allocateVolumeTimeout, the
// other master-to-volume-server admin RPC. The volume server runs the delete to
// completion regardless of the request context, so giving up costs the
// confirmation and not the deletion.
const deleteCollectionTimeout = 1 * time.Minute

func (ms *MasterServer) CollectionList(ctx context.Context, req *master_pb.CollectionListRequest) (*master_pb.CollectionListResponse, error) {

	if !ms.Topo.IsLeader() {
		return nil, raft.NotLeaderError
	}

	resp := &master_pb.CollectionListResponse{}
	collections := ms.Topo.ListCollections(req.IncludeNormalVolumes, req.IncludeEcVolumes)
	for _, c := range collections {
		resp.Collections = append(resp.Collections, &master_pb.Collection{
			Name: c,
		})
	}

	return resp, nil
}

func (ms *MasterServer) CollectionDelete(ctx context.Context, req *master_pb.CollectionDeleteRequest) (*master_pb.CollectionDeleteResponse, error) {
	if err := ms.checkGrpcAdminAuth(ctx); err != nil {
		return nil, err
	}

	if !ms.Topo.IsLeader() {
		return nil, raft.NotLeaderError
	}

	if err := ms.deleteCollection(ctx, req.Name); err != nil {
		return nil, err
	}

	return &master_pb.CollectionDeleteResponse{}, nil
}

// deleteCollection removes a collection's normal volumes and its EC shards. Both
// passes run: one collection can hold both, and returning after a failed normal
// pass left the shards in place with no request left to come back for them. The
// normal pass keeps precedence in what is reported, as it did before.
func (ms *MasterServer) deleteCollection(ctx context.Context, collectionName string) error {

	// Values only, no deadline: a caller that hangs up must not abandon a
	// destructive fan-out part-done, with volumes left behind and no request still
	// running to come back for them. Each RPC is bounded on its own.
	ctx = context.WithoutCancel(ctx)

	// Before listing the servers, and held through both passes: a grow still
	// running, or an assign or grow under the name, would otherwise place a
	// volume on a server one pass misses, or one that a pass then deletes by name.
	collection, finish, ok := ms.Topo.FenceGrowth(collectionName)
	if !ok {
		return nil
	}
	ms.announceCollection(collection)
	normalErr := ms.doDeleteNormalCollection(ctx, collection)
	ecErr := ms.doDeleteEcCollection(ctx, collectionName)
	finish(normalErr == nil)

	if normalErr != nil {
		// the collection stays and takes writes again
		ms.announceCollection(collection)
		if ecErr != nil {
			glog.ErrorfCtx(ctx, "delete collection %s ec shards: %v", collectionName, ecErr)
		}
		return normalErr
	}

	return ecErr
}

// announceCollection tells the clients again where the collection's volumes
// are. While a delete fences the collection they are listed read-only, so a
// client stops writing there with file ids it was handed before the fence:
// the master refuses new assigns in the collection then, but the filer's
// assign pool would go on handing out ids it drew earlier. After a delete that
// failed they are listed as they are. The volumes are read and sent in one
// exclusive hold of fenceAnnouncementLock, ordered after the changes broadcast
// before it and before those broadcast after it.
func (ms *MasterServer) announceCollection(collection *topology.Collection) {
	ms.fenceAnnouncementLock.Lock()
	defer ms.fenceAnnouncementLock.Unlock()
	announced := make(map[*topology.DataNode]bool)
	for _, dn := range collection.ListVolumeServers() {
		if announced[dn] {
			continue
		}
		announced[dn] = true
		location := &master_pb.VolumeLocation{
			Url:        dn.Url(),
			PublicUrl:  dn.PublicUrl,
			DataCenter: dn.GetDataCenterId(),
			GrpcPort:   uint32(dn.GrpcPort),
		}
		for _, v := range dn.GetVolumes() {
			if v.Collection == collection.Name {
				announceVolume(location, uint32(v.Id), v.IsRemote(), v.ReadOnly, v.ReadOnlyCanDelete)
			}
		}
		if len(location.NewVids) == 0 {
			continue
		}
		ms.Topo.MarkFencedVolumesReadOnly(location)
		ms.broadcastToClients(&master_pb.KeepConnectedResponse{VolumeLocation: location})
	}
}

func (ms *MasterServer) doDeleteNormalCollection(ctx context.Context, collection *topology.Collection) error {

	// One RPC per server, not one per replica: ListVolumeServers reports a node
	// once for every replica it holds, while DeleteCollection removes the whole
	// collection from the server it reaches. ListEcServersByCollection already
	// returns each server once.
	var servers []pb.ServerAddress
	seen := make(map[pb.ServerAddress]struct{})
	for _, node := range collection.ListVolumeServers() {
		address := node.ServerAddress()
		if _, done := seen[address]; done {
			continue
		}
		seen[address] = struct{}{}
		servers = append(servers, address)
	}

	return ms.deleteCollectionFrom(ctx, collection.Name, servers)
}

func (ms *MasterServer) doDeleteEcCollection(ctx context.Context, collectionName string) error {

	if err := ms.deleteCollectionFrom(ctx, collectionName, ms.Topo.ListEcServersByCollection(collectionName)); err != nil {
		return err
	}
	ms.Topo.DeleteEcCollection(collectionName)

	return nil
}

// deleteCollectionFrom asks every server to drop the collection and keeps going
// past a failure, so one server that is down does not leave the collection on
// every server after it in the list. The first failure is what is reported, and
// the collection stays in the topology so a later delete comes back for the rest.
func (ms *MasterServer) deleteCollectionFrom(ctx context.Context, collectionName string, servers []pb.ServerAddress) error {

	var firstErr error
	for _, server := range servers {
		err := operation.WithVolumeServerClient(false, server, ms.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
			rpcCtx, cancel := context.WithTimeout(ctx, deleteCollectionTimeout)
			defer cancel()
			_, deleteErr := client.DeleteCollection(rpcCtx, &volume_server_pb.DeleteCollectionRequest{
				Collection: collectionName,
			})
			return deleteErr
		})
		if err != nil {
			glog.ErrorfCtx(ctx, "delete collection %s on %s: %v", collectionName, server, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}

	return firstErr
}
