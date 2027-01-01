package topology

import (
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

type EcShardLocations struct {
	Collection string
	// Use MaxShardCount (32) to support custom EC ratios
	Locations [erasure_coding.MaxShardCount][]*DataNode
	// when the last holder went away without reporting its shards deleted
	lostAt time.Time
}

func (t *Topology) SyncDataNodeEcShards(shardInfos []*master_pb.VolumeEcShardInformationMessage, dn *DataNode) (newShards, deletedShards []*erasure_coding.EcVolumeInfo) {
	// convert into in memory struct storage.VolumeInfo
	var shards []*erasure_coding.EcVolumeInfo
	for _, shardInfo := range shardInfos {
		// Create EcVolumeInfo directly with optimized format
		ecVolumeInfo := &erasure_coding.EcVolumeInfo{
			VolumeId:    needle.VolumeId(shardInfo.Id),
			Collection:  shardInfo.Collection,
			ShardsInfo:  erasure_coding.ShardsInfoFromVolumeEcShardInformationMessage(shardInfo),
			DiskType:    shardInfo.DiskType,
			DiskId:      shardInfo.DiskId,
			ExpireAtSec: shardInfo.ExpireAtSec,
			FileCount:   shardInfo.FileCount,
			DeleteCount: shardInfo.DeleteCount,
			EncodeTsNs:  shardInfo.EncodeTsNs,
		}

		shards = append(shards, ecVolumeInfo)
	}
	// find out the delta volumes
	newShards, deletedShards = dn.UpdateEcShards(shards)
	for _, v := range newShards {
		t.RegisterEcShards(v, dn)
	}
	for _, v := range deletedShards {
		t.UnRegisterEcShards(v, dn)
	}
	return
}

func (t *Topology) IncrementalSyncDataNodeEcShards(newEcShards, deletedEcShards []*master_pb.VolumeEcShardInformationMessage, dn *DataNode) {
	// convert into in memory struct storage.VolumeInfo
	var newShards, deletedShards []*erasure_coding.EcVolumeInfo
	for _, shardInfo := range newEcShards {
		// Create EcVolumeInfo directly with optimized format
		ecVolumeInfo := &erasure_coding.EcVolumeInfo{
			VolumeId:    needle.VolumeId(shardInfo.Id),
			Collection:  shardInfo.Collection,
			ShardsInfo:  erasure_coding.ShardsInfoFromVolumeEcShardInformationMessage(shardInfo),
			DiskType:    shardInfo.DiskType,
			DiskId:      shardInfo.DiskId,
			ExpireAtSec: shardInfo.ExpireAtSec,
			FileCount:   shardInfo.FileCount,
			DeleteCount: shardInfo.DeleteCount,
			EncodeTsNs:  shardInfo.EncodeTsNs,
		}

		newShards = append(newShards, ecVolumeInfo)
	}
	for _, shardInfo := range deletedEcShards {
		// Create EcVolumeInfo directly with optimized format
		ecVolumeInfo := &erasure_coding.EcVolumeInfo{
			VolumeId:    needle.VolumeId(shardInfo.Id),
			Collection:  shardInfo.Collection,
			ShardsInfo:  erasure_coding.ShardsInfoFromVolumeEcShardInformationMessage(shardInfo),
			DiskType:    shardInfo.DiskType,
			DiskId:      shardInfo.DiskId,
			ExpireAtSec: shardInfo.ExpireAtSec,
			FileCount:   shardInfo.FileCount,
			DeleteCount: shardInfo.DeleteCount,
			EncodeTsNs:  shardInfo.EncodeTsNs,
		}

		deletedShards = append(deletedShards, ecVolumeInfo)
	}

	dn.DeltaUpdateEcShards(newShards, deletedShards)

	for _, v := range newShards {
		t.RegisterEcShards(v, dn)
	}
	for _, v := range deletedShards {
		t.UnRegisterEcShards(v, dn)
	}
}

func NewEcShardLocations(collection string) *EcShardLocations {
	return &EcShardLocations{
		Collection: collection,
	}
}

func (loc *EcShardLocations) AddShard(shardId erasure_coding.ShardId, dn *DataNode) (added bool) {
	// Defensive bounds check to prevent panic with out-of-range shard IDs
	if int(shardId) >= erasure_coding.MaxShardCount {
		return false
	}
	dataNodes := loc.Locations[shardId]
	for _, n := range dataNodes {
		if n.Id() == dn.Id() {
			return false
		}
	}
	loc.Locations[shardId] = append(dataNodes, dn)
	return true
}

func (loc *EcShardLocations) DeleteShard(shardId erasure_coding.ShardId, dn *DataNode) (deleted bool) {
	// Defensive bounds check to prevent panic with out-of-range shard IDs
	if int(shardId) >= erasure_coding.MaxShardCount {
		return false
	}
	dataNodes := loc.Locations[shardId]
	foundIndex := -1
	for index, n := range dataNodes {
		if n.Id() == dn.Id() {
			foundIndex = index
		}
	}
	if foundIndex < 0 {
		return false
	}
	loc.Locations[shardId] = append(dataNodes[:foundIndex], dataNodes[foundIndex+1:]...)
	return true
}

func (t *Topology) RegisterEcShards(ecvi *erasure_coding.EcVolumeInfo, dn *DataNode) {

	// EC-only volumes (source volume deleted after encoding) must bump
	// maxVolumeId too, or a heartbeat-rebuilt master could re-issue their id.
	t.UpAdjustMaxVolumeId(ecvi.VolumeId)

	t.ecShardMapLock.Lock()
	locations, found := t.ecShardMap[ecvi.VolumeId]
	if !found {
		locations = NewEcShardLocations(ecvi.Collection)
		t.ecShardMap[ecvi.VolumeId] = locations
	}
	for _, shardId := range ecvi.ShardsInfo.Ids() {
		locations.AddShard(shardId, dn)
	}
	t.ecShardMapLock.Unlock()

	// a regular copy registered before the shards must not stay writable
	// beside them
	t.flagRegularCopiesAsync(ecvi.VolumeId)
}

// UnRegisterEcShards drops shards dn reported deleted.
func (t *Topology) UnRegisterEcShards(ecvi *erasure_coding.EcVolumeInfo, dn *DataNode) {
	t.unregisterEcShards(ecvi, dn, true)
}

// unregisterEcShards drops dn's shards of ecvi from the lookup. Once a
// volume's last shards are reported deleted its entry goes, and with it the
// conflict that quarantines regular copies of the id. A node that only went
// away may come back with its shards, so its last shards leave the entry.
func (t *Topology) unregisterEcShards(ecvi *erasure_coding.EcVolumeInfo, dn *DataNode, reportedDeleted bool) {
	glog.Infof("removing ec shard info:%+v", ecvi)
	t.ecShardMapLock.Lock()
	locations, found := t.ecShardMap[ecvi.VolumeId]
	if !found {
		t.ecShardMapLock.Unlock()
		return
	}
	for _, shardId := range ecvi.ShardsInfo.Ids() {
		if dn.HasEcShard(ecvi.VolumeId, shardId) {
			continue
		}
		locations.DeleteShard(shardId, dn)
	}
	empty := !locations.hasShards()
	gone := reportedDeleted && empty
	if gone {
		delete(t.ecShardMap, ecvi.VolumeId)
	} else if empty {
		locations.lostAt = time.Now()
	}
	t.ecShardMapLock.Unlock()

	if gone {
		// the regular copy a decode left behind is no longer in conflict
		t.releaseResolvedQuarantine(ecvi.VolumeId)
	}
}

func (loc *EcShardLocations) hasShards() bool {
	for _, nodes := range loc.Locations {
		if len(nodes) > 0 {
			return true
		}
	}
	return false
}

// ecShardsHeld reports whether vid has EC shards, as far as the master knows,
// and under which collection: some node holds them, or their holders went
// away without reporting them deleted.
func (t *Topology) ecShardsHeld(vid needle.VolumeId) (collection string, held bool) {
	t.ecShardMapLock.RLock()
	defer t.ecShardMapLock.RUnlock()
	if locations, found := t.ecShardMap[vid]; found {
		return locations.Collection, true
	}
	return "", false
}

// HasEcShardsAtAddress is HasVolumeAtAddress for the EC shards of vid.
func (t *Topology) HasEcShardsAtAddress(vid needle.VolumeId, dn *DataNode) bool {
	t.ecShardMapLock.RLock()
	defer t.ecShardMapLock.RUnlock()
	locations, found := t.ecShardMap[vid]
	if !found {
		return false
	}
	for _, nodes := range locations.Locations {
		for _, n := range nodes {
			if n.MatchLocation(dn.Ip, dn.Port) {
				return true
			}
		}
	}
	return false
}

// LookupEcShards returns a copy: heartbeats change the locations in place.
func (t *Topology) LookupEcShards(vid needle.VolumeId) (locations *EcShardLocations, found bool) {
	t.ecShardMapLock.RLock()
	defer t.ecShardMapLock.RUnlock()

	current, found := t.ecShardMap[vid]
	if !found {
		return nil, false
	}
	snapshot := *current
	for shardId, nodes := range current.Locations {
		snapshot.Locations[shardId] = slices.Clone(nodes)
	}
	return &snapshot, true
}

// EcVolumeHealth counts EC volumes by how many of their shards are on
// connected volume servers.
type EcVolumeHealth struct {
	Healthy      int // every shard
	Degraded     int // some are missing, enough are left to read and rebuild
	Insufficient int // fewer than the data shards
}

// CountEcVolumeHealth counts the EC volumes of each collection by health. A
// volume whose holders all went away counts as insufficient until the leader
// changes: the shards may have been deleted under another leader since.
func (t *Topology) CountEcVolumeHealth() map[string]EcVolumeHealth {
	leaderChange := t.GetLastLeaderChangeTime()
	t.ecShardMapLock.RLock()
	defer t.ecShardMapLock.RUnlock()
	ret := make(map[string]EcVolumeHealth)
	for _, locations := range t.ecShardMap {
		present := locations.presentShards()
		if present == 0 && !locations.lostAt.After(leaderChange) {
			continue
		}
		health := ret[locations.Collection]
		dataShards, totalShards := locations.shardCounts()
		switch {
		case present >= totalShards:
			health.Healthy++
		case present >= dataShards:
			health.Degraded++
		default:
			health.Insufficient++
		}
		ret[locations.Collection] = health
	}
	return ret
}

// shardCounts returns how many data shards and how many shards in all the
// volume was encoded to. It is a per-volume accessor, like
// EcVolumeInfo.DataShardsOrDefault, although the layout is always 10+4 here.
func (loc *EcShardLocations) shardCounts() (data, total int) {
	return erasure_coding.DataShardsCount, erasure_coding.TotalShardsCount
}

// presentShards counts the shards some node holds, each once.
func (loc *EcShardLocations) presentShards() (count int) {
	for _, nodes := range loc.Locations {
		if len(nodes) > 0 {
			count++
		}
	}
	return count
}

// ecVolumeCounts accumulates one EC volume's data size and needle counts while
// they are collected from every node reporting its shards.
type ecVolumeCounts struct {
	collection    string
	countedShards erasure_coding.ShardBits
	dataSize      uint64
	fileCount     uint64
	deleteCount   uint64
}

// CollectionEcVolumeStats sums the disk footprint and live needle count of the
// EC volumes in one collection, or in every collection when collectionName is
// empty. Every shard copy counts, parity included, the way a regular volume's
// used size counts every replica; needle counts are per volume, again as a
// regular volume reports them. The logical size instead counts each volume's
// data shards once, leaving out parity and over-replicated copies.
func (t *Topology) CollectionEcVolumeStats(collectionName string) *VolumeLayoutStats {
	ret := &VolumeLayoutStats{}
	for _, stats := range t.ecVolumeStatsByCollection(collectionName) {
		ret.Add(stats)
	}
	return ret
}

func (t *Topology) ecVolumeStatsByCollection(collectionName string) map[string]VolumeLayoutStats {
	ret := make(map[string]VolumeLayoutStats)
	perVolume := make(map[needle.VolumeId]*ecVolumeCounts)

	for _, c := range t.Children() {
		for _, r := range c.(*DataCenter).Children() {
			for _, n := range r.(*Rack).Children() {
				for _, ecInfo := range n.(*DataNode).GetEcShards() {
					if collectionName != "" && ecInfo.Collection != collectionName {
						continue
					}
					// an EC volume is sealed, so it offers no room beyond what
					// it holds
					stats := ret[ecInfo.Collection]
					stats.UsedSize += uint64(ecInfo.ShardsInfo.TotalSize())
					stats.TotalSize = stats.UsedSize
					ret[ecInfo.Collection] = stats
					counts, found := perVolume[ecInfo.VolumeId]
					if !found {
						counts = &ecVolumeCounts{collection: ecInfo.Collection}
						perVolume[ecInfo.VolumeId] = counts
					}
					dataShards := ecInfo.DataShardsOrDefault()
					for id := range erasure_coding.ShardBits(ecInfo.ShardsInfo.Bitmap()).All() {
						if int(id) >= dataShards || counts.countedShards.Has(id) {
							continue
						}
						counts.countedShards = counts.countedShards.Set(id)
						counts.dataSize += uint64(ecInfo.ShardsInfo.Size(id))
					}
					// .ecx and .ecj are both volume-wide files that travel with
					// the shards, so take the largest count any holder reports
					// rather than summing: a node still loading .ecx reports 0
					// and must not pin the total down, and a shard move copies
					// the journal, so several holders can report the same
					// tombstones. Deletes recorded only on another holder since
					// then are missed, which errs toward reporting files that
					// are gone rather than losing a whole volume's count.
					if ecInfo.FileCount > counts.fileCount {
						counts.fileCount = ecInfo.FileCount
					}
					if ecInfo.DeleteCount > counts.deleteCount {
						counts.deleteCount = ecInfo.DeleteCount
					}
				}
			}
		}
	}

	for _, counts := range perVolume {
		stats := ret[counts.collection]
		stats.LogicalUsedSize += counts.dataSize
		if counts.fileCount > counts.deleteCount {
			stats.FileCount += counts.fileCount - counts.deleteCount
		}
		ret[counts.collection] = stats
	}
	return ret
}

func (t *Topology) ListEcServersByCollection(collection string) (dataNodes []pb.ServerAddress) {
	t.ecShardMapLock.RLock()
	defer t.ecShardMapLock.RUnlock()

	dateNodeMap := make(map[pb.ServerAddress]bool)
	for _, ecVolumeLocation := range t.ecShardMap {
		if ecVolumeLocation.Collection == collection {
			for _, locations := range ecVolumeLocation.Locations {
				for _, loc := range locations {
					dateNodeMap[loc.ServerAddress()] = true
				}
			}
		}
	}

	for k, _ := range dateNodeMap {
		dataNodes = append(dataNodes, k)
	}

	return
}

func (t *Topology) DeleteEcCollection(collection string) {
	t.ecShardMapLock.Lock()
	var vids []needle.VolumeId
	for vid, ecVolumeLocation := range t.ecShardMap {
		if ecVolumeLocation.Collection == collection {
			vids = append(vids, vid)
		}
	}

	for _, vid := range vids {
		delete(t.ecShardMap, vid)
	}
	t.ecShardMapLock.Unlock()

	for _, vid := range vids {
		t.releaseResolvedQuarantine(vid)
	}
}
